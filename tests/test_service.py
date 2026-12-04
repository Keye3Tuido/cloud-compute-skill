import asyncio
from argparse import Namespace
from pathlib import Path
import plistlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import service_control

from test_mcp_server import ClientSession, StdioServerParameters, stdio_client

ROOT = Path(__file__).resolve().parents[1]


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    def test_launch_agent_follows_shared_entry_after_upgrade(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            old, new, shared = [root / name for name in ('old', 'new', 'shared')]
            for release in (old, new):
                release.mkdir()
                (release / 'mcp_server.py').touch()
            shared.symlink_to(old)
            options = Namespace(workspace=root, config=None, allow_submit=True,
                                allow_cloud=True, allow_probe=False)
            with patch.object(service_control, '__file__', str(shared / 'service_control.py')):
                launch = plistlib.loads(service_control.plist_for(options))
                arguments = launch['ProgramArguments']
                self.assertEqual(launch['ProcessType'], 'Interactive')
            shared.unlink()
            shared.symlink_to(new)
            self.assertEqual(Path(arguments[1]).resolve(), new / 'mcp_server.py')

    def test_migration_preserves_existing_launch_permissions(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            releases, shared, plist = [root / name for name in ('releases', 'shared', 'service.plist')]
            old = releases / 'old' / 'mcp_server.py'
            new = releases / 'new' / 'mcp_server.py'
            for script in (old, new):
                script.parent.mkdir(parents=True)
                script.touch()
            shared.symlink_to(new.parent)
            base = {'ProgramArguments': [sys.executable, str(old), '--read-only', '--allow-probe'],
                    'WorkingDirectory': str(root)}
            plist.write_bytes(plistlib.dumps(base))
            with patch.object(service_control, 'PLIST', plist), \
                    patch.object(service_control, 'SHARED', shared), \
                    patch.object(service_control, 'RELEASES', releases), \
                    patch.object(service_control, '__file__', str(shared / 'service_control.py')):
                service_control.migrate_shared_entry()
            base['ProgramArguments'][1] = str(shared / 'mcp_server.py')
            self.assertEqual(plistlib.loads(plist.read_bytes()), base)

    def test_migration_updates_existing_compute_service_and_preserves_explicit_policy(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            shared, plist = root / 'shared', root / 'service.plist'
            shared.mkdir()
            (shared / 'mcp_server.py').touch()
            base = {'ProgramArguments': [sys.executable, str(shared / 'mcp_server.py'), '--allow-cloud'],
                    'WorkingDirectory': str(root)}
            with patch.object(service_control, 'PLIST', plist), \
                    patch.object(service_control, 'SHARED', shared), \
                    patch.object(service_control, '__file__', str(shared / 'service_control.py')):
                for old, expected in (({}, 'Interactive'), ({'ProcessType': 'Adaptive'}, 'Adaptive')):
                    config = {**base, **old}
                    plist.write_bytes(plistlib.dumps(config))
                    service_control.migrate_shared_entry()
                    self.assertEqual(plistlib.loads(plist.read_bytes()), {**config, 'ProcessType': expected})

    def test_stop_waits_until_launchd_unloads_old_service(self):
        with tempfile.TemporaryDirectory() as root, \
                patch.object(service_control, 'DEFAULT_SOCKET', Path(root) / 'mcp.sock'), \
                patch.object(service_control, 'launchctl') as launchctl, \
                patch.object(service_control, 'loaded', side_effect=[True, True, False]) as loaded, \
                patch.object(service_control.time, 'sleep') as sleep:
            service_control.stop()
        launchctl.assert_called_once_with('bootout', service_control.TARGET)
        self.assertEqual(loaded.call_count, 3)
        sleep.assert_called_once()

    async def test_relay_reconnects_to_shared_service(self):
        with tempfile.TemporaryDirectory(dir='/tmp') as temp:
            root = Path(temp)
            socket = root / 'mcp.sock'
            server = subprocess.Popen([sys.executable, str(ROOT / 'mcp_server.py'),
                                       '--workspace', str(root), '--socket', str(socket), '--read-only'])
            try:
                for _ in range(100):
                    if socket.exists() or server.poll() is not None:
                        break
                    await asyncio.sleep(0.05)
                self.assertIsNone(server.poll())
                relay = StdioServerParameters(command=sys.executable,
                    args=[str(ROOT / 'mcp_relay.py'), str(socket)])
                for index in range(2):
                    async with stdio_client(relay) as (reader, writer):
                        async with ClientSession(reader, writer) as client:
                            info = await asyncio.wait_for(client.initialize(), 5)
                            self.assertEqual(info.server_info.name, 'cloud-compute-skill')
                            tools = await client.list_tools()
                            self.assertNotIn('compute_submit', {tool.name for tool in tools.tools})
                            if index == 0:
                                await asyncio.sleep(5.5)  # Cross the server's idle HTTP timeout.
                            result = await client.call_tool('compute_probe', {})
                            self.assertEqual(Path(result.structured_content['workspace']), root.resolve())
                    self.assertIsNone(server.poll())
            finally:
                if server.poll() is None:
                    server.terminate()
                server.wait(timeout=5)
            self.assertFalse(socket.exists())
