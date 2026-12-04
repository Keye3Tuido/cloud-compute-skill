import asyncio
from argparse import Namespace
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import plistlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from mcp_relay import health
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

    async def test_killed_mcp_server_recovers_running_cloud_job_under_same_id(self):
        with tempfile.TemporaryDirectory(dir='/tmp') as temporary:
            root = Path(temporary).resolve()
            socket = root / 'mcp.sock'
            ssh = root / 'ssh'
            ssh.write_text('#!/bin/sh\nfor arg do command=$arg; done\nexec /bin/sh -c "$command"\n')
            ssh.chmod(0o700)
            (root / 'profile.json').write_text(json.dumps({'budget': 1, 'hosts': [
                {'ssh': 'demo', 'speedup': 20, 'up_mbps': 100, 'down_mbps': 100, 'price_per_hour': 1}]}))
            started, proceed = root / 'started', root / 'proceed'
            command = ('from pathlib import Path\nimport time\n'
                       f'with Path({str(started)!r}).open("a") as log: log.write("once\\n")\n'
                       f'while not Path({str(proceed)!r}).exists(): time.sleep(.025)\n'
                       'Path("result.txt").write_text("resumed")\n')
            (root / 'job.json').write_text(json.dumps({'jobs': [{'id': 'a',
                'argv': ['python3', '-c', command], 'outputs': ['result.txt'],
                'local_seconds': 120, 'timeout_seconds': 30}]}))
            relay = StdioServerParameters(command=sys.executable,
                args=[str(ROOT / 'mcp_relay.py'), str(socket)])

            @asynccontextmanager
            async def connect():
                async with stdio_client(relay) as (reader, writer):
                    async with ClientSession(reader, writer) as client:
                        await asyncio.wait_for(client.initialize(), 5)
                        yield client

            async def launch():
                server = subprocess.Popen([sys.executable, str(ROOT / 'mcp_server.py'), '--allow-cloud',
                    '--config', str(root / 'profile.json'), '--workspace', str(root), '--socket', str(socket)],
                    env={**os.environ, 'PATH': f'{root}:{os.environ["PATH"]}', 'HOME': str(root)},
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                self.addCleanup(server.wait, 5)
                self.addCleanup(lambda: server.kill() if server.poll() is None else None)
                for _ in range(100):
                    if server.poll() is not None:
                        self.fail('MCP server stopped before listening')
                    try:
                        await asyncio.to_thread(health, socket)
                    except OSError:
                        await asyncio.sleep(.05)
                    else:
                        return server
                self.fail('MCP server did not become ready')

            request = {'manifest': 'job.json', 'use_cloud': True, 'request_id': '8' * 32}
            server = await launch()
            try:
                async with connect() as client:
                    reply = await client.call_tool('compute_submit', request)
                    self.assertFalse(reply.is_error, reply.content)
                    self.assertEqual(reply.structured_content['plan']['mode'], 'remote')
                    for _ in range(100):
                        if started.exists():
                            break
                        await asyncio.sleep(.05)
                    self.assertTrue(started.exists())
                    server.kill()
                    server.wait(timeout=5)
                # Readiness must belong to the new process after the abnormal exit leaves a stale socket.
                await launch()
                async with connect() as client:
                    status_args = {'job_id': request['request_id']}
                    reply = await client.call_tool('compute_status', status_args)
                    self.assertEqual(reply.structured_content['state'], 'running')
                    retry = await client.call_tool('compute_submit', request)
                    self.assertEqual(retry.structured_content['job_id'], request['request_id'])
                    proceed.touch()
                    for _ in range(100):
                        reply = await client.call_tool('compute_status', status_args)
                        status = reply.structured_content
                        if status['state'] != 'running':
                            break
                        await asyncio.sleep(.05)
                    self.assertEqual(status['state'], 'succeeded', status)
                    self.assertEqual(status['jobs'][0]['host'], 'demo')
                    self.assertEqual(Path(status['jobs'][0]['outputs'], 'result.txt').read_text(), 'resumed')
                    self.assertEqual(started.read_text(), 'once\n')
            finally:
                proceed.touch()
