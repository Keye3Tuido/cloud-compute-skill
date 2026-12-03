import asyncio
from contextlib import asynccontextmanager
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

if importlib.util.find_spec('mcp'):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
    from runtime.mcp_server import create_server
else:
    raise unittest.SkipTest('Install requirements-mcp.txt to run MCP tests')

SERVER = Path(__file__).resolve().parents[1] / 'mcp_server.py'


class McpTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.workspace = Path(temporary.name) / 'workspace'
        self.workspace.mkdir()
        self.ssh = self.workspace / 'ssh'
        self.ssh.write_text('#!/bin/sh\nfor arg do command=$arg; done\nexec /bin/sh -c "$command"\n')
        self.ssh.chmod(0o700)
        self.profile = self.workspace / 'profile.json'
        self.profile.write_text(json.dumps({'budget': 1, 'hosts': [{
            'ssh': 'demo', 'speedup': 10, 'up_mbps': 100, 'down_mbps': 100, 'price_per_hour': 1,
        }]}))
        self.manifest = self.workspace / 'job.json'
        self.manifest.write_text(json.dumps({'jobs': [
            {'id': name, 'argv': ['python3', '-c',
             'from pathlib import Path; import sys; print("hello", sys.argv[1]); '
             'Path("out.txt").write_text(sys.argv[1])', name], 'outputs': ['out.txt'],
             'local_seconds': 120} for name in ['one', 'two']]}))

    @asynccontextmanager
    async def connect(self, *args, fixed_profile=False):
        env = {'PATH': f'{self.workspace}:{os.environ["PATH"]}'}
        config = ['--config', str(self.profile)]
        if fixed_profile:
            # A fresh home exercises the same fixed profile location as production.
            env['HOME'] = str(self.workspace.parent)
            config = []
        parameters = StdioServerParameters(
            command=sys.executable, args=[str(SERVER), '--workspace', str(self.workspace), *config, *args],
            env=env)
        async with stdio_client(parameters) as (reader, writer):
            async with ClientSession(reader, writer) as session:
                await asyncio.wait_for(session.initialize(), 10)
                yield session

    async def call(self, session, tool, **values):
        result = await asyncio.wait_for(session.call_tool(tool, values), 10)
        self.assertFalse(result.is_error, result.content)
        return result.structured_content

    async def test_plan_submit_logs_artifacts_and_restart(self):
        async with self.connect() as session:
            listed = await session.list_tools()
            self.assertEqual({tool.name for tool in listed.tools},
                             {'compute_probe', 'compute_check', 'compute_plan', 'compute_submit', 'compute_status', 'compute_logs',
                              'compute_host_list', 'compute_host_inspect'})
            local = await self.call(session, 'compute_probe')
            self.assertEqual(len(local['machines']), 1)
            self.assertTrue(local['machines'][0]['reachable'])
            request = dict(manifest='job.json', jobs=['two'])
            planned = await self.call(session, 'compute_plan', **request)
            self.assertEqual(planned['selected']['lanes'], [{'host': 'local', 'jobs': ['two']}])
            submitted = await self.call(session, 'compute_submit', **request)
            job_id = submitted['job_id']
            for _ in range(100):
                status = await self.call(session, 'compute_status', job_id=job_id)
                if status['state'] != 'running':
                    break
                await asyncio.sleep(0.05)
            self.assertEqual(status['state'], 'succeeded', status)
            self.assertEqual([job['id'] for job in status['jobs']], ['two'])
            self.assertEqual(Path(status['jobs'][0]['outputs'], 'out.txt').read_text(), 'two')
            head = await self.call(session, 'compute_logs', job_id=job_id, max_bytes=7)
            self.assertEqual(head['next_offset'], 7)
            tail = await self.call(session, 'compute_logs', job_id=job_id, offset=head['next_offset'])
            self.assertIn('[local/two] hello two', tail['text'])
            self.assertTrue(tail['eof'])
        async with self.connect() as session:
            self.assertEqual((await self.call(session, 'compute_status', job_id=job_id))['state'], 'succeeded')

    async def test_submission_can_be_recovered_by_request_id_after_reconnect(self):
        request = dict(manifest='job.json', jobs=['two'], request_id='ab' * 16)
        async with self.connect() as session:
            await self.call(session, 'compute_submit', **request)
        async with self.connect() as session:
            for _ in range(100):
                status = await self.call(session, 'compute_status', job_id=request['request_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded')
            self.manifest.unlink()
            retry = await self.call(session, 'compute_submit', **request)
            self.assertEqual(retry['job_id'], request['request_id'])
            conflict = await session.call_tool('compute_submit', {**request, 'jobs': ['one']})
            self.assertTrue(conflict.is_error)
            self.assertIn('request_id_conflict', conflict.content[0].text)
        runs = self.workspace / '.cloud-compute-results/mcp' / request['request_id'] / 'artifacts'
        self.assertEqual(len(list(runs.glob('run-*'))), 1)

    async def test_short_plan_and_submit_do_not_probe_ssh(self):
        called = self.workspace / 'ssh-called'
        self.ssh.write_text(f'#!/bin/sh\ntouch "{called}"\nexit 255\n')
        manifest = json.loads(self.manifest.read_text())
        for shard in manifest['jobs']:
            shard['local_seconds'] = .5
        self.manifest.write_text(json.dumps(manifest))
        async with self.connect('--allow-cloud') as session:
            request = {'manifest': 'job.json', 'use_cloud': True}
            plan = await self.call(session, 'compute_plan', **request, first_check=True)
            self.assertEqual(plan['selected']['mode'], 'local')
            self.assertNotIn('notice', plan)
            submitted = await self.call(session, 'compute_submit', **request, first_check=True)
            job_id = submitted['job_id']
            for _ in range(60):
                status = await self.call(session, 'compute_status', job_id=job_id)
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded', status)
            self.assertEqual(submitted['plan']['mode'], 'local')
        self.assertFalse(called.exists())

    async def test_workspace_and_cloud_permissions(self):
        outside = self.workspace.parent / 'outside.json'
        outside.write_text(self.manifest.read_text())
        (self.workspace / 'escape.json').symlink_to(outside)
        async with self.connect() as session:
            for manifest in ('../outside.json', 'escape.json'):
                result = await session.call_tool('compute_plan', {'manifest': manifest})
                self.assertTrue(result.is_error, result.content)
                self.assertIn('workspace_boundary', result.content[0].text)
            missing = await session.call_tool('compute_plan', {'manifest': 'missing.json'})
            self.assertIn('manifest_not_found', missing.content[0].text)
            result = await session.call_tool('compute_submit', {'manifest': 'job.json', 'use_cloud': True})
            self.assertTrue(result.is_error, result.content)
            self.assertIn('cloud_execution_disabled', result.content[0].text)
            self.assertFalse((self.workspace / '.cloud-compute-results').exists())
        async with self.connect('--allow-cloud') as session:
            local = await self.call(session, 'compute_plan', manifest='job.json')
            remote = await self.call(session, 'compute_plan', manifest='job.json', use_cloud=True)
            self.assertEqual(local['selected']['mode'], 'local')
            self.assertEqual(remote['selected']['mode'], 'remote')

    async def test_restart_safe_submit_exposes_initial_route_and_actual_workers(self):
        manifest = json.loads(self.manifest.read_text())
        manifest['restart_safe'] = True
        self.manifest.write_text(json.dumps(manifest))
        self.ssh.write_text('#!/bin/sh\nfor arg do command=$arg; done\nexec /bin/sh -c "$command"\n')
        async with self.connect('--allow-cloud') as session:
            submitted = await self.call(session, 'compute_submit', manifest='job.json', use_cloud=True)
            self.assertTrue(submitted['background_evaluation'])
            self.assertEqual(submitted['plan']['mode'], 'local')
            for _ in range(100):
                status = await self.call(session, 'compute_status', job_id=submitted['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded')
            self.assertEqual({item['host'] for item in status['jobs']}, {'local'})

    async def test_plan_submit_and_runner_share_a_fresh_hardware_probe(self):
        probes = self.workspace / 'probe-count'
        capacity = self.workspace / 'capacity-count'
        self.ssh.write_text('#!/bin/sh\nfor arg do command=$arg; done\n'
                            'case "$command" in\n'
                            f'  *" capacity-only cpu && mktemp"*) echo hit >> "{capacity}";;\n'
                            f'  *"import platform"*) echo hit >> "{probes}";;\n'
                            'esac\n'
                            'exec /bin/sh -c "$command"\n')
        async with self.connect('--allow-cloud') as session:
            request = dict(manifest='job.json', use_cloud=True, jobs=['one'])
            self.assertEqual((await self.call(session, 'compute_plan', **request))['selected']['mode'], 'remote')
            submitted = await self.call(session, 'compute_submit', **request)
            for _ in range(100):
                status = await self.call(session, 'compute_status', job_id=submitted['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded')
            self.assertEqual(status['jobs'][0]['host'], 'demo')
            self.assertEqual(probes.read_text().splitlines(), ['hit'])
            self.assertEqual(capacity.read_text().splitlines(), ['hit'])

    async def test_cached_probe_rechecks_remote_capacity_before_upload(self):
        uploads = self.workspace / 'uploads'
        self.ssh.write_text('#!/bin/sh\nfor arg do command=$arg; done\n'
                            'case "$command" in\n'
                            '  *" capacity-only cpu && mktemp"*)\n'
                            '    printf \'%s\\n\' \'{"os":"Linux","visible_cpus":4,"memory_available_bytes":0}\'\n'
                            '    exec /bin/sh -c "${command##* && }";;\n'
                            f'  *"tar -xf -"*) echo hit >> "{uploads}";;\n'
                            'esac\nexec /bin/sh -c "$command"\n')
        async with self.connect('--allow-cloud') as session:
            request = dict(manifest='job.json', use_cloud=True, jobs=['one'])
            submitted = await self.call(session, 'compute_submit', **request)
            self.assertEqual(submitted['plan']['mode'], 'remote')
            for _ in range(100):
                status = await self.call(session, 'compute_status', job_id=submitted['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded')
            self.assertEqual(status['jobs'][0]['host'], 'local')
            self.assertFalse(uploads.exists())
            report = json.loads(Path(status['report']).read_text())
            self.assertEqual(report['replans'][0]['failures'][0]['failure_kind'], 'capacity_changed')

    async def test_cloud_submit_excludes_offline_worker_without_check_flag(self):
        self.ssh.write_text('#!/bin/sh\nexit 255\n')
        async with self.connect('--allow-cloud') as session:
            request = dict(manifest='job.json', use_cloud=True, jobs=['two'])
            planned = await self.call(session, 'compute_plan', **request)
            self.assertFalse(planned['probe']['machines'][1]['reachable'])
            submitted = await self.call(session, 'compute_submit', **request)
            self.assertEqual(submitted['plan']['mode'], 'local')
            for _ in range(100):
                status = await self.call(session, 'compute_status', job_id=submitted['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(0.05)
            self.assertEqual(status['state'], 'succeeded')
            self.assertEqual(status['jobs'][0]['host'], 'local')

    async def test_read_only_session_omits_submit(self):
        async with self.connect('--read-only') as session:
            tools = await session.list_tools()
            self.assertNotIn('compute_submit', {tool.name for tool in tools.tools})
            denied = await session.call_tool('compute_probe', {'include_remote': True})
            self.assertTrue(denied.is_error)

    def test_enrollment_rejects_alternate_profile(self):
        with self.assertRaisesRegex(ValueError, 'fixed'):
            create_server(self.workspace, self.profile, allow_cloud=False, allow_enroll=True)

    async def test_plan_without_registered_hosts_keeps_local_route(self):
        async with self.connect('--allow-cloud', fixed_profile=True) as session:
            report = await self.call(session, 'compute_plan', manifest='job.json',
                                     use_cloud=True, check_hosts=True)
            self.assertEqual(report['selected']['mode'], 'local')
            self.assertEqual([machine['host'] for machine in report['probe']['machines']], ['local'])

    async def test_host_management_respects_allowlist_and_workspace(self):
        outside = self.workspace.parent / 'recipe.json'
        outside.write_text('{"check":[["true"]],"setup":[["false"]]}')
        (self.workspace / 'escape.json').symlink_to(outside)
        options = ('--allow-host', 'new-box', '--allow-enroll', '--allow-setup')
        async with self.connect(*options, fixed_profile=True) as session:
            listed = await self.call(session, 'compute_host_list')
            self.assertEqual(listed, {'configured': [], 'candidates': ['new-box']})
            for name, args in [
                ('compute_host_inspect', {'host': 'demo'}),
                ('compute_host_enroll', {'host': 'other', 'estimates': {}}),
                ('compute_host_prepare', {'host': 'new-box', 'recipe': 'escape.json'}),
            ]:
                result = await session.call_tool(name, args)
                self.assertTrue(result.is_error, result.content)
        async with self.connect(*options, '--read-only') as session:
            names = {tool.name for tool in (await session.list_tools()).tools}
            self.assertFalse(names & {'compute_host_enroll', 'compute_host_prepare', 'compute_submit'})
