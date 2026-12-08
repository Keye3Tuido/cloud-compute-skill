import asyncio
from contextlib import asynccontextmanager
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

if importlib.util.find_spec('mcp'):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
    from runtime.mcp_server import SUPERVISOR, create_server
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
        # A temporary home keeps worker speed and availability state out of the user's own files.
        env = {'PATH': f'{self.workspace}:{os.environ["PATH"]}', 'HOME': str(self.workspace.parent)}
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

    async def finish(self, session, job_id):
        for _ in range(100):
            status = await self.call(session, 'compute_status', job_id=job_id)
            if status['state'] != 'running':
                return status
            await asyncio.sleep(0.05)
        self.fail('Run did not finish')

    async def wait_until(self, condition):
        for _ in range(100):
            if condition():
                return
            await asyncio.sleep(0.05)

    async def test_finished_runs_are_pruned_except_running_and_recoverable_runs(self):
        store = self.workspace / '.cloud-compute-results' / 'mcp'
        request = dict(manifest='job.json', jobs=['two'])
        names = lambda: sorted(path.name for path in store.iterdir())
        ids = []
        async with self.connect('--keep-runs', '1') as session:
            async def submit():
                ids.append((await self.call(session, 'compute_submit', **request))['job_id'])
                self.assertEqual((await self.finish(session, ids[-1]))['state'], 'succeeded')
            await submit()
            # A cloud receipt keeps the run available to compute_recover, so pruning skips it.
            artifacts = next((store / ids[0] / 'artifacts').glob('run-*'))
            (artifacts / '.recovery').mkdir(exist_ok=True)
            (artifacts / '.recovery' / 'two.json').write_text('{}')
            for _ in range(3):
                await submit()
            await self.wait_until(lambda: not (store / ids[1]).exists())
            self.assertEqual(names(), sorted([ids[0], ids[2], ids[3]]))
        async with self.connect('--keep-days', '0') as session:
            ids.append((await self.call(session, 'compute_submit', **request))['job_id'])
            await self.finish(session, ids[-1])
            await self.wait_until(lambda: len(names()) == 2)
            self.assertEqual(names(), sorted([ids[0], ids[4]]))

    async def test_submit_same_worker_steps_in_one_call(self):
        self.manifest.write_text(json.dumps({'jobs': [{'id': 'chain', 'steps': [
            ['python3', '-c', 'from pathlib import Path as P; P("intermediate").write_text("done")'],
            ['python3', '-c', 'from pathlib import Path as P; P("out.txt").write_text(P("intermediate").read_text())'],
        ], 'outputs': ['out.txt']}]}))
        async with self.connect() as session:
            submitted = await self.call(session, 'compute_submit', manifest='job.json')
            for _ in range(100):
                status = await self.call(session, 'compute_status', job_id=submitted['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(0.05)
            self.assertEqual(status['state'], 'succeeded', status)
            outputs = Path(status['jobs'][0]['outputs'])
            self.assertEqual((outputs / 'out.txt').read_text(), 'done')
            self.assertFalse((outputs / 'intermediate').exists())

    async def test_submit_dependency_graph_resolves_parents_and_collects_merge(self):
        job = json.loads(self.manifest.read_text())
        job['jobs'].append({'id': 'merge', 'argv': ['python3', '-c',
            'from pathlib import Path as P; P("out.txt").write_text(P("first").read_text() + P("second").read_text())'],
            'outputs': ['out.txt'], 'from_jobs': {'first': ['one', 'out.txt'], 'second': ['two', 'out.txt']},
            'local_seconds': 1})
        self.manifest.write_text(json.dumps(job))
        async with self.connect() as session:
            submission = await self.call(session, 'compute_submit', manifest='job.json', jobs=['merge'])
            self.assertEqual(submission['task_structure']['stages'], [['one', 'two'], ['merge']])
            self.assertTrue(submission['initial_stage_only'])
            for _ in range(100):
                status = await self.call(session, 'compute_status', job_id=submission['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded')
            self.assertEqual(Path(status['directory'], 'merge/out.txt').read_text(), 'onetwo')
            report = json.loads(Path(status['report']).read_text())
            self.assertEqual(report['stages'][1]['input_bytes'], 1024 + len('onetwo'))

    async def test_submit_calibrates_a_worker_rejected_by_its_generic_speed(self):
        profile = json.loads(self.profile.read_text())
        profile['hosts'][0].update(speedup=.01, setup_seconds=.01, transfer_seconds=.01)
        self.profile.write_text(json.dumps(profile))
        self.ssh.write_text('#!/bin/sh\nfor arg do command=$arg; done\n'
                            'export TEST_REMOTE=1\nexec /bin/sh -c "$command"\n')
        script = self.workspace / 'work.py'
        script.write_text('import os, sys, time\nfrom pathlib import Path\n'
                          'if sys.argv[1] == "sample": time.sleep(.05)\n'
                          'else:\n'
                          '    if "TEST_REMOTE" not in os.environ: time.sleep(6)\n'
                          '    Path("out.txt").write_text("same result")\n')
        self.manifest.write_text(json.dumps({
            'optimize': 'fastest', 'restart_safe': True, 'shared': ['work.py'],
            'calibration': {'argv': ['python3', 'work.py', 'sample'], 'local_seconds': 1, 'timeout_seconds': 2},
            'jobs': [{'id': 'full', 'argv': ['python3', 'work.py', 'full'], 'outputs': ['out.txt'],
                      'local_seconds': 30, 'output_mb': .001}],
        }))
        async with self.connect('--allow-cloud', fixed_profile=True) as session:
            # Keep calibration and reservations isolated from the installed service.
            fixed = self.workspace.parent / '.config/cloud-compute-skill/profile.json'
            fixed.parent.mkdir(parents=True)
            fixed.write_text(self.profile.read_text())
            request = dict(manifest='job.json', use_cloud=True)
            plan = await self.call(session, 'compute_plan', **request)
            self.assertEqual(plan['selected']['mode'], 'local')
            self.assertEqual(plan['uncalibrated_workers'], ['demo'])
            submitted = await self.call(session, 'compute_submit', **request)
            self.assertTrue(submitted['background_evaluation'])
            for _ in range(150):
                status = await self.call(session, 'compute_status', job_id=submitted['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded', status)
            self.assertEqual(status['jobs'][0]['host'], 'demo')
            self.assertEqual(Path(status['jobs'][0]['outputs'], 'out.txt').read_text(), 'same result')
            report = json.loads(Path(status['report']).read_text())
            self.assertGreater(report['calibration']['workers']['demo']['command_seconds'], 0)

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

    def recovery_fixture(self):
        job_id = 'a' * 32
        directory = self.workspace / '.cloud-compute-results' / 'mcp' / job_id
        artifacts = directory / 'artifacts' / 'run-fixture'
        (artifacts / '.status').mkdir(parents=True)
        (directory / 'run.lock').touch()
        return job_id, directory, artifacts

    async def test_compute_status_uses_published_summary_if_exit_receipt_was_lost(self):
        job_id, directory, artifacts = self.recovery_fixture()
        result = {'id': 'one', 'state': 'succeeded', 'exit_code': 0}
        (artifacts / '.status' / 'one.json').write_text(json.dumps(result))
        summary = {'jobs': [result], 'task_structure': {'stages': [['one']]}}
        (artifacts / 'summary.json').write_text(json.dumps(summary))
        async with self.connect('--allow-cloud') as session:
            status = await self.call(session, 'compute_status', job_id=job_id)
            self.assertEqual((status['state'], status['exit_code']), ('succeeded', 0))
            self.assertEqual(json.loads(Path(status['report']).read_text()), summary)
            recovered = await self.call(session, 'compute_recover', job_id=job_id)
            self.assertEqual(recovered['state'], 'succeeded')
            # An earlier failed attempt's receipt can still exist when the new report was published.
            (directory / 'exit_code').write_text('1')
            status = await self.call(session, 'compute_status', job_id=job_id)
            self.assertEqual((status['state'], status['exit_code']), ('succeeded', 0))

    async def test_failed_recovery_launch_keeps_prior_report_and_receipt(self):
        job_id, directory, artifacts = self.recovery_fixture()
        (artifacts / '.recovery').mkdir()
        (artifacts / '.recovery' / 'one.json').write_text('{}')
        (directory / 'exit_code').write_text('1')
        report = directory / 'report.json'
        previous = {'jobs': [{'id': 'one', 'state': 'result_unavailable'}]}
        report.write_text(json.dumps(previous))
        server = create_server(self.workspace, self.profile, allow_cloud=True)
        with patch('runtime.mcp_server.subprocess.Popen', side_effect=OSError('injected launch failure')):
            with self.assertRaisesRegex(Exception, 'recovery_start_failed'):
                await server.call_tool('compute_recover', {'job_id': job_id})
        status = (await server.call_tool('compute_status', {'job_id': job_id})).structured_content
        self.assertEqual((status['state'], status['exit_code']), ('failed', 1))
        self.assertEqual(json.loads(Path(status['report']).read_text()), previous)
        # A worker that starts and writes invalid output also cannot replace the previous report.
        broken = self.workspace / 'broken.py'
        broken.write_text('print("incomplete report")\nraise SystemExit(2)\n')
        with patch('runtime.mcp_server.RUNNER', broken):
            await server.call_tool('compute_recover', {'job_id': job_id})
        for _ in range(100):
            status = (await server.call_tool('compute_status', {'job_id': job_id})).structured_content
            if status['state'] != 'running':
                break
            await asyncio.sleep(.05)
        self.assertEqual((status['state'], status['exit_code']), ('failed', 1))
        self.assertEqual(json.loads(Path(status['report']).read_text()), previous)

    async def test_runner_keeps_job_running_after_supervisor_is_killed(self):
        job_id, directory, artifacts = self.recovery_fixture()
        ready = directory / 'runner-started'
        proceed = directory / 'runner-proceed'
        code = ('from pathlib import Path\nimport sys, time\n'
                'ready, proceed, report = map(Path, sys.argv[1:])\nready.touch()\n'
                'deadline = time.monotonic() + 10\n'
                'while not proceed.exists():\n'
                '    if time.monotonic() >= deadline: raise SystemExit(2)\n'
                '    time.sleep(.02)\n'
                'pending = report.with_suffix(".tmp")\n'
                'pending.write_text(\'{"jobs": [{"id": "one", "state": "succeeded"}]}\')\n'
                'pending.replace(report)\n')
        with (directory / 'run.lock').open('rb') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            supervisor = subprocess.Popen([sys.executable, '-c', SUPERVISOR, str(directory / 'exit_code'),
                '-1', str(lock.fileno()), sys.executable, '-c', code, str(ready), str(proceed),
                str(artifacts / 'summary.json')], pass_fds=(lock.fileno(),))
        with supervisor:
            try:
                for _ in range(100):
                    if ready.exists():
                        break
                    await asyncio.sleep(.02)
                self.assertTrue(ready.exists())
                supervisor.kill()
                supervisor.wait(timeout=2)
                async with self.connect('--allow-cloud') as session:
                    running = await self.call(session, 'compute_status', job_id=job_id)
                    self.assertEqual(running['state'], 'running')
                    self.assertEqual((await self.call(session, 'compute_recover', job_id=job_id))['state'], 'running')
                    proceed.touch()
                    for _ in range(100):
                        done = await self.call(session, 'compute_status', job_id=job_id)
                        if done['state'] != 'running':
                            break
                        await asyncio.sleep(.02)
                    self.assertEqual((done['state'], done['exit_code']), ('succeeded', 0))
                    self.assertFalse((directory / 'exit_code').exists())
            finally:
                proceed.touch()

    async def test_compute_recover_resumes_failed_download_without_resubmission(self):
        payload = os.urandom(384 * 1024)
        (self.workspace / 'payload').write_bytes(payload)
        runs = self.workspace / 'executions'
        restored = self.workspace / 'restored'
        cut = self.workspace / 'download-cut'
        self.ssh.write_text('#!/bin/sh\nfor arg do command=$arg; done\n'
            'case "$command" in *"Missing or unsafe output"*)\n'
            f'  if [ ! -f "{restored}" ]; then\n'
            f'    if [ ! -f "{cut}" ]; then touch "{cut}";\n'
            '      /bin/sh -c "$command" 2>/dev/null | head -c 180000; fi; exit 255; fi;;\n'
            'esac\nexec /bin/sh -c "$command"\n')
        manifest = json.loads(self.manifest.read_text())
        shard = manifest['jobs'][1]
        shard.update(inputs=['payload'], output_mb=.4, argv=['python3', '-c',
            'from pathlib import Path\n'
            f'with Path({str(runs)!r}).open("a") as log: log.write("once\\n")\n'
            'Path("out.txt").write_bytes(Path("payload").read_bytes())\n'])
        self.manifest.write_text(json.dumps(manifest))

        async def finish(session, job_id):
            for _ in range(150):
                last = await self.call(session, 'compute_status', job_id=job_id)
                if last['state'] != 'running':
                    return last
                await asyncio.sleep(.05)
            self.fail('Job did not finish')

        async with self.connect('--allow-cloud') as session:
            submitted = await self.call(session, 'compute_submit', manifest='job.json', jobs=['two'], use_cloud=True)
            job_id = submitted['job_id']
            status = await finish(session, job_id)
            self.assertEqual(status['jobs'][0]['state'], 'result_unavailable')
            self.assertEqual(status['recoverable_shards'], ['two'])
        restored.touch()
        async with self.connect('--allow-cloud') as session:
            resumed = await self.call(session, 'compute_recover', job_id=job_id)
            self.assertEqual(resumed['job_id'], job_id)
            status = await finish(session, job_id)
            self.assertEqual(status['state'], 'succeeded', status)
            self.assertEqual(Path(status['jobs'][0]['outputs'], 'out.txt').read_bytes(), payload)
            logs = await self.call(session, 'compute_logs', job_id=job_id, max_bytes=65536)
            self.assertGreaterEqual(logs['text'].count('Resuming download at byte 180000'), 2)
            self.assertEqual(runs.read_text(), 'once\n')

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
            self.assertIn('本次未探测', plan['notice'])
            submitted = await self.call(session, 'compute_submit', **request, first_check=True)
            job_id = submitted['job_id']
            for _ in range(60):
                status = await self.call(session, 'compute_status', job_id=job_id)
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded', status)
            self.assertEqual(submitted['plan']['mode'], 'local')
            self.assertIn('本次未探测', submitted['notice'])
            profile = json.loads(self.profile.read_text())
            profile['hosts'][0]['down_mbps'] = 90
            self.profile.write_text(json.dumps(profile))
            changed = await self.call(session, 'compute_plan', **request)
            self.assertIn('配置已更新', changed['notice'])
            same = await self.call(session, 'compute_plan', **request)
            self.assertNotIn('notice', same)
        self.assertFalse(called.exists())

    async def test_environment_pending_is_reported_on_every_authorized_submission(self):
        called = self.workspace / 'ssh-called'
        self.ssh.write_text(f'#!/bin/sh\ntouch "{called}"\nexit 255\n')
        pending = {'ssh': 'demo', 'authorization': 'authorized', 'attention': 'environment_needed',
                   'environment_missing': ['python3']}
        self.profile.write_text(json.dumps({'hosts': [], 'inactive_hosts': [pending]}))
        async with self.connect('--allow-cloud') as session:
            check = await self.call(session, 'compute_check')
            self.assertIn('demo', check['notice'])
            self.assertIn('python3', check['notice'])
            self.assertEqual(check['available'], [])
            request = {'manifest': 'job.json', 'use_cloud': True}
            for _ in range(2):
                submit = await self.call(session, 'compute_submit', **request)
                self.assertEqual(submit['plan']['mode'], 'local')
                self.assertIn('demo', submit['notice'])
                self.assertIn('python3', submit['notice'])
                self.assertIn('本机', submit['notice'])
                for _ in range(60):
                    status = await self.call(session, 'compute_status', job_id=submit['job_id'])
                    if status['state'] != 'running':
                        break
                    await asyncio.sleep(.05)
                self.assertEqual(status['state'], 'succeeded', status)
                self.assertEqual(status['notice'], submit['notice'])
            local = await self.call(session, 'compute_plan', manifest='job.json')
            self.assertNotIn('notice', local)
            needs_cloud_only = json.loads(self.manifest.read_text())
            needs_cloud_only['requires'] = ['cuda']
            self.manifest.write_text(json.dumps(needs_cloud_only))
            blocked = await session.call_tool('compute_submit', request)
            self.assertTrue(blocked.is_error)
            self.assertIn('python3', str(blocked.content))
        self.assertFalse(called.exists())

    async def test_registered_worker_that_loses_python_reports_environment(self):
        self.ssh.write_text('#!/bin/sh\nexit 127\n')
        async with self.connect('--allow-cloud') as session:
            check = await self.call(session, 'compute_check')
            self.assertEqual(check['environment_issues'], {'demo': ['python3']})
            plan = await self.call(session, 'compute_plan', manifest='job.json', use_cloud=True)
            self.assertEqual(plan['selected']['mode'], 'local')
            self.assertIn('python3', plan['notice'])

    async def test_late_environment_failure_is_visible_in_status(self):
        self.ssh.write_text('#!/bin/sh\nexit 127\n')
        manifest = json.loads(self.manifest.read_text())
        manifest['restart_safe'] = True
        shard = manifest['jobs'][1]
        shard['argv'][2] = 'import time; time.sleep(1); ' + shard['argv'][2]
        self.manifest.write_text(json.dumps(manifest))
        async with self.connect('--allow-cloud') as session:
            submit = await self.call(session, 'compute_submit', manifest='job.json', jobs=['two'], use_cloud=True)
            self.assertTrue(submit['background_evaluation'])
            for _ in range(80):
                status = await self.call(session, 'compute_status', job_id=submit['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded', status)
            self.assertIn('demo（缺少 python3）', status['notice'])
            self.assertIn('本次走本机', status['notice'])

    async def test_status_carries_live_background_availability(self):
        self.ssh.write_text(
            '#!/bin/sh\nfor arg do command=$arg; done\n'
            'case "$command" in\n'
            '  *CUDA_PROBE*) echo \'{"os":"Linux","cuda_devices":1}\'; exit 0;;\n'
            'esac\nexec /bin/sh -c "$command"\n')
        manifest = json.loads(self.manifest.read_text())
        manifest['restart_safe'] = True
        shard = manifest['jobs'][1]
        shard['argv'][2] = 'import time; time.sleep(3); ' + shard['argv'][2]
        self.manifest.write_text(json.dumps(manifest))
        async with self.connect('--allow-cloud') as session:
            result = await self.call(session, 'compute_submit', manifest='job.json', jobs=['two'],
                                     use_cloud=True, first_check=True)
            self.assertTrue(result['background_evaluation'])
            for _ in range(80):
                status = await self.call(session, 'compute_status', job_id=result['job_id'])
                if status.get('notice') or status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'running')
            self.assertIn('云算力可用：demo', status['notice'])
            self.assertNotIn('CUDA', status['notice'])
            for _ in range(120):
                status = await self.call(session, 'compute_status', job_id=result['job_id'])
                if status['state'] != 'running':
                    break
                await asyncio.sleep(.05)
            self.assertEqual(status['state'], 'succeeded', status)
            self.assertIn('云算力可用：demo', status['notice'])
            observed = await self.call(session, 'compute_probe', include_remote=True)
            self.assertIn('demo', observed['cuda_hosts'])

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
                            f'  *" capacity-only cpu && workspace="*) echo hit >> "{capacity}";;\n'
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
                            '  *" capacity-only cpu && workspace="*)\n'
                            '    printf \'%s\\n\' \'{"os":"Linux","visible_cpus":4,"memory_available_bytes":0}\'\n'
                            '    exec /bin/sh -c "workspace=${command#*workspace=}";;\n'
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
