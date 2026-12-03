import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import unittest

CLI = Path(__file__).resolve().parents[1] / 'cloud_compute.py'


class CloudComputeTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.ssh = self.root / 'ssh'
        self.ssh.write_text('#!/bin/sh\nfor arg do command=$arg; done\nexec /bin/sh -c "$command"\n')
        self.ssh.chmod(0o700)
        self.home = self.root / 'remote home'
        self.home.mkdir()
        (self.root / 'script.py').write_text(
            'from pathlib import Path\nimport sys\n'
            'print("start", sys.argv[1], flush=True)\n'
            'if len(sys.argv) > 2: assert Path(sys.argv[2]).stat().st_size > 0\n'
            'Path("result.txt").write_text(Path("shared.txt").read_text() + sys.argv[1])\n'
        )
        (self.root / 'shared.txt').write_text('done ')
        self.job = {'shared': ['script.py', 'shared.txt'], 'jobs': [self.shard('a')]}
        self.profile = {'local_slots': 1, 'budget': 1, 'hosts': [{
            'ssh': 'demo', 'slots': 2, 'speedup': 10, 'up_mbps': 100,
            'down_mbps': 100, 'setup_seconds': 1, 'transfer_seconds': 0.5,
            'price_per_hour': 1,
        }]}

    def shard(self, name, seconds=100):
        return {'id': name, 'argv': ['python3', 'script.py', name],
                'outputs': ['result.txt'], 'local_seconds': seconds}

    def invocation(self, mode, *extra):
        (self.root / 'job.json').write_text(json.dumps(self.job))
        (self.root / 'profile.json').write_text(json.dumps(self.profile))
        env = {**os.environ, 'HOME': str(self.home), 'PATH': f'{self.root}:{os.environ["PATH"]}'}
        return ([sys.executable, str(CLI), mode, 'job.json', '--config', 'profile.json', *extra],
                {'cwd': self.root, 'env': env})

    def cli(self, mode, *extra):
        argv, options = self.invocation(mode, *extra)
        return subprocess.run(argv, **options, capture_output=True, text=True, timeout=20)

    def plan(self, *args):
        result = self.cli('plan', *args)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def run_job(self, *args):
        result = self.cli('run', *args)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result, Path(json.loads(result.stdout)['directory'])

    def test_local_is_default_and_runs(self):
        self.assertEqual(self.plan()['selected']['mode'], 'local')
        result, directory = self.run_job()
        self.assertIn('[local/a] start a', result.stderr)
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')
        self.assertEqual(list(self.home.iterdir()), [])

    def test_whole_remote_stages_and_returns_results(self):
        self.profile['hosts'][0]['compress'] = True
        (self.root / 'extra.dat').write_text('a' * 50)
        self.job['jobs'][0]['inputs'] = ['extra.dat']
        self.job['jobs'][0]['argv'].append('extra.dat')
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'remote')
        self.assertEqual(self.plan('--allow-cloud')['selected']['transfer'], 'bulk')
        result, directory = self.run_job('--allow-cloud')
        self.assertIn('[demo/a] start a', result.stderr)
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')
        self.assertEqual(list(self.home.iterdir()), [])

    def test_slow_upload_or_budget_keeps_local(self):
        self.profile['hosts'][0]['up_mbps'] = 0.001
        (self.root / 'shared.txt').write_bytes(b'x' * 100_000)
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.profile['hosts'][0]['up_mbps'] = 100
        self.profile['budget'] = 0
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')

    def test_split_can_choose_rolling_and_receive_each_shard(self):
        self.profile['hosts'][0].update(slots=2, speedup=1.5, up_mbps=1)
        self.job['jobs'] = [self.shard(name, 300 if name == 'a' else 100) for name in 'abcd']
        for shard in self.job['jobs']:
            name = shard['id'] + '.dat'
            (self.root / name).write_bytes(b'x' * (5 if name.startswith('a') else 1_000_000))
            shard['inputs'] = [name]
            shard['argv'].append(name)
        selected = self.plan('--allow-cloud')['selected']
        self.assertEqual(selected['mode'], 'split')
        self.assertEqual(selected['transfer'], 'rolling')
        self.assertEqual({lane['host'] for lane in selected['lanes']}, {'local', 'demo'})
        _, directory = self.run_job('--allow-cloud')
        for name in 'abcd':
            self.assertEqual((directory / name / 'result.txt').read_text(), f'done {name}')
            self.assertEqual(json.loads((directory / '.status' / f'{name}.json').read_text())['exit_code'], 0)

    def test_symlink_inputs_rejected(self):
        (self.root / 'link').symlink_to(self.root / 'shared.txt')
        self.job['shared'].append('link')
        result = self.cli('plan', '--allow-cloud')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('link', result.stderr)

    def test_gpu_tag_has_no_cpu_fallback(self):
        self.job['requires'] = ['cuda']
        self.assertNotEqual(self.cli('plan', '--allow-cloud').returncode, 0)
        self.profile['hosts'][0]['tags'] = ['cuda']
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'remote')

    def test_sample_override_and_egress_prices(self):
        host = self.profile['hosts'][0]
        host['speedup'] = 0.5
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.assertEqual(self.plan('--allow-cloud', '--sample-worker', 'demo')['selected']['mode'], 'remote')
        host.update(speedup=10, down_price_per_gb=2000)
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.assertEqual(self.cli('plan', '--allow-cloud', '--sample-worker', 'demo').returncode, 2)

    def test_missing_estimates_do_not_upload(self):
        del self.job['jobs'][0]['local_seconds']
        data = self.plan('--allow-cloud')
        self.assertEqual(data['selected']['mode'], 'local')
        self.assertIsNone(data['local_baseline_seconds'])
        self.assertFalse(data['estimates_complete'])

    def test_streams_remote_progress_before_job_exits(self):
        signal_file = self.home / 'ready'
        code = ('from pathlib import Path; import time,sys\n'
                'print("remote progress", flush=True)\n'
                'while not Path(sys.argv[1]).is_file(): time.sleep(0.03)\n')
        self.job['jobs'][0].update(argv=['python3', '-c', code, str(signal_file)],
                                   outputs=[], timeout_seconds=8)
        argv, options = self.invocation('run', '--allow-cloud')
        with subprocess.Popen(argv, **options, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as runner:
            try:
                received = b''
                while b'[demo/a] remote progress' not in received:
                    self.assertTrue(select.select([runner.stderr], [], [], 5)[0], received)
                    data = os.read(runner.stderr.fileno(), 8192)
                    self.assertTrue(data, received)
                    received += data
                self.assertIsNone(runner.poll())
            finally:
                signal_file.touch()
                runner.communicate(timeout=10)
            self.assertEqual(runner.returncode, 0)

    def test_command_timeout_receives_failed_status(self):
        self.job['jobs'][0].update(argv=['python3', '-c', 'import time; time.sleep(10)'],
                                   outputs=[], timeout_seconds=1)
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['exit_code'], 124)

    def test_probe_compares_local_and_multiple_remote_hosts(self):
        spare = {**self.profile['hosts'][0], 'ssh': 'spare'}
        offline = {**spare, 'ssh': 'offline'}
        self.profile['hosts'].extend([spare, offline])
        self.ssh.write_text('#!/bin/sh\nfor arg do\n  if [ "$arg" = offline ]; then exit 255; fi\n  command=$arg\ndone\nexec /bin/sh -c "$command"\n')
        (self.root / 'profile.json').write_text(json.dumps(self.profile))
        env = {**os.environ, 'HOME': str(self.home), 'PATH': f'{self.root}:{os.environ["PATH"]}'}
        result = subprocess.run([sys.executable, str(CLI), 'probe', '--remote', '--config', 'profile.json'],
                                cwd=self.root, env=env, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertTrue(report['observed_at'])
        machines = {item['host']: item for item in report['machines']}
        self.assertEqual(set(machines), {'local', 'demo', 'spare', 'offline'})
        for host in ('local', 'demo', 'spare'):
            self.assertTrue(machines[host]['reachable'])
            self.assertGreater(machines[host]['logical_cpus'], 0)
            self.assertTrue(machines[host]['cpu'])
        self.assertFalse(machines['offline']['reachable'])
        filtered = self.plan('--allow-cloud', '--check-hosts')
        self.assertFalse(any(lane['host'] == 'offline' for route in filtered['candidates'] for lane in route['lanes']))

    def test_similar_machines_share_pending_work_without_duplicates(self):
        self.profile['dynamic'] = True
        self.profile['hosts'][0].update(slots=1, speedup=1)
        self.profile['hosts'].append({**self.profile['hosts'][0], 'ssh': 'spare'})
        self.job['jobs'] = [self.shard(name) for name in 'abcdefghi']
        script = self.root / 'script.py'
        script.write_text('import time\ntime.sleep(0.35)\n' + script.read_text())
        plan = self.plan('--allow-cloud')['selected']
        self.assertEqual(plan['dispatch'], 'dynamic')
        self.assertEqual({lane['host'] for lane in plan['lanes']}, {'local', 'demo', 'spare'})
        result, directory = self.run_job('--allow-cloud')
        jobs = json.loads(result.stdout)['jobs']
        self.assertEqual({item['host'] for item in jobs}, {'local', 'demo', 'spare'})
        self.assertEqual([item['id'] for item in jobs], list('abcdefghi'))
        for name in 'abcdefghi':
            self.assertEqual((directory / name / 'result.txt').read_text(), f'done {name}')

    def test_exit_failure_is_reported(self):
        self.job['jobs'][0].update(argv=['python3', '-c', 'raise SystemExit(9)'], outputs=[])
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['exit_code'], 9)


if __name__ == '__main__':
    unittest.main()
