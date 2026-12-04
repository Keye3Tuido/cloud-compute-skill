import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import time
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

    def test_dashboard_withdraws_worker_before_next_queued_job(self):
        from runtime.host_dashboard import Dashboard

        self.profile['hosts'][0]['slots'] = 1
        self.job['jobs'] = [self.shard('a'), self.shard('b')]
        script = self.root / 'script.py'
        workload = script.read_text()
        dashboard = Dashboard(self.root / 'profile.json', self.home / '.ssh/config')
        for action in ('disable', 'delete'):
            with self.subTest(action=action):
                started = self.root / f'{action}.started'
                proceed = self.root / f'{action}.proceed'
                script.write_text(workload + f'\nif sys.argv[1] == "a":\n'
                                  f'    Path({str(started)!r}).touch()\n'
                                  '    import time\n'
                                  '    deadline = time.monotonic() + 8\n'
                                  f'    while not Path({str(proceed)!r}).exists():\n'
                                  '        assert time.monotonic() < deadline\n'
                                  '        time.sleep(.02)\n')
                argv, options = self.invocation('run', '--allow-cloud')
                with subprocess.Popen(argv, **options, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
                    try:
                        deadline = time.monotonic() + 7
                        while child.poll() is None and not started.exists() and time.monotonic() < deadline:
                            time.sleep(.02)
                        self.assertTrue(started.exists(), 'First shard did not start')
                        dashboard.change('demo', action)
                    finally:
                        proceed.touch()
                        stdout, stderr = child.communicate(timeout=10)
                self.assertEqual(child.returncode, 0, stderr)
                jobs = json.loads(stdout)['jobs']
                self.assertEqual([(job['id'], job['host'], job['state']) for job in jobs],
                                 [('a', 'demo', 'succeeded'), ('b', 'local', 'succeeded')])

    def test_local_is_default_and_runs(self):
        self.assertEqual(self.plan()['selected']['mode'], 'local')
        result, directory = self.run_job()
        self.assertIn('[local/a] start a', result.stderr)
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')
        self.assertEqual(list(self.home.iterdir()), [])

    def test_short_scan_plan_and_run_skip_ssh_with_cloud_allowed(self):
        called = self.root / 'ssh-called'
        self.simulate_ssh(f'touch "{called}"; exit 255')
        self.job['jobs'] = [self.shard(name, seconds=.471) for name in 'abcd']
        report = self.plan('--allow-cloud', '--check-hosts', '--first-check')
        self.assertEqual(report['selected']['mode'], 'local')
        self.assertNotIn('notice', report)
        self.assertEqual(report['remote_probe_seconds'], 0)
        result, directory = self.run_job('--allow-cloud')
        self.assertEqual(json.loads(result.stdout)['selected']['mode'], 'local')
        self.assertEqual((directory / 'd/result.txt').read_text(), 'done d')
        self.assertFalse(called.exists())

    def test_scan_baseline_accounts_for_local_parallelism_and_explicit_cap(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        del self.profile['local_slots']
        self.profile['hosts'][0]['setup_seconds'] = 30
        called = self.root / 'ssh-called'
        self.simulate_ssh(f'touch "{called}"; exit 255')
        self.job['jobs'] = [self.shard(f'group-{index}', seconds=.471) for index in range(96)]
        # Eight available cores, with only enough RAM for four concurrent shards.
        hardware = {'visible_cpus': 12, 'cpu_quota': 8, 'memory_available_bytes': 4 << 30}
        with patch('runtime.cloud_compute.host_probe.local_capacity', return_value=hardware):
            for count, cap, expected_lanes, expected_seconds in (
                (4, None, 4, .471), (96, None, 4, 11.304), (96, 2, 2, 22.608),
            ):
                with self.subTest(count=count, cap=cap):
                    if cap is not None:
                        self.profile['local_slots'] = cap
                    self.invocation('plan')
                    ids = [shard['id'] for shard in self.job['jobs'][:count]]
                    report = build_plan(self.root / 'job.json', self.root / 'profile.json',
                                        allow_cloud=cap is None, job_ids=ids)[3]
                    self.assertAlmostEqual(report['local_baseline_seconds'], expected_seconds)
                    self.assertEqual(len(report['selected']['lanes']), expected_lanes)
        self.assertFalse(called.exists())

    def test_fast_network_can_justify_cloud_below_the_old_cutoff(self):
        self.job['jobs'][0]['local_seconds'] = 4
        self.profile['hosts'][0].update(speedup=100, setup_seconds=0, transfer_seconds=.005)
        report = self.plan('--allow-cloud')
        self.assertEqual(report['selected']['mode'], 'remote')
        self.assertGreater(report['remote_probe_seconds'], 0)
        self.assertGreater(report['probe']['machines'][1]['ssh_seconds'], 0)

    def test_large_declared_output_can_rule_out_probe_for_long_job(self):
        called = self.root / 'ssh-called'
        self.simulate_ssh(f'touch "{called}"; exit 255')
        self.job['jobs'][0]['output_mb'] = 2000
        self.profile['hosts'][0]['down_mbps'] = 10
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.assertFalse(called.exists())

    def test_restart_safe_keeps_finished_shard_and_switches_to_remote(self):
        self.job.update(restart_safe=True, jobs=[self.shard('short', 1), self.shard('long', 16)])
        self.profile['local_slots'] = 2
        self.profile['hosts'][0].update(speedup=50, setup_seconds=0, transfer_seconds=.01)
        self.simulate_ssh('export TEST_CLOUD=1; case "$command" in *"import platform"*) sleep .5;; esac')
        with (self.root / 'script.py').open('a') as script:
            script.write('import os, time\n'
                         'if sys.argv[1] == "long" and "TEST_CLOUD" not in os.environ:\n'
                         '    time.sleep(8)\n')
        result, directory = self.run_job('--allow-cloud')
        summary = json.loads(result.stdout)
        self.assertEqual({job['id']: job['host'] for job in summary['jobs']}, {'short': 'local', 'long': 'demo'})
        self.assertEqual((directory / 'long/result.txt').read_text(), 'done long')
        self.assertEqual(summary['switch']['canceled'], ['long'])
        self.assertLess(summary['total_seconds'], 5)

    def test_finished_local_run_cancels_background_probe(self):
        self.job['restart_safe'] = True
        self.profile['hosts'][0].update(speedup=50, setup_seconds=0, transfer_seconds=.01)
        self.simulate_ssh('sleep 8')
        result, _ = self.run_job('--allow-cloud')
        summary = json.loads(result.stdout)
        self.assertEqual(summary['jobs'][0]['host'], 'local')
        self.assertLess(summary['total_seconds'], 3)

    def test_restart_safe_job_respects_local_only_policy(self):
        self.job['restart_safe'] = True
        called = self.root / 'ssh-called'
        self.simulate_ssh(f'touch "{called}"; exit 255')
        result, _ = self.run_job()
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['host'], 'local')
        self.assertFalse(called.exists())

    def test_probe_reuse_expires_and_detects_configuration_changes(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        self.invocation('plan')
        args = (self.root / 'job.json', self.root / 'profile.json', True)
        machine = {'host': 'demo', 'reachable': True, 'visible_cpus': 2, 'memory_available_bytes': 4 << 30}
        planning = {}
        with patch('runtime.cloud_compute.probe_hosts', return_value={'machines': [machine]}) as probe:
            build_plan(*args, planning=planning)
            observation = planning['observation']
            self.assertTrue(build_plan(*args, observation=observation)[3]['remote_probe_reused'])
            build_plan(*args, observation={**observation, 'measured_at': time.monotonic() - 6})
            self.profile['hosts'][0]['speedup'] = 20
            self.invocation('plan')
            build_plan(*args, observation=observation)
            self.assertEqual(probe.call_count, 3)

    def test_synchronous_probe_cannot_use_the_full_ssh_timeout_for_a_short_job(self):
        self.job['jobs'][0].update(local_seconds=2, output_mb=0)
        self.profile['hosts'][0].update(speedup=20, setup_seconds=0, transfer_seconds=.01)
        self.simulate_ssh('sleep 3; exit 255')
        result, directory = self.run_job('--allow-cloud')
        summary = json.loads(result.stdout)
        self.assertEqual(summary['jobs'][0]['host'], 'local')
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')
        self.assertLess(summary['remote_probe_seconds'], 1)
        self.assertEqual(summary['probe']['machines'][1]['failure_kind'], 'timeout')

    def test_local_trial_finishes_when_parent_exits_with_a_child_holding_stdout(self):
        from threading import Event
        from runtime.cloud_compute import stream

        argv = [sys.executable, '-u', '-c', 'import subprocess, sys; '
                'subprocess.Popen([sys.executable, "-c", "import time; time.sleep(6)"]); '
                'print("completed", flush=True)']
        from unittest.mock import patch
        started = time.monotonic()
        with patch('runtime.cloud_compute.log') as log:
            self.assertEqual(stream(argv, 'local/a', timeout=2, cancel=Event()), 0)
        log.assert_called_once_with('[local/a] completed')
        self.assertLess(time.monotonic() - started, 1.2)

    def test_large_plan_reports_availability_without_a_second_ssh_probe(self):
        called = self.root / 'ssh-called'
        self.simulate_ssh(f'printf "hit\\n" >> "{called}"; exec /bin/sh -c "$command"')
        report = self.plan('--allow-cloud', '--first-check')
        self.assertEqual(report['selected']['mode'], 'remote')
        self.assertIn('demo', report['notice'])
        self.assertNotIn('notice', self.plan('--allow-cloud'))
        self.assertEqual(called.read_text().splitlines(), ['hit', 'hit'])

    def test_slow_probe_can_rule_out_a_marginal_cloud_gain(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        self.job['jobs'][0]['local_seconds'] = 20
        self.profile['hosts'][0].update(speedup=2, setup_seconds=5.3, transfer_seconds=.1)
        self.invocation('plan')
        def delayed_probe(*args, **kwargs):
            time.sleep(1)
            return {'machines': [{'host': 'demo', 'reachable': True, 'ssh_seconds': .1,
                                  'visible_cpus': 2, 'memory_available_bytes': 4 << 30}]}
        from runtime.cloud_compute import probe_hosts
        def original_or_delayed(*args, **kwargs):
            return delayed_probe() if args[1] else probe_hosts(*args, **kwargs)
        with patch('runtime.cloud_compute.probe_hosts', new=original_or_delayed):
            report = build_plan(self.root / 'job.json', self.root / 'profile.json', allow_cloud=True)[3]
        remote = min(route['estimated_seconds'] for route in report['candidates'] if route['mode'] == 'remote')
        self.assertLess(remote, 16)
        self.assertGreater(remote + report['remote_probe_seconds'], 16)
        self.assertEqual(report['selected']['mode'], 'local')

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
        # The SSH fixture shares HOME with the caller, so its only remnant is local coordination state.
        self.assertEqual([path.name for path in self.home.iterdir()], ['.local'])
        self.assertFalse(list((self.home / '.local/state/cloud-compute-skill/reservations/demo').glob('*.lock')))

    def simulate_ssh(self, fault):
        self.ssh.write_text('#!/bin/sh\nfor arg do host=$command; command=$arg; done\n'
                            + fault + '\nexec /bin/sh -c "$command"\n')

    def test_default_probe_filters_an_offline_host_before_upload(self):
        self.simulate_ssh('echo "$command" >> "$HOME/ssh.log"; exit 255')
        result, directory = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        self.assertEqual(report['selected']['mode'], 'local')
        self.assertFalse(report['probe']['machines'][1]['reachable'])
        self.assertNotIn('mktemp', (self.home / 'ssh.log').read_text())
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')

    def test_upload_timeout_replans_only_work_that_has_not_started(self):
        self.profile['hosts'][0]['operation_timeout'] = 2
        self.simulate_ssh('case "$command" in *"tar -xf -"*) exec sleep 5;; esac')
        result, directory = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        self.assertEqual(report['selected']['mode'], 'remote')
        self.assertEqual(report['jobs'][0]['host'], 'local')
        failure = report['replans'][0]['failures'][0]
        self.assertEqual((failure['stage'], failure['failure_kind']), ('upload', 'timeout'))
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')

    def test_disconnect_after_launch_does_not_retry_and_keeps_prior_output(self):
        self.profile['hosts'][0]['slots'] = 1
        self.job['jobs'].append(self.shard('b', 90))
        self.job['jobs'].append(self.shard('c', 80))
        self.simulate_ssh('case "$command" in *"/jobs/b"*"PYTHONUNBUFFERED=1"*) exit 255;; esac')
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        jobs = {item['id']: item for item in report['jobs']}
        self.assertEqual(jobs['a']['exit_code'], 0)
        self.assertEqual(jobs['b']['state'], 'unknown')
        self.assertEqual(jobs['c']['host'], 'local')
        self.assertTrue((Path(report['directory']) / 'a/result.txt').is_file())

    def test_ssh_connection_timeout_is_reported_in_probe(self):
        self.simulate_ssh('echo "ssh: connect to host demo port 22: Connection timed out" >&2; exit 255')
        report = self.plan('--allow-cloud')
        self.assertEqual(report['probe']['machines'][1]['failure_kind'], 'timeout')
        self.assertEqual(report['selected']['mode'], 'local')

    def test_unresponsive_command_connection_has_a_deadline(self):
        self.profile['hosts'][0]['operation_timeout'] = 2
        self.job['jobs'][0].update(outputs=[], timeout_seconds=1, local_seconds=5)
        self.simulate_ssh('case "$command" in *"PYTHONUNBUFFERED=1"*) exec sleep 25;; esac')
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 1, result.stderr)
        status = json.loads(result.stdout)['jobs'][0]
        self.assertEqual((status['state'], status['stage'], status['failure_kind']),
                         ('unknown', 'command', 'timeout'))

    def test_failed_download_reports_known_exit_without_rerunning(self):
        self.simulate_ssh('case "$command" in *"Missing or unsafe output"*) exit 255;; esac')
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        status = report['jobs'][0]
        self.assertEqual((status['state'], status['exit_code'], status['stage']),
                         ('result_unavailable', 0, 'download'))
        self.assertTrue((Path(status['remote_workspace']) / 'result.txt').is_file())
        self.assertFalse((Path(report['directory']) / 'a').exists())
        self.assertEqual(report['replans'], [])

    def test_script_exit_255_is_not_reported_as_an_ssh_disconnect(self):
        self.job['jobs'][0].update(argv=['python3', '-c', 'raise SystemExit(255)'], outputs=[])
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 1, result.stderr)
        status = json.loads(result.stdout)['jobs'][0]
        self.assertEqual((status['state'], status['exit_code'], status['failure_kind']),
                         ('failed', 255, 'script_exit'))

    def test_cloud_required_work_reports_offline_host_without_running_locally(self):
        self.job['requires'] = ['cuda']
        self.profile['hosts'][0]['tags'] = ['cuda']
        self.simulate_ssh('exit 255')
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn('demo (ssh_unavailable)', result.stderr)
        self.assertFalse((self.root / '.cloud-compute-results').exists())

    def test_forty_minute_job_uses_end_to_end_estimate_and_saving_target(self):
        shard = self.job['jobs'][0]
        shard.update(local_seconds=2400, output_mb=300)
        self.profile['hosts'][0].update(speedup=10, down_mbps=16, operation_timeout=600)
        self.profile['min_saving'] = 0.8
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'remote')
        self.profile['hosts'][0]['down_mbps'] = 6
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.profile['min_saving'] = 0.2
        self.profile['hosts'][0]['operation_timeout'] = 300
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')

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
                                   outputs=[], timeout_seconds=8, local_seconds=60)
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
                                   outputs=[], timeout_seconds=1, local_seconds=5)
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['exit_code'], 124)

    def test_command_deadline_rejects_infeasible_route_and_can_override_saving_threshold(self):
        self.job['jobs'][0]['timeout_seconds'] = 12
        self.assertNotEqual(self.cli('plan').returncode, 0)
        self.profile['min_saving'] = .99
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'remote')

    def test_rolling_route_uses_fixed_assignments_if_a_host_cannot_run_all_shards(self):
        from runtime.cloud_compute import LOCAL, read_job, read_profile, schedule
        self.job['jobs'].append(self.shard('b', seconds=100))
        self.job['jobs'][0]['timeout_seconds'] = 12
        self.profile['hosts'][0].update(slots=1)
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        _, hosts, *_ = read_profile(self.root / 'profile.json', True)
        hosts[0]['setup_seconds'] = 105
        route = schedule(job, [{**LOCAL, 'slots': 1}, *hosts], 'rolling')
        self.assertEqual(route['dispatch'], 'fixed')
        assignments = {lane['host']['ssh']: [shard['id'] for shard in lane['jobs']] for lane in route['lanes']}
        self.assertEqual(assignments, {'local': ['b'], 'demo': ['a']})

    def test_concurrent_run_reserves_slot_before_upload_and_releases_it(self):
        self.profile['hosts'][0]['slots'] = 1
        held, release = self.root / 'held', self.root / 'release'
        self.simulate_ssh(f'''case "$command" in
            *mktemp*) touch '{held}'; while [ ! -f '{release}' ]; do sleep .05; done ;;
        esac''')
        argv, options = self.invocation('run', '--allow-cloud')
        with subprocess.Popen(argv, **options, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as first:
            try:
                for _ in range(100):
                    if held.exists() or first.poll() is not None:
                        break
                    time.sleep(.05)
                self.assertTrue(held.exists())
                second = self.plan('--allow-cloud')
                self.assertEqual(second['selected']['mode'], 'local')
                ran = self.cli('run', '--allow-cloud')
                self.assertEqual(ran.returncode, 0, ran.stderr)
                self.assertEqual(json.loads(ran.stdout)['jobs'][0]['host'], 'local')
            finally:
                release.touch()
                first.communicate(timeout=10)
            self.assertEqual(first.returncode, 0)
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'remote')

    def test_unknown_rate_obeys_configured_budget(self):
        self.profile['hosts'][0]['price_per_hour'] = None
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.profile['budget'] = None
        route = self.plan('--allow-cloud')['selected']
        self.assertEqual(route['mode'], 'remote')
        self.assertIsNone(route['estimated_cost'])

    def test_availability_reports_only_first_check_or_change(self):
        from runtime.cloud_compute import check_availability
        state = self.root / 'state'
        profile = self.root / 'availability-fixture.json'
        profile.write_text('{}')
        def check(**kwargs):
            return check_availability(profile, state_dir=state, **kwargs)
        self.assertTrue(check()['first_check'])
        self.assertIsNone(check()['notice'])
        self.assertTrue(check(first_check=True)['first_check'])
        profile.write_text(json.dumps(self.profile))
        from unittest.mock import patch
        def available(reachable):
            return {'machines': [{'host': 'demo', 'reachable': reachable}]}
        with patch('runtime.cloud_compute.probe_hosts', side_effect=[available(True), available(True), available(False)]):
            added = check()
            self.assertTrue(added['config_changed'])
            self.assertEqual(added['available'], ['demo'])
            self.assertIsNone(check()['notice'])
            offline = check()
            self.assertTrue(offline['status_changed'])
            self.assertEqual(offline['unavailable'], ['demo'])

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

    def test_live_capacity_keeps_busy_workers_out_of_plan(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        fixture = self.profile['hosts'][0]
        self.profile['hosts'] = [{**fixture, 'ssh': name, 'slots': 3, 'tags': ['cuda']}
                                 for name in ('busy', 'partial', 'memory', 'gpu', 'cpu')]
        self.job['requires'] = ['cuda']
        self.invocation('plan')
        idle_gpu = {'vram_mib': 24000, 'vram_used_mib': 10, 'utilization_percent': 0}
        idle = {'reachable': True, 'gpus': [idle_gpu, idle_gpu], 'running_jobs': 0}
        machines = [{'host': name, **idle, **observation} for name, observation in {
            'busy': {'running_jobs': 3},
            'partial': {},
            'memory': {'memory_available_bytes': 64 << 20, 'memory_limit_bytes': 8 << 30},
            'gpu': {'gpus': [{**idle_gpu, 'utilization_percent': 98}]},
            'cpu': {'cpu_utilization_percent': 99},
        }.items()]
        with patch('runtime.cloud_compute.probe_hosts', return_value={'machines': machines}):
            _, _, _, report = build_plan(self.root / 'job.json', self.root / 'profile.json', True)
        capacity = {item['host']: item['available_slots'] for item in report['probe']['machines']}
        self.assertEqual(capacity, {'busy': 0, 'partial': 2, 'memory': 0, 'gpu': 0, 'cpu': 0})
        self.assertEqual({lane['host'] for route in report['candidates'] for lane in route['lanes']}, {'partial'})

    def test_auto_parallelism_accounts_for_current_occupancy_and_job_resources(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        fixture = self.profile['hosts'][0]
        fixture.pop('slots')
        fixture['tags'] = ['cuda']
        self.job['requires'] = ['cuda']
        self.job['jobs'] = [self.shard(name) for name in 'abcd']
        hardware = {'host': 'demo', 'reachable': True, 'running_jobs': 1, 'visible_cpus': 16,
                    'cpu_utilization_percent': 3, 'memory_available_bytes': 48 << 30,
                    'gpus': [{'vram_mib': 24576, 'vram_used_mib': 500, 'utilization_percent': 1}]}

        def capacity():
            self.invocation('plan')
            with patch('runtime.cloud_compute.probe_hosts', return_value={'machines': [dict(hardware)]}):
                return build_plan(self.root / 'job.json', self.root / 'profile.json', True)[3]

        report = capacity()
        self.assertEqual(report['probe']['machines'][0]['available_slots'], 1)
        hardware['running_jobs'] = 0
        self.assertEqual(len(capacity()['selected']['lanes']), 2)
        self.job['resources'] = {'gpu_memory_mib': 14000}
        self.assertEqual(len(capacity()['selected']['lanes']), 1)
        self.job['resources'] = {'cpu_cores': 9}
        self.assertEqual(len(capacity()['selected']['lanes']), 1)
        fixture['slots'] = 1
        hardware['running_jobs'] = 1
        with self.assertRaisesRegex(ValueError, 'Concurrency limit reached: demo'):
            capacity()

    def test_work_stealing_preserves_data_locality_and_only_moves_pending_work(self):
        from unittest.mock import patch
        from runtime.cloud_compute import RollingDispatch, read_job, read_profile

        (self.root / 'input.dat').write_bytes(b'data')
        self.job['jobs'] = [self.shard('first', 100), self.shard('large', 100), self.shard('small', 100)]
        self.job['jobs'][1]['inputs'] = ['input.dat']
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        local, (remote,), *_ = read_profile(self.root / 'profile.json', True)
        remote.update(up_mbps=1, slots=1)
        first, large, small = job['jobs']
        large['input_bytes'] = 64_000_000
        lanes = [{'host': local, 'jobs': [first, large, small]}, {'host': remote, 'jobs': []}]
        with patch('runtime.cloud_compute.time.monotonic', return_value=0):
            dispatch = RollingDispatch(job, lanes, budget=None, estimated_cost=0)
            self.assertEqual(dispatch.claim(0)['id'], 'first')
            self.assertEqual(dispatch.claim(1)['id'], 'small')
            self.assertIsNone(dispatch.claim(1))
            self.assertEqual(dispatch.claim(0)['id'], 'large')
            self.assertIsNone(dispatch.claim(0))

    def test_work_stealing_respects_estimated_cost_headroom(self):
        from unittest.mock import patch
        from runtime.cloud_compute import RollingDispatch, read_job, read_profile

        self.job['jobs'] = [self.shard('first', 100), self.shard('second', 100)]
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        local, (remote,), *_ = read_profile(self.root / 'profile.json', True)
        lanes = [{'host': local, 'jobs': job['jobs']}, {'host': remote, 'jobs': []}]
        with patch('runtime.cloud_compute.time.monotonic', return_value=0):
            no_headroom = RollingDispatch(job, lanes, budget=1, estimated_cost=1)
            self.assertIsNone(no_headroom.claim(1))
            self.assertEqual(no_headroom.claim(0)['id'], 'first')
            self.assertEqual(no_headroom.claim(0)['id'], 'second')
            enough = RollingDispatch(job, lanes, budget=1, estimated_cost=0)
            self.assertEqual(enough.claim(1)['id'], 'second')
            self.assertGreater(enough.additional_cost, 0)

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
