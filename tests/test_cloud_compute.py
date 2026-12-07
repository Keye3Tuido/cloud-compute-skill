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

    def test_dependency_plan_and_execution_transfer_declared_parent_output(self):
        self.job['jobs'] = [
            {**self.shard('merge'), 'depends_on': ['a', 'b'],
             'from_jobs': {'left.txt': ['a', 'result.txt'], 'right.txt': ['b', 'result.txt']},
             'argv': ['python3', '-c', 'from pathlib import Path as P; '
                      'P("result.txt").write_text(P("left.txt").read_text() + P("right.txt").read_text())']},
            self.shard('a'), self.shard('b'),
        ]
        graph = self.plan()['task_structure']
        self.assertEqual(graph['stages'], [['a', 'b'], ['merge']])
        self.assertEqual(graph['local_critical_path_seconds'], 200)
        _, directory = self.run_job()
        self.assertEqual((directory / 'merge/result.txt').read_text(), 'done adone b')

    def test_dependency_cycle_is_rejected_before_running(self):
        self.job['jobs'] = [dict(self.shard('a'), depends_on=['b']), dict(self.shard('b'), depends_on=['a'])]
        result = self.cli('run')
        self.assertEqual(result.returncode, 2)
        self.assertIn('Dependency cycle', result.stderr)

    def test_same_worker_steps_avoid_intermediate_transfers(self):
        calls = self.root / 'pipeline-ssh-calls'
        self.simulate_ssh('case "$command" in\n'
                          f'  *"tar -xf -"*) echo upload >> "{calls}";;\n'
                          f'  *CLOUD_COMPUTE_PACK_OUTPUT*) echo download >> "{calls}";;\n'
                          'esac\nsleep 0.04')
        produce = ['python3', '-c', 'from pathlib import Path as P; '
                   'P("data.bin").write_bytes(P("shared.txt").read_bytes() * 300_000)']
        consume = ['python3', '-c', 'from pathlib import Path as P; import hashlib; '
                   'P("result.txt").write_text(hashlib.sha256(P("data.bin").read_bytes()).hexdigest())']
        self.job['shared'] = ['shared.txt']
        self.job['jobs'] = [
            dict(self.shard('produce'), argv=produce, outputs=['data.bin'], output_bytes=1_500_000),
            dict(self.shard('consume'), argv=consume, from_jobs={'data.bin': ['produce', 'data.bin']}),
        ]
        separate, separate_dir = self.run_job('--allow-cloud')
        self.assertEqual([job['host'] for job in json.loads(separate.stdout)['jobs']], ['demo', 'demo'])
        self.assertEqual(calls.read_text().splitlines(), ['upload', 'download', 'upload', 'download'])
        calls.unlink()

        self.job['jobs'] = [{'id': 'consume', 'steps': [produce, consume], 'outputs': ['result.txt'],
                             'local_seconds': 200}]
        combined, combined_dir = self.run_job('--allow-cloud')
        self.assertEqual(json.loads(combined.stdout)['jobs'][0]['host'], 'demo')
        self.assertEqual(calls.read_text().splitlines(), ['upload', 'download'])
        self.assertEqual((separate_dir / 'consume/result.txt').read_bytes(),
                         (combined_dir / 'consume/result.txt').read_bytes())
        self.assertFalse((combined_dir / 'consume/data.bin').exists())

    def test_same_worker_steps_stop_after_failure_and_validate_commands(self):
        fail = ['python3', '-c', 'import sys; sys.exit(7)']
        later = ['python3', '-c', 'print("unexpected-step")']
        self.job['jobs'] = [{'id': 'chain', 'steps': [fail, later]}]
        result = self.cli('run')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['exit_code'], 7)
        self.assertNotIn('unexpected-step', result.stderr)
        for fields in ({'steps': []}, {'steps': [['']]}, {'steps': ['python3']},
                       {'steps': [later], 'argv': later}):
            with self.subTest(fields=fields):
                self.job['jobs'] = [{'id': 'chain', **fields}]
                result = self.cli('plan')
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn('steps', result.stderr)

    def test_auto_backend_requires_the_script_to_report_runtime_and_gets_cpu_threads(self):
        self.job.update(backend='auto', resources={'cpu_cores': 2})
        (self.root / 'script.py').write_text('import os\nfrom pathlib import Path\n'
            'Path("result.txt").write_text(os.environ["CLOUD_COMPUTE_CPU_THREADS"])\n'
            'Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text(os.environ["CLOUD_COMPUTE_BACKEND"])\n')
        result, directory = self.run_job()
        self.assertEqual((directory / 'a/result.txt').read_text(), '2')
        self.assertIn(json.loads(result.stdout)['jobs'][0]['backend_reported'], ('cpu', 'cuda'))

    def test_example_job_dispatches_and_collects_its_own_results(self):
        example = Path(__file__).resolve().parents[1] / 'examples' / 'job.example.py'
        (self.root / 'job.py').write_text(example.read_text())
        env = {**os.environ, 'HOME': str(self.home)}

        def job(*args, timeout=120):
            return subprocess.run([sys.executable, 'job.py', *args], cwd=self.root, env=env,
                                  capture_output=True, text=True, timeout=timeout)

        manifest = job('manifest', '--cpu-seconds', '0.1')
        self.assertEqual(manifest.returncode, 0, manifest.stderr)
        declared = json.loads((self.root / 'job.json').read_text())
        self.assertEqual(declared['shared'], ['job.py'])
        self.assertEqual(len(declared['jobs']), 4)

        result = subprocess.run([sys.executable, str(CLI), 'run', 'job.json'], cwd=self.root, env=env,
                                capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stderr)
        directory = json.loads(result.stdout)['directory']
        collected = job('collect', directory)
        self.assertEqual(collected.returncode, 0, collected.stderr)
        results = json.loads((self.root / 'results.json').read_text())
        local = job('local')
        self.assertEqual(local.returncode, 0, local.stderr)
        self.assertEqual(results['total'], json.loads(local.stdout)['total'])
        self.assertEqual(results['shards'], 4)
        self.assertEqual(results['workers'], [{'host': 'local', 'backend': 'cpu', 'shards': 4}])

    def test_auto_backend_compares_actual_backend_estimates_even_with_a_cuda_device(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        self.job['backend'] = 'auto'
        self.job['jobs'][0].update(local_seconds=40, cuda_local_seconds=60)
        self.invocation('plan')
        args = (self.root / 'job.json', self.root / 'profile.json')
        device = {'cuda_devices': 1, 'gpus': [{'vram_mib': 16384}]}
        with (patch('runtime.cloud_compute.host_probe.collect', return_value=device),
              patch('runtime.cloud_compute.state_path', return_value=self.root / 'state')):
            _, _, _, report = build_plan(*args)
            self.assertEqual(report['backend'], 'cpu')
            self.assertEqual(report['cuda_hosts'], ['local'])
            self.assertEqual(report['backend_comparison'], {'cpu_seconds': 40, 'cuda_seconds': 60})
            self.job['jobs'][0]['cuda_local_seconds'] = 15
            self.invocation('plan')
            _, _, _, report = build_plan(*args)
            self.assertEqual(report['backend'], 'cuda')
            self.assertEqual(report['backend_comparison']['cuda_seconds'], 15)

    def test_auto_cuda_setup_failure_retries_on_cpu_but_explicit_cuda_does_not(self):
        self.job.update(backend='auto', optimize='fastest')
        self.job['jobs'][0].update(cuda_local_seconds=500, cuda_worker_seconds={'demo': 1}, timeout_seconds=300)
        self.profile['hosts'][0].update(setup_seconds=.01, transfer_seconds=.01)
        self.simulate_ssh('case "$command" in\n'
                          '  *CUDA_PROBE*) echo \'{"os":"Linux","visible_cpus":8,"cuda_devices":1}\'; exit 0;;\n'
                          '  *mktemp*) exit 255;;\n'
                          'esac')
        (self.root / 'script.py').write_text(
            'import os, sys\nfrom pathlib import Path\n'
            'Path("result.txt").write_text(sys.argv[1])\n'
            'Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text(os.environ["CLOUD_COMPUTE_BACKEND"])\n')
        self.job['jobs'].append({**self.shard('b'), 'depends_on': ['a'], 'backend': 'cpu'})
        result, directory = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        first = report['stages'][0]
        self.assertEqual(first['backend'], 'cuda')
        self.assertEqual(first['replans'][0]['failures'][0]['stage'], 'setup')
        self.assertEqual(first['replans'][0]['backend'], 'cpu')
        self.assertEqual(first['jobs'][0]['backend_reported'], 'cpu')
        self.assertEqual((directory / 'b/result.txt').read_text(), 'b')

        self.job['requires'] = ['cuda']
        self.job['jobs'].pop()
        result = self.cli('run', '--allow-cloud')
        self.assertIn(result.returncode, (0, 1), result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report['replans'][0]['failures'][0]['stage'], 'setup')
        status = report['jobs'][0]
        if status['state'] == 'succeeded':  # A local CUDA device is allowed if it exists.
            self.assertEqual(status['backend_reported'], 'cuda')
        else:
            self.assertEqual(status['state'], 'not_started')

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
        self.assertIn('本次未探测', report['notice'])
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
        # The probe budget is a quarter of the local estimate; a loaded machine can take over 1 s
        # to answer, so keep enough work that a slow probe does not turn the route local.
        self.job['jobs'][0]['local_seconds'] = 12
        self.profile['hosts'][0].update(speedup=100, setup_seconds=0, transfer_seconds=.005)
        report = self.plan('--allow-cloud')
        self.assertEqual(report['selected']['mode'], 'remote')
        self.assertGreater(report['remote_probe_seconds'], 0)
        self.assertGreater(report['probe']['machines'][1]['ssh_seconds'], 0)

    def test_fastest_finds_better_schedule_and_reports_model_optimum(self):
        self.profile['local_slots'] = 2
        self.job['jobs'] = [self.shard(str(i), seconds) for i, seconds in enumerate((300, 300, 200, 200, 200))]
        self.assertEqual(self.plan()['selected']['estimated_seconds'], 700)
        self.job['optimize'] = 'fastest'
        selected = self.plan()['selected']
        self.assertEqual(selected['estimated_seconds'], 600)
        self.assertEqual(selected['optimality']['lower_bound_seconds'], 600)
        self.assertEqual(selected['optimality']['gap_seconds'], 0)
        self.assertTrue(selected['optimality']['model_optimal'])

    def test_fastest_reports_gap_when_search_is_limited(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        self.profile['local_slots'] = 2
        self.job.update(optimize='fastest', jobs=[self.shard(str(i), seconds)
                        for i, seconds in enumerate((300, 300, 200, 200, 200))])
        self.invocation('plan')
        with patch('runtime.cloud_compute.FASTEST_MAX_STATES', 0):
            _, _, _, report = build_plan(self.root / 'job.json', self.root / 'profile.json')
        self.assertEqual(report['selected']['optimality'], {
            'lower_bound_seconds': 600, 'gap_seconds': 100, 'model_optimal': False,
        })

    def test_fastest_considers_small_gains_and_keeps_budget(self):
        self.job['optimize'] = 'fastest'
        self.profile['min_saving'] = .8
        self.profile['hosts'][0].update(speedup=1.3, setup_seconds=0, transfer_seconds=.01)
        fastest = self.plan('--allow-cloud')['selected']
        self.assertEqual(fastest['mode'], 'remote')
        self.assertTrue(fastest['optimality']['model_optimal'])
        self.profile['budget'] = 0
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')

    def test_fastest_gives_the_faster_lane_more_work_and_keeps_large_output_local(self):
        from runtime.cloud_compute import plan, read_job, read_profile

        self.job.update(optimize='fastest', jobs=[self.shard(name) for name in 'abcd'])
        for shard in self.job['jobs']:
            shard.update(worker_seconds={'demo': 25}, output_mb=0)
        self.job['jobs'][-1]['output_mb'] = 300
        self.profile['hosts'][0].update(slots=1, speedup=.5, down_mbps=5, setup_seconds=.01,
                                        transfer_seconds=.01, tags=[])
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        local, hosts, budget, saving, dynamic = read_profile(self.root / 'profile.json', True)
        selected, *_ = plan(job, local, hosts, budget, saving, dynamic)
        self.assertEqual(selected['mode'], 'split')
        self.assertEqual(selected['estimated_seconds'], 100)
        self.assertEqual({lane['host']['ssh']: {shard['id'] for shard in lane['jobs']}
                          for lane in selected['lanes']}, {'local': {'d'}, 'demo': {'a', 'b', 'c'}})

    def test_fastest_counts_foreground_connection_time_in_route_comparison(self):
        from runtime.cloud_compute import plan, read_job, read_profile

        self.job.update(optimize='fastest')
        self.job['jobs'][0].update(local_seconds=20, worker_seconds={'demo': 19})
        self.profile['hosts'][0].update(setup_seconds=0, transfer_seconds=0)
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        policy = read_profile(self.root / 'profile.json', True)
        self.assertEqual(plan(job, *policy)[0]['mode'], 'remote')
        self.assertEqual(plan(job, *policy, probe_seconds=2)[0]['mode'], 'local')

    def test_fastest_counts_only_remote_lanes_used_by_the_assignment(self):
        from runtime.cloud_compute import plan, read_job, read_profile

        heavy = dict(self.shard('a', 95), worker_seconds={'demo': 20}, output_mb=60)
        light = dict(self.shard('b', 15), worker_seconds={'demo': 90}, output_mb=0)
        self.job.update(optimize='fastest', jobs=[heavy, light])
        self.profile['hosts'][0].update(down_mbps=8, setup_seconds=0, transfer_seconds=0)
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        local, hosts, budget, saving, dynamic = read_profile(self.root / 'profile.json', True)
        selected, *_ = plan(job, local, hosts, budget, saving, dynamic)
        self.assertAlmostEqual(selected['estimated_seconds'], 80, places=3)
        self.assertTrue(selected['optimality']['model_optimal'])
        self.assertEqual({lane['host']['ssh']: [shard['id'] for shard in lane['jobs']]
                          for lane in selected['lanes']}, {'demo': ['a'], 'local': ['b']})

    def test_fastest_uses_measured_upload_and_download_to_choose_the_worker(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        (self.root / 'large.bin').write_bytes(bytes(300_000))
        self.job.update(optimize='fastest')
        self.job['jobs'][0].update(inputs=['large.bin'], output_mb=300)
        self.profile['hosts'][0].update(speedup=10, up_mbps=.001, down_mbps=1)
        self.profile['hosts'].append({**self.profile['hosts'][0], 'ssh': 'spare', 'down_mbps': 100})
        rates = {'demo': dict(up_mbps=30, down_mbps=120), 'spare': dict(up_mbps=9, down_mbps=1)}
        _, options = self.invocation('plan')
        with (patch.dict(os.environ, options['env']),
              patch('runtime.cloud_compute.measure_network', side_effect=lambda host, *_: rates[host['ssh']]) as probe):
            _, _, _, report = build_plan(self.root / 'job.json', self.root / 'profile.json', True)
        self.assertEqual(probe.call_count, 2)
        self.assertEqual(report['selected']['lanes'], [{'host': 'demo', 'jobs': ['a']}])
        machines = {machine['host']: machine for machine in report['probe']['machines']}
        self.assertEqual(machines['demo']['network']['up_mbps'], 30)
        self.assertEqual(machines['demo']['network']['down_mbps'], 120)
        self.assertEqual(machines['demo']['network']['source'], 'measured')

    def test_network_measurement_uses_ssh_and_returns_both_directions(self):
        self.job.update(optimize='fastest')
        self.job['jobs'][0]['output_mb'] = 1
        machines = self.plan('--allow-cloud')['probe']['machines']
        network = next(machine['network'] for machine in machines if machine['host'] == 'demo')
        self.assertEqual(network['source'], 'measured')
        self.assertGreater(network['up_mbps'], 0)
        self.assertGreater(network['down_mbps'], 0)
        self.assertEqual(network['sample_bytes'], 256 * 1024)

    def test_completed_network_measurement_does_not_signal_exiting_ssh(self):
        from threading import Event
        from unittest.mock import patch
        from runtime.cloud_compute import measure_network

        self.simulate_ssh('sh -c "$command"; sleep .2; exit 0')
        _, options = self.invocation('plan')
        with (patch.dict(os.environ, options['env']),
              patch('runtime.cloud_compute.kill_group', side_effect=PermissionError) as kill):
            rates = measure_network(self.profile['hosts'][0], time.monotonic() + 3, Event())
        kill.assert_not_called()
        self.assertGreater(rates['up_mbps'], 0)
        self.assertGreater(rates['down_mbps'], 0)

    def test_network_measurement_failure_keeps_reachable_worker_and_configured_rates(self):
        self.job.update(optimize='fastest')
        self.job['jobs'][0]['output_mb'] = 1
        self.simulate_ssh('case "$command" in *CLOUD_COMPUTE_NETWORK_SAMPLE*) exit 255;; esac')
        report = self.plan('--allow-cloud')
        worker = report['probe']['machines'][1]
        self.assertTrue(worker['reachable'])
        self.assertEqual(worker['network']['source'], 'configured')
        self.assertEqual((worker['network']['up_mbps'], worker['network']['down_mbps']), (100, 100))
        self.assertEqual(report['selected']['mode'], 'remote')

    def test_successful_payload_transfers_replace_a_new_bandwidth_probe(self):
        payload = self.root / 'payload.bin'
        payload.write_bytes(os.urandom(300_000))
        self.job.update(optimize='fastest')
        self.job['jobs'][0].update(inputs=[payload.name], output_mb=.3, outputs=['result.bin'],
                                   argv=['python3', '-c', 'from pathlib import Path; '
                                         'Path("result.bin").write_bytes(Path("payload.bin").read_bytes())'])
        self.simulate_ssh('case "$command" in *CLOUD_COMPUTE_NETWORK_SAMPLE*) '\
                          'echo sample >> "$HOME/samples";; esac')
        result, directory = self.run_job('--allow-cloud')
        self.assertEqual((directory / 'a/result.bin').read_bytes(), payload.read_bytes())
        self.assertEqual(json.loads(result.stdout)['probe']['machines'][1]['network']['source'], 'measured')
        network = self.plan('--allow-cloud')['probe']['machines'][1]['network']
        self.assertEqual(network['source'], 'transfer')
        self.assertGreater(network['up_mbps'], 0)
        self.assertGreater(network['down_mbps'], 0)
        self.assertEqual((self.home / 'samples').read_text().splitlines(), ['sample'])

    def test_transfer_rates_expire_and_keep_independent_direction_sources(self):
        from unittest.mock import patch
        from runtime.cloud_compute import NETWORK_HISTORY_SECONDS, observe_transfer, worker_network

        host = self.profile['hosts'][0]
        measured = {'up_mbps': 90, 'down_mbps': 80}
        _, options = self.invocation('plan')
        with (patch.dict(os.environ, options['env']),
              patch('runtime.cloud_compute.time.time', return_value=1000) as now,
              patch('runtime.cloud_compute.measure_network', return_value=measured) as probe):
            observe_transfer(host, 'up', 500_000, 2)
            observe_transfer(host, 'down', 20, 2)  # Tiny outputs do not replace a rate.
            result = worker_network(host, float('inf'), None)
            self.assertEqual(result['direction_sources'], {'up': 'transfer', 'down': 'measured'})
            self.assertEqual((result['up_mbps'], result['down_mbps']), (2, 80))
            probe.side_effect = subprocess.TimeoutExpired('ssh', 1)
            result = worker_network(host, float('inf'), None)
            self.assertEqual(result['direction_sources'], {'up': 'transfer', 'down': 'configured'})
            now.return_value += NETWORK_HISTORY_SECONDS + 1
            probe.side_effect = None
            self.assertEqual(worker_network(host, float('inf'), None)['source'], 'measured')

    def test_bulk_model_charges_one_archive_handshake_for_shared_and_shard_inputs(self):
        from runtime.cloud_compute import read_job, read_profile, schedule

        (self.root / 'payload.bin').write_bytes(bytes(300_000))
        self.job['jobs'][0].update(inputs=['payload.bin'], outputs=[])
        self.profile['hosts'][0].update(setup_seconds=1, transfer_seconds=2, slots=1)
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        _, hosts, *_ = read_profile(self.root / 'profile.json', True)
        route = schedule(job, hosts, 'bulk')
        payload_seconds = (job['shared_bytes'] + job['jobs'][0]['input_bytes']) * 8 / 100_000_000
        self.assertAlmostEqual(route['estimated_seconds'], 1 + 2 + payload_seconds + 2 + 10)

    def test_single_shard_probes_only_workers_that_can_meet_the_saving_goal(self):
        self.profile.update(min_saving=.8)
        self.profile['hosts'][0].update(speedup=50, setup_seconds=0, transfer_seconds=.01)
        self.profile['hosts'].append({**self.profile['hosts'][0], 'ssh': 'slow', 'speedup': .5})
        called = self.root / 'slow-was-probed'
        self.simulate_ssh(f'for arg do\n  if [ "$arg" = slow ]; then touch "{called}"; sleep .4; exit 255; fi\ndone')
        data = self.plan('--allow-cloud', '--first-check')
        self.assertEqual(data['selected']['mode'], 'remote')
        self.assertFalse(called.exists())
        self.assertIn('云算力可用：demo', data['notice'])
        self.assertIn('未探测：slow', data['notice'])

    def test_fastest_presetup_forecast_does_not_charge_for_absent_shared_upload(self):
        from runtime.cloud_compute import plan, probe_candidates, read_job, read_profile, schedule

        self.job.update(optimize='fastest', shared=[], jobs=[
            dict(self.shard(name, 5), argv=['true'], outputs=[]) for name in 'ab'])
        self.profile['local_slots'] = 2
        self.profile['hosts'][0].update(setup_seconds=.1, transfer_seconds=3, speedup=20)
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        local, hosts, budget, saving, dynamic = read_profile(self.root / 'profile.json', True)
        local_route = schedule(job, [local], 'rolling')
        self.assertLess(plan(job, local, hosts, budget, saving, dynamic)[0]['estimated_seconds'],
                        local_route['estimated_seconds'])
        eligible, _ = probe_candidates(job, local, hosts, budget, saving, dynamic, None, local_route)
        self.assertEqual(eligible, hosts)

    def test_large_declared_output_can_rule_out_probe_for_long_job(self):
        called = self.root / 'ssh-called'
        self.simulate_ssh(f'touch "{called}"; exit 255')
        self.job['jobs'][0]['output_mb'] = 2000
        self.profile['hosts'][0]['down_mbps'] = 10
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.assertFalse(called.exists())

    def test_workload_calibration_keeps_local_when_disallowed_too_short_or_unprofitable(self):
        self.job.update(optimize='fastest', restart_safe=True,
                        calibration={'argv': ['python3', '-c', 'import time; time.sleep(.1)'],
                                     'local_seconds': .01, 'timeout_seconds': 1})
        self.job['jobs'][0].update(local_seconds=30, output_mb=.01)
        local_command = (
            'from pathlib import Path\nimport sys, time\n'
            'trace, wait_for_sample = Path(sys.argv[1]), sys.argv[2] == "yes"\n'
            'deadline = time.monotonic() + 3\n'
            'while wait_for_sample and time.monotonic() < deadline:\n'
            '    if trace.is_file() and "CLOUD_COMPUTE_CALIBRATION" in trace.read_text(): break\n'
            '    time.sleep(.02)\n'
            'time.sleep(.25)\nPath("result.txt").write_text("local")\n'
        )
        self.profile['hosts'][0].update(speedup=.01, setup_seconds=.2, transfer_seconds=.2)
        trace = self.home / 'trace'
        for mode, args, count in [('local-only', [], 0), ('budget', ['--allow-cloud'], 0),
                                  ('unprofitable', ['--allow-cloud'], 1), ('short', ['--allow-cloud'], 0),
                                  ('failed-sample', ['--allow-cloud'], 1), ('offline', ['--allow-cloud'], 0)]:
            with self.subTest(case=mode):
                self.profile['budget'] = 0 if mode == 'budget' else 1
                behavior = {'offline': 'exit 255', 'failed-sample':
                            'case "$command" in *CLOUD_COMPUTE_CALIBRATION*) exit 1;; esac'}.get(mode, '')
                self.simulate_ssh('printf "%s\\n" "$command" >> "$HOME/trace"\n' + behavior)
                self.job['jobs'][0].update(local_seconds=.01 if mode == 'short' else 30,
                                           argv=['python3', '-c', local_command, str(trace), 'yes' if count else 'no'])
                trace.unlink(missing_ok=True)
                result, directory = self.run_job(*args)
                self.assertEqual((directory / 'a/result.txt').read_text(), 'local')
                self.assertEqual(json.loads(result.stdout)['jobs'][0]['host'], 'local')
                text = trace.read_text() if trace.is_file() else ''
                self.assertEqual(text.count('CLOUD_COMPUTE_CALIBRATION'), count)
                if mode in ('short', 'local-only'):
                    self.assertFalse(trace.exists())

    def test_auto_cpu_starts_locally_and_still_calibrates_cloud(self):
        self.job.update(backend='auto', optimize='fastest', restart_safe=True,
                        calibration={'argv': ['python3', '-c', 'print(123)'],
                                     'local_seconds': .01, 'timeout_seconds': 2})
        self.job['jobs'][0].update(cuda_local_seconds=120, cuda_worker_seconds={'demo': 120})
        self.profile['hosts'][0].update(speedup=.01, setup_seconds=.01, transfer_seconds=.01)
        (self.root / 'script.py').write_text(
            'import os, time\nfrom pathlib import Path\n'
            'Path.home().joinpath("local-started").touch()\n'
            'deadline = time.monotonic() + 2\n'
            'while not Path.home().joinpath("sampled").exists() and time.monotonic() < deadline:\n'
            '    time.sleep(.02)\n'
            'Path("result.txt").write_text("local")\n'
            'Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text("cpu")\n')
        self.simulate_ssh('case "$command" in\n'
                          '  *CUDA_PROBE*) echo \'{"os":"Linux","visible_cpus":8,"cuda_devices":1}\'; exit 0;;\n'
                          '  *CLOUD_COMPUTE_CALIBRATION*) for attempt in 1 2 3 4 5 6 7 8 9 10; do\n'
                          '    test ! -f "$HOME/local-started" || break; sleep .05; done;\n'
                          '    test -f "$HOME/local-started" || exit 1;\n'
                          '    touch "$HOME/sampled"; echo 0.05; exit 0;;\n'
                          'esac')
        result, _ = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        self.assertEqual(report['backend'], 'cpu')
        self.assertIn('backend_comparison', report)
        self.assertTrue(report['background_evaluation'])
        self.assertTrue((self.home / 'sampled').is_file())
        self.assertEqual(report['jobs'][0]['backend_reported'], 'cpu')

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

    def test_local_wins_when_optimistic_remote_is_slow_or_returns_an_incomplete_result(self):
        self.job.update(restart_safe=True, jobs=[self.shard('a', 25)])
        self.profile['hosts'][0].update(speedup=50, setup_seconds=0, transfer_seconds=.01)
        for scenario in ('slow', 'incomplete', 'download', 'cleanup'):
            with self.subTest(scenario=scenario):
                started = self.root / f'{scenario}-started'
                ssh = 'export TEST_CLOUD=1'
                if scenario == 'download':
                    ssh += f'\ncase "$command" in *"tarfile.open"*) touch "{started}"; sleep 5;; esac'
                if scenario == 'cleanup':
                    ssh += '\ncase "$command" in "rm -rf -- "*) sleep 5;; esac'
                self.simulate_ssh(ssh)
                self.job['jobs'][0]['argv'] = self.shard('a', 25)['argv'] + [str(started), scenario]
                (self.root / 'script.py').write_text(
                    'import os, sys, time\n'
                    'from pathlib import Path\n'
                    'started = Path(sys.argv[-2])\n'
                    'if "TEST_CLOUD" in os.environ:\n'
                    '    if sys.argv[-1] != "download":\n'
                    '        started.touch()\n'
                    '    if sys.argv[-1] == "slow":\n'
                    '        time.sleep(5)\n'
                    '    if sys.argv[-1] in {"slow", "download"}:\n'
                    '        Path("result.txt").write_text("late cloud")\n'
                    'else:\n'
                    '    deadline = time.monotonic() + 3\n'
                    '    while not started.exists() and time.monotonic() < deadline:\n'
                    '        time.sleep(.025)\n'
                    '    time.sleep(.2)\n'
                    '    Path("result.txt").write_text("local result")\n')
                result, directory = self.run_job('--allow-cloud')
                summary = json.loads(result.stdout)
                self.assertTrue(started.is_file())
                self.assertEqual(summary['jobs'][0]['host'], 'local')
                self.assertEqual(summary['switch']['winners'], [])
                self.assertEqual((directory / 'a/result.txt').read_text(), 'local result')
                self.assertLess(summary['total_seconds'], 3.5)

    def test_finished_local_run_cancels_background_probe(self):
        self.job['restart_safe'] = True
        self.profile['hosts'][0].update(speedup=50, setup_seconds=0, transfer_seconds=.01)
        self.simulate_ssh('sleep 8')
        result, _ = self.run_job('--allow-cloud', '--first-check')
        summary = json.loads(result.stdout)
        self.assertEqual(summary['jobs'][0]['host'], 'local')
        self.assertIn('本次未探测', summary['notice'])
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

    def test_remote_prepares_directories_in_one_connection(self):
        calls = self.root / 'setup-calls'
        self.simulate_ssh('case "$command" in\n'
                          f'  *mktemp*mkdir*) echo combined >> "{calls}";;\n'
                          f'  *mktemp*|*"mkdir -p"*) echo separate >> "{calls}";;\n'
                          'esac')
        _, directory = self.run_job('--allow-cloud')
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')
        self.assertEqual(calls.read_text().splitlines(), ['combined'])

    def test_remote_directory_setup_failure_cleans_and_falls_back(self):
        mkdir = self.root / 'mkdir'
        mkdir.write_text('#!/bin/sh\nexit 1\n')
        mkdir.chmod(0o700)
        result, directory = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        self.assertEqual(report['replans'][0]['failures'][0]['stage'], 'setup')
        self.assertEqual(report['jobs'][0]['host'], 'local')
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')
        self.assertFalse(list(self.home.glob('.cloud-compute.*')))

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
        self.simulate_ssh('case "$command" in\n'
                          '  *CUDA_PROBE*) echo \'{"os":"Linux","visible_cpus":8,"running_jobs":0}\'; exit 0;;\n'
                          '  *"tar -xf -"*) exec sleep 5;;\n'
                          'esac')
        result, directory = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        self.assertEqual(report['selected']['mode'], 'remote')
        self.assertEqual(report['jobs'][0]['host'], 'local')
        failure = report['replans'][0]['failures'][0]
        self.assertEqual((failure['stage'], failure['failure_kind']), ('upload', 'timeout'))
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')

    def test_interrupted_upload_and_download_resume_at_verified_offsets(self):
        payload = os.urandom(2 * 1024 * 1024)
        (self.root / 'payload.bin').write_bytes(payload)
        self.job['jobs'][0].update(inputs=['payload.bin'], outputs=['result.txt'], output_mb=2)
        (self.root / 'script.py').write_text(
            'from pathlib import Path\nPath("result.txt").write_bytes(Path("payload.bin").read_bytes())\n')
        self.simulate_ssh('case "$command" in\n'
                          '  *CLOUD_COMPUTE_RESUMABLE_UPLOAD*)\n'
                          '    if [ ! -e "$HOME/upload-cut" ]; then touch "$HOME/upload-cut";\n'
                          '      head -c 180000 | /bin/sh -c "$command" >/dev/null 2>&1; exit 255; fi;;\n'
                          '  *"Missing or unsafe output"*)\n'
                          '    if [ ! -e "$HOME/download-cut" ]; then touch "$HOME/download-cut";\n'
                          '      /bin/sh -c "$command" 2>/dev/null | head -c 180000; exit 255; fi;;\n'
                          'esac')
        result, directory = self.run_job('--allow-cloud')
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['host'], 'demo')
        self.assertEqual((directory / 'a/result.txt').read_bytes(), payload)
        self.assertIn('Resuming upload at byte 180000', result.stderr)
        self.assertIn('Resuming download at byte 180000', result.stderr)

    def test_download_restarts_from_zero_when_the_prefix_no_longer_matches(self):
        (self.root / 'script.py').write_text(
            'from pathlib import Path\nPath("result.txt").write_bytes(b"A" * 500_000)\n')
        self.job['jobs'][0]['output_mb'] = .5
        self.simulate_ssh('case "$command" in\n'
                          '  *CLOUD_COMPUTE_PACK_OUTPUT*)\n'
                          '    if [ ! -e "$HOME/download-cut" ]; then touch "$HOME/download-cut";\n'
                          '      printf "corrupted prefix"; exit 255; fi;;\n'
                          'esac')
        result, directory = self.run_job('--allow-cloud')
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['host'], 'demo')
        self.assertIn('Restarting download from byte 0', result.stderr)
        self.assertEqual((directory / 'a/result.txt').read_bytes(), b'A' * 500_000)

    def test_reconnection_starts_cloud_job_if_first_watcher_died_before_launch(self):
        trace = self.home / 'executions'
        (self.root / 'script.py').write_text(
            'from pathlib import Path\n'
            f'with Path({str(trace)!r}).open("a") as trace: trace.write("once\\n")\n'
            'Path("result.txt").write_text("complete")\n')
        failure = self.home / 'stop_before_launch.py'
        failure.write_text(
            'import os, signal, subprocess, sys\n'
            'source = sys.argv[1]\n'
            'subprocess.Popen = lambda *a, **kw: os.kill(os.getpid(), signal.SIGKILL)\n'
            'sys.argv = sys.argv[1:]\n'
            'exec(source)\n')
        self.simulate_ssh('case "$command" in\n'
                          '  *"PYTHONUNBUFFERED=1"*)\n'
                          '    if [ ! -e "$HOME/launch-cut" ]; then touch "$HOME/launch-cut";\n'
                          '      statement=$(printf "%s" "$command" | sed \'1s@python3 -u -c@python3 -u "$HOME/stop_before_launch.py"@\');\n'
                          '      /bin/sh -c "$statement"; exit 255; fi;;\n'
                          'esac')
        self.job['jobs'][0].update(local_seconds=24, timeout_seconds=8)
        self.profile['hosts'][0]['operation_timeout'] = 3
        result, directory = self.run_job('--allow-cloud')
        self.assertIn('Reconnecting to the same remote execution', result.stderr)
        self.assertEqual(trace.read_text(), 'once\n')
        self.assertEqual((directory / 'a/result.txt').read_text(), 'complete')

    def test_connection_loss_during_cloud_execution_reattaches_without_restarting(self):
        trace = self.home / 'executions'
        (self.root / 'script.py').write_text(
            'from pathlib import Path\nimport time\n'
            f'with Path({str(trace)!r}).open("a") as trace: trace.write("once\\n")\n'
            'time.sleep(.65)\nPath("result.txt").write_text("complete")\n')
        self.simulate_ssh('case "$command" in\n'
                          '  *"PYTHONUNBUFFERED=1"*)\n'
                          '    if [ ! -e "$HOME/command-cut" ]; then touch "$HOME/command-cut";\n'
                          '      /bin/sh -c "$command" >/dev/null 2>&1 & watcher=$!;\n'
                          '      for attempt in 1 2 3 4 5 6 7 8 9 10; do\n'
                          '        test ! -s "$HOME/executions" || break; sleep .05; done;\n'
                          '      kill "$watcher" 2>/dev/null; wait "$watcher" 2>/dev/null; exit 255; fi;;\n'
                          'esac')
        result, directory = self.run_job('--allow-cloud')
        self.assertTrue((self.home / 'command-cut').is_file())
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['host'], 'demo')
        self.assertEqual(trace.read_text(), 'once\n')
        self.assertEqual((directory / 'a/result.txt').read_text(), 'complete')

    def test_recovery_can_collect_after_the_local_runner_is_killed(self):
        started, proceed = self.home / 'started', self.home / 'proceed'
        (self.root / 'script.py').write_text(
            'from pathlib import Path\nimport time\n'
            f'with Path({str(started)!r}).open("a") as trace: trace.write("once\\n")\n'
            f'while not Path({str(proceed)!r}).exists(): time.sleep(.02)\n'
            'Path("result.txt").write_text("survived")\n')
        self.job['jobs'][0]['timeout_seconds'] = 12
        argv, options = self.invocation('run', '--allow-cloud')
        with subprocess.Popen(argv, **options, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as runner:
            try:
                deadline = time.monotonic() + 5
                while not started.exists() and time.monotonic() < deadline:
                    time.sleep(.02)
                self.assertTrue(started.exists())
                runner.kill()
                runner.wait(timeout=3)
            finally:
                proceed.touch()
        directory, = (self.root / '.cloud-compute-results').glob('run-*')
        self.assertFalse((directory / 'summary.json').exists())
        command = [sys.executable, str(CLI), 'recover', str(directory), '--config', 'profile.json', '--allow-cloud']
        for _ in range(10):
            recovered = subprocess.run(command, **options, capture_output=True, text=True, timeout=5)
            if recovered.returncode == 0:
                break
            time.sleep(.05)
        self.assertEqual(recovered.returncode, 0, recovered.stderr or recovered.stdout)
        self.assertEqual((directory / 'a/result.txt').read_text(), 'survived')
        self.assertEqual(started.read_text(), 'once\n')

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

    def test_slow_download_can_use_one_of_two_available_slots(self):
        from runtime.cloud_compute import LOCAL, plan, read_job, read_profile

        self.job['requires'] = ['remote-only']
        self.job['jobs'] = [dict(self.shard(name), output_mb=1) for name in 'ab']
        self.profile['hosts'][0].update(tags=['remote-only'], down_mbps=1, operation_timeout=12)
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        _, hosts, *_ = read_profile(self.root / 'profile.json', True)

        for optimize in ('balanced', 'fastest'):
            with self.subTest(optimize=optimize):
                job['optimize'] = optimize
                route = plan(job, {**LOCAL, 'tags': [], 'slots': 1}, hosts, 1, 0)[0]
                self.assertTrue(route['within_timeouts'])
                self.assertEqual([[shard['id'] for shard in lane['jobs']] for lane in route['lanes']], [['a', 'b']])

        result, directory = self.run_job('--allow-cloud')
        self.assertEqual(len(json.loads(result.stdout)['selected']['lanes']), 1)
        self.assertEqual([(directory / name / 'result.txt').read_text() for name in 'ab'], ['done a', 'done b'])
        self.profile['hosts'][0]['down_mbps'] = 10
        self.assertEqual(len(self.plan('--allow-cloud')['selected']['lanes']), 2)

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
        self.simulate_ssh("echo '{\"os\":\"Linux\",\"cuda_devices\":0}'; exit 0")
        failed = self.cli('plan', '--allow-cloud')
        self.assertEqual(failed.returncode, 2, failed.stderr)
        self.assertIn('CUDA unavailable: demo', failed.stderr)
        self.profile['hosts'][0]['tags'] = ['cuda']
        self.assertEqual(self.cli('plan', '--allow-cloud').returncode, 2)

    def test_sample_override_and_egress_prices(self):
        host = self.profile['hosts'][0]
        host['speedup'] = 0.5
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.assertEqual(self.plan('--allow-cloud', '--sample-worker', 'demo')['selected']['mode'], 'remote')
        host.update(speedup=10, down_price_per_gb=2000)
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.assertEqual(self.cli('plan', '--allow-cloud', '--sample-worker', 'demo').returncode, 2)

    def test_workload_calibration_can_override_generic_worker_speed(self):
        self.profile.update(min_saving=.8)
        self.profile['hosts'][0].update(speedup=.5, setup_seconds=0, transfer_seconds=.01)
        self.job['jobs'][0].update(local_seconds=300, output_mb=.001)
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')
        self.job['jobs'][0]['worker_seconds'] = {'demo': 20}
        calibrated = self.plan('--allow-cloud')
        self.assertEqual(calibrated['selected']['mode'], 'remote')
        self.assertGreater(calibrated['estimated_saving'], .8)
        self.job['jobs'][0]['worker_seconds'] = {'demo': 0}
        self.assertNotEqual(self.cli('plan', '--allow-cloud').returncode, 0)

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

    def test_environment_notice_survives_availability_lock_contention(self):
        import fcntl
        import hashlib
        from unittest.mock import patch
        from runtime.cloud_compute import check_availability

        profile = self.root / 'availability-fixture.json'
        profile.write_text(json.dumps({**self.profile, 'inactive_hosts': [
            {'ssh': 'pending', 'attention': 'environment_needed', 'authorization': 'authorized'},
        ]}))
        state = self.root / 'state'
        state.mkdir()
        identity = hashlib.sha256(str(profile.resolve()).encode()).hexdigest()
        with (state / f'availability-{identity}-remote.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with patch('runtime.cloud_compute.probe_hosts') as probe:
                result = check_availability(profile, state_dir=state, wait=False)
                probe.assert_not_called()
            self.assertEqual(result['environment_issues'], {'pending': []})
            self.assertIn('pending', result['notice'])
            self.assertFalse(list(state.glob('*.json')))

    def test_cuda_availability_is_structured_without_reminders(self):
        from runtime.cloud_compute import check_availability

        profile = self.root / 'profile.json'
        profile.write_text(json.dumps(self.profile))
        state = self.root / 'state'
        worker = {'host': 'demo', 'reachable': True, 'cuda_devices': 0}

        def check(**kwargs):
            return check_availability(profile, state_dir=state, observations=[worker], **kwargs)

        self.assertNotIn('CUDA', check()['notice'])
        worker['cuda_devices'] = 1
        observed = check()
        self.assertEqual(observed['cuda_hosts'], ['demo'])
        self.assertIsNone(observed['notice'])
        self.assertNotIn('CUDA', check(first_check=True)['notice'])
        worker['reachable'] = False
        self.assertEqual('尚无可用云计算服务。', check()['notice'])
        worker['reachable'] = True
        self.assertNotIn('CUDA', check()['notice'])

    def test_local_cuda_dispatch_sets_backend_silently(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan, run_shard

        self.job['requires'] = ['cuda']
        (self.root / 'script.py').write_text(
            'import os\nfrom pathlib import Path\n'
            'Path("result.txt").write_text(os.environ["CLOUD_COMPUTE_BACKEND"] + ":" + '
            'os.environ["CLOUD_COMPUTE_CUDA_DEVICE"])\n')
        self.invocation('plan')
        cuda = {'cuda_devices': 1, 'gpus': [{'vram_mib': 16384}]}
        with (patch('runtime.cloud_compute.host_probe.collect', return_value=cuda),
              patch('runtime.cloud_compute.state_path', return_value=self.root / 'state')):
            root, job, route, report = build_plan(self.root / 'job.json', self.root / 'profile.json')
        self.assertEqual(report['cuda_hosts'], ['local'])
        self.assertNotIn('notice', report)
        work = self.root / 'work'
        work.mkdir()
        status = run_shard(route['lanes'][0]['host'], root, job['shared'], job['jobs'][0], 'rolling',
                           None, work, self.root / 'results', cuda=True)
        self.assertEqual(status['state'], 'succeeded')
        self.assertEqual((Path(status['outputs']) / 'result.txt').read_text(), 'cuda:0')

    def test_remote_cuda_shard_adds_the_cuda_toolkit_to_path(self):
        from unittest.mock import patch
        import threading
        from runtime.cloud_compute import CUDA_PATH, run_shard

        host = {'ssh': 'gpu-box', 'operation_timeout': 5}
        shard = {'id': 'one', 'argv': ['python3', 'script.py'], 'inputs': [], 'outputs': [],
                 'timeout_seconds': 10}
        for cuda in (True, False):
            with (patch('runtime.cloud_compute.upload'),
                  patch('runtime.cloud_compute.stream', return_value=0) as stream):
                status = run_shard(host, self.root, [], shard, 'rolling', '/remote', None,
                                   self.root / f'results-{cuda}', cancel=threading.Event(), cuda=cuda)
            self.assertEqual(status['state'], 'succeeded')
            command = stream.call_args.args[0][-1]
            self.assertEqual(command.startswith(CUDA_PATH), cuda)

    def test_cuda_job_does_not_use_local_when_total_vram_is_insufficient(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        self.job.update(requires=['cuda'], resources={'gpu_memory_mib': 8192})
        self.job['jobs'][0]['local_seconds'] = 2
        self.profile['local_tags'] = ['cuda']
        self.invocation('plan')
        manifest, profile = self.root / 'job.json', self.root / 'profile.json'
        local = {'cuda_devices': 1, 'visible_cpus': 8, 'memory_available_bytes': 16 << 30,
                 'gpus': [{'cuda_device_0': True, 'vram_mib': 4096, 'vram_used_mib': 100}]}
        remote = {**local, 'host': 'demo', 'reachable': True,
                  'gpus': [{'cuda_device_0': True, 'vram_mib': 24576, 'vram_used_mib': 100}]}

        with (patch('runtime.cloud_compute.host_probe.collect', return_value=local),
              patch('runtime.cloud_compute.probe_hosts', return_value={'machines': [remote]}),
              patch('runtime.cloud_compute.state_path', return_value=self.root / 'state')):
            with self.assertRaisesRegex(ValueError, 'Local CUDA device has insufficient total VRAM'):
                build_plan(manifest, profile)
            report = build_plan(manifest, profile, allow_cloud=True)[3]
            self.assertEqual(report['selected']['mode'], 'remote')

            # A temporary drop in free VRAM can keep the existing one-slot local fallback.
            local['gpus'][0].update(vram_mib=9000, vram_used_mib=1000)
            report = build_plan(manifest, profile)[3]
            self.assertEqual(report['selected']['mode'], 'local')

    def test_partial_probe_does_not_report_old_reachability_as_current(self):
        from runtime.cloud_compute import check_availability

        profile = self.root / 'partial-probe-profile.json'
        state = self.root / 'partial-probe-state'
        self.profile['hosts'].append({**self.profile['hosts'][0], 'ssh': 'spare'})
        profile.write_text(json.dumps(self.profile))
        demo = {'host': 'demo', 'reachable': True}
        spare = {'host': 'spare', 'reachable': False}
        check_availability(profile, state_dir=state, observations=[demo, spare])
        scoped = check_availability(profile, state_dir=state, observations=[demo], first_check=True)
        self.assertEqual(scoped['available'], ['demo'])
        self.assertEqual(scoped['unavailable'], [])
        self.assertEqual(scoped['unchecked'], ['spare'])
        self.assertFalse(scoped['status_changed'])
        self.assertIn('未探测：spare', scoped['notice'])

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
        idle_gpu = {'cuda_device_0': True, 'vram_mib': 24000, 'vram_used_mib': 10, 'utilization_percent': 0}
        idle = {'reachable': True, 'cuda_devices': 1, 'gpus': [idle_gpu, idle_gpu], 'running_jobs': 0}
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
        # A busy CPU must not hide an idle GPU from a CUDA job.
        self.assertEqual(capacity, {'busy': 0, 'partial': 2, 'memory': 0, 'gpu': 0, 'cpu': 2})
        self.assertEqual({lane['host'] for route in report['candidates'] for lane in route['lanes']},
                         {'partial', 'cpu'})

    def test_cpu_saturation_blocks_cpu_jobs_but_not_gpu_jobs(self):
        from runtime.cloud_compute import worker_capacity

        machine = {'visible_cpus': 15, 'cpu_utilization_percent': 96.9, 'running_jobs': 0,
                   'memory_available_bytes': 32 << 30, 'cuda_devices': 1,
                   'gpus': [{'cuda_device_0': True, 'vram_mib': 24000, 'vram_used_mib': 0, 'utilization_percent': 0}]}
        resources = {'cpu_cores': 2, 'memory_mib': 1200, 'gpu_memory_mib': 1200, 'gpu_percent': 50}
        self.assertEqual(worker_capacity(machine, None, {'requires': [], 'resources': resources}),
                         (0, 'resource_headroom'))
        # The spare-core estimate still bounds the GPU job's host threads to one.
        self.assertEqual(worker_capacity(machine, None, {'requires': ['cuda'], 'resources': resources}),
                         (1, 'available'))

    def test_local_load_average_limits_local_parallelism(self):
        from runtime.cloud_compute import worker_capacity

        job = {'requires': [], 'resources': {'cpu_cores': 2, 'memory_mib': 1024,
                                             'gpu_memory_mib': 4096, 'gpu_percent': 50}}
        idle = {'visible_cpus': 18, 'load_1m': 0, 'memory_available_bytes': 32 << 30}
        self.assertEqual(worker_capacity(idle, None, job, local=True)[0], 9)
        # Other sessions already keep 12 of 18 cores busy.
        busy = {**idle, 'load_1m': 12}
        self.assertEqual(worker_capacity(busy, None, job, local=True)[0], 3)
        # A configured local_slots value is kept regardless of the load average.
        self.assertEqual(worker_capacity({**idle, 'load_1m': 30}, 4, job, local=True)[0], 4)

    def test_shard_resources_count_toward_capacity(self):
        from runtime.cloud_compute import read_job

        self.job['jobs'][0]['resources'] = {'cpu_cores': 4}
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        self.assertEqual(job['resources']['cpu_cores'], 4)
        self.assertNotIn('resources', job['jobs'][0])

    def test_python_outside_path_is_reported_not_used(self):
        conda = self.root / 'conda'
        self.simulate_ssh('PATH=/usr/bin:/bin; export PATH')
        from unittest.mock import patch
        from runtime.cloud_compute import environment_details, probe_hosts, read_profile

        self.invocation('plan')
        local, hosts, *_ = read_profile(self.root / 'profile.json', True)
        with patch.dict(os.environ, PATH=f'{self.root}:{os.environ["PATH"]}'), \
                patch('runtime.cloud_compute.REQUIRE_PYTHON',
                   f'printf "%s\\n" "{conda}/bin/python3"; exit 127'):
            machine = probe_hosts(local, hosts, include_local=False)['machines'][0]
        self.assertFalse(machine['reachable'])
        self.assertEqual(machine.get('alternate_python'), [f'{conda}/bin/python3'])
        issue, = environment_details({}, [machine])
        self.assertTrue(issue['excluded_from_scheduling'])
        self.assertIn('diagnosis', issue)
        self.assertIn('suggested_action', issue)

    def test_rolling_dispatch_uses_measured_host_speed(self):
        from runtime.cloud_compute import RollingDispatch, read_job, read_profile

        self.job['jobs'] = [self.shard(name, 10) for name in 'abcdef']
        self.profile['hosts'][0].update(speedup=1, setup_seconds=0, transfer_seconds=0)
        self.invocation('plan')
        _, job = read_job(self.root / 'job.json')
        local, (remote,), *_ = read_profile(self.root / 'profile.json', True)
        local = {**local, 'slots': 1}
        lanes = [{'host': local, 'jobs': job['jobs'][:3]}, {'host': remote, 'jobs': job['jobs'][3:]}]
        dispatch = RollingDispatch(job, lanes, budget=None, estimated_cost=0)
        first = dispatch.claim(1)
        # The remote host proves 10x faster than registered; it should then take the local tail.
        dispatch.observe(1, first, {'state': 'succeeded', 'command_seconds': 1})
        self.assertAlmostEqual(dispatch.measured['demo'], .1)
        claimed = [dispatch.claim(1)['id'] for _ in range(3)]
        self.assertIn('c', claimed)

    def test_unmeasured_cuda_starts_local_and_measures_in_parallel(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        self.job.update(backend='auto', optimize='fastest', restart_safe=True,
                        jobs=[self.shard(name, 20) for name in 'abcd'])
        self.profile['hosts'][0].update(speedup=1, setup_seconds=.1, transfer_seconds=.1, tags=['cuda'])
        self.invocation('plan')
        gpu = {'cuda_device_0': True, 'vram_mib': 24000, 'vram_used_mib': 0, 'utilization_percent': 0}
        machine = {'host': 'demo', 'reachable': True, 'os': 'Linux', 'visible_cpus': 16, 'running_jobs': 0,
                   'cpu_utilization_percent': 1, 'memory_available_bytes': 32 << 30, 'cuda_devices': 1, 'gpus': [gpu]}
        planning = {}
        with patch('runtime.cloud_compute.probe_hosts', return_value={'machines': [machine]}):
            _, _, selected, report = build_plan(self.root / 'job.json', self.root / 'profile.json', True,
                                                start_local=True, planning=planning)
        self.assertEqual(selected['mode'], 'local')  # Local starts at once.
        self.assertTrue(report['background_evaluation'])
        self.assertEqual(planning['cuda_measure']['hosts'], ('demo',))
        self.assertIn('demo', planning['trial_aliases'])

    def test_measured_gpu_takes_over_pending_local_work(self):
        # Local shards really take 6 s each; the GPU finishes one in well under a second.
        self.job.update(backend='auto', optimize='fastest', restart_safe=True,
                        jobs=[self.shard(name, 6) for name in 'abcd'])
        self.profile['local_slots'] = 1
        self.profile['hosts'][0].update(speedup=1, setup_seconds=.1, transfer_seconds=.01, tags=['cuda'],
                                        slots=4)
        report = json.dumps({'os': 'Linux', 'arch': 'x86_64', 'visible_cpus': 8, 'running_jobs': 0,
                             'memory_available_bytes': 8 << 30, 'cuda_devices': 1,
                             'gpus': [{'cuda_device_0': True, 'vram_mib': 24000, 'vram_used_mib': 0,
                                       'utilization_percent': 0}]})
        (self.root / 'probe.json').write_text(report)
        # Answer hardware probes with an idle GPU; a capacity recheck answers, then runs its setup part.
        self.simulate_ssh('case "$command" in\n'
                          '  *"capacity-only"*"mktemp"*) cat "%s"; echo; command="workspace=${command##*&& workspace=}";;\n'
                          '  *"def local_capacity"*) cat "%s"; exit 0;;\n'
                          'esac\n'
                          'export TEST_CLOUD=1' % (self.root / 'probe.json', self.root / 'probe.json'))
        with (self.root / 'script.py').open('a') as script:
            script.write('import os, time\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND") == "cuda":\n'
                         '    assert "TEST_CLOUD" in os.environ\n'
                         'else:\n'
                         '    time.sleep(6)\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND_REPORT"):\n'
                         '    Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text(os.environ["CLOUD_COMPUTE_BACKEND"])\n')
        self.profile['budget'] = 0  # Costs are not considered for measured GPUs.
        # Another process keeps taking the admission lock; the assessment must retry, not end.
        import fcntl, threading
        lock_path = self.home / '.local/state/cloud-compute-skill/reservations/admission.lock'
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        done = threading.Event()

        def contend():
            with lock_path.open('ab') as lock:
                while not done.is_set():
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    time.sleep(.3)
                    fcntl.flock(lock, fcntl.LOCK_UN)
                    time.sleep(.05)

        holder = threading.Thread(target=contend, daemon=True)
        holder.start()
        try:
            result, directory = self.run_job('--allow-cloud')
        finally:
            done.set()
            holder.join(2)
        summary = json.loads(result.stdout)
        self.assertNotIn('Background compute assessment ended', result.stderr)
        cuda = [job['id'] for job in summary['jobs'] if job.get('backend_reported') == 'cuda']
        self.assertGreaterEqual(len(cuda), 3, result.stderr[-3000:])
        self.assertEqual(summary['backend'], 'mixed')
        self.assertIn('demo', summary['cuda_measurement']['seconds_per_local_second'])
        self.assertEqual(sorted(job['state'] for job in summary['jobs']), ['succeeded'] * 4)
        self.assertLess(summary['total_seconds'], 14)  # Local alone takes 24 s.

    def test_reservation_survives_a_prune_between_create_and_lock(self):
        import fcntl
        from contextlib import ExitStack
        from unittest.mock import patch
        import runtime.cloud_compute as cc

        with patch.dict(os.environ, HOME=str(self.home)):
            cc.reservation_path().mkdir(parents=True, exist_ok=True)
            real = fcntl.flock

            def flock_after_prune(fd, op):
                if op == fcntl.LOCK_EX:
                    cc.active_reservations('demo', prune=True)  # Another session prunes in the gap.
                return real(fd, op)

            with ExitStack() as scope, patch.object(cc.fcntl, 'flock', flock_after_prune):
                route = {'lanes': [{'host': {'ssh': 'demo'}}]}
                cc.reserve(route, scope)
                self.assertEqual(cc.active_reservations('demo'), {route['lanes'][0]['reservation']})
            self.assertEqual(cc.active_reservations('demo'), set())

    def test_prune_removes_only_stale_unlocked_pending_reservations(self):
        import fcntl
        from unittest.mock import patch
        import runtime.cloud_compute as cc

        with patch.dict(os.environ, HOME=str(self.home)):
            folder = cc.reservation_path() / 'demo'
            folder.mkdir(parents=True, exist_ok=True)
            stale, fresh, held = (folder / f'{name}.pending' for name in ('stale', 'fresh', 'held'))
            for path in (stale, fresh, held):
                path.touch()
            for path in (stale, held):
                os.utime(path, (time.time() - 120,) * 2)
            with held.open('rb') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)  # A live reservation still being published.
                cc.active_reservations('demo', prune=True)
                self.assertFalse(stale.exists())
                self.assertTrue(fresh.exists())
                self.assertTrue(held.exists())
            cc.active_reservations('demo')  # Without prune nothing is removed.
            self.assertTrue(fresh.exists())

    def test_every_measured_gpu_shares_the_run(self):
        # Two GPU workers with different speeds each take shards in the same run: the pool keeps
        # feeding every measured lane instead of handing the whole queue to the first one.
        self.job.update(backend='auto', optimize='fastest', restart_safe=True,
                        jobs=[self.shard(name, 6) for name in 'abcdefgh'])
        self.profile['local_slots'] = 1
        fixture = self.profile['hosts'][0]
        fixture.update(speedup=1, setup_seconds=.1, transfer_seconds=.01, tags=['cuda'], slots=1)
        self.profile['hosts'] = [fixture, {**fixture, 'ssh': 'fast', 'slots': 1}]
        report = json.dumps({'os': 'Linux', 'arch': 'x86_64', 'visible_cpus': 8, 'running_jobs': 0,
                             'memory_available_bytes': 8 << 30, 'cuda_devices': 1,
                             'gpus': [{'cuda_device_0': True, 'vram_mib': 24000, 'vram_used_mib': 0,
                                       'utilization_percent': 0}]})
        (self.root / 'probe.json').write_text(report)
        self.simulate_ssh('case "$command" in\n'
                          '  *"capacity-only"*"mktemp"*) cat "%s"; echo; command="workspace=${command##*&& workspace=}";;\n'
                          '  *"def local_capacity"*) cat "%s"; exit 0;;\n'
                          'esac\n'
                          'export TEST_CLOUD=1' % (self.root / 'probe.json', self.root / 'probe.json'))
        with (self.root / 'script.py').open('a') as script:
            script.write('import os, time\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND") == "cuda":\n'
                         '    time.sleep(1)\n'
                         'else:\n'
                         '    time.sleep(6)\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND_REPORT"):\n'
                         '    Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text(os.environ["CLOUD_COMPUTE_BACKEND"])\n')
        result, directory = self.run_job('--allow-cloud')
        summary = json.loads(result.stdout)
        cuda = [job for job in summary['jobs'] if job.get('backend_reported') == 'cuda']
        self.assertEqual(sorted(job['state'] for job in summary['jobs']), ['succeeded'] * 8)
        self.assertEqual({job['host'] for job in cuda}, {'demo', 'fast'}, result.stderr[-3000:])
        # The local lane keeps the one shard it started; every other shard comes from a measured GPU.
        self.assertGreaterEqual(len(cuda), 6)
        self.assertLessEqual({'demo', 'fast'}, set(summary['switch']['finished']))
        self.assertLess(summary['total_seconds'], 8)  # One GPU alone would need 8 s of shard time.

    def test_profile_without_a_local_slot_count_runs_one_lane(self):
        self.profile.pop('local_slots')
        result, directory = self.run_job()
        summary = json.loads(result.stdout)
        self.assertEqual(summary['jobs'][0]['host'], 'local')
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')

    def cpu_only_job(self, count=1, seconds=60):
        self.job.update(backend='auto')
        self.job['jobs'] = [dict(self.shard(f's{i}', seconds), backend='cpu') for i in range(count)]
        self.profile['hosts'][0].update(speedup=20, setup_seconds=0, transfer_seconds=.01)

    def record_speeds(self, speeds):
        folder = self.home / '.local/state/cloud-compute-skill'
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'speeds.json').write_text(json.dumps(speeds))

    def test_recorded_speeds_are_read_back_into_the_profile(self):
        from unittest.mock import patch
        from runtime.cloud_compute import record_speed, read_profile

        self.invocation('plan')  # Writes this test's profile file.
        state = self.home / 'state'
        with patch('runtime.cloud_compute.state_path', return_value=state):
            record_speed('demo', 'cpu', .25)
            record_speed('demo', 'cpu', .75)          # Moving average of the two measurements.
            local, hosts, *_ = read_profile(self.root / 'profile.json', True)
        self.assertAlmostEqual(hosts[0]['measured']['cpu'], .5, places=3)
        self.assertEqual(hosts[0]['speedup'], self.profile['hosts'][0]['speedup'])  # The declared value is kept.

    def test_cpu_only_shard_keeps_local_when_the_worker_speed_is_a_guess(self):
        # A declared speedup is not a measurement: it must not move CPU-only work off the measured machine.
        self.cpu_only_job()
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')

    def test_cpu_only_shard_moves_to_a_worker_measured_faster(self):
        self.cpu_only_job()
        self.record_speeds({'demo': {'cpu': .1}})
        selected = self.plan('--allow-cloud')['selected']
        self.assertEqual(selected['mode'], 'remote')
        self.assertLess(selected['estimated_seconds'], 10)  # 60 s locally, measured 10x faster, plus overhead.

    def test_cpu_only_shard_keeps_local_when_the_worker_is_measured_slower(self):
        self.cpu_only_job()
        self.record_speeds({'demo': {'cpu': 2}})
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'local')

    def test_cpu_shard_timings_in_the_manifest_count_as_measurements(self):
        self.cpu_only_job()
        self.job['jobs'][0]['worker_seconds'] = {'demo': 5}
        self.assertEqual(self.plan('--allow-cloud')['selected']['mode'], 'remote')

    def test_a_finished_remote_cpu_shard_records_its_measured_speed(self):
        self.cpu_only_job(seconds=6)
        self.job['jobs'][0]['worker_seconds'] = {'demo': .3}  # Lets the first copy go remote.
        report = json.dumps({'os': 'Linux', 'arch': 'x86_64', 'visible_cpus': 8, 'running_jobs': 0,
                             'memory_available_bytes': 8 << 30})
        (self.root / 'probe.json').write_text(report)
        self.simulate_ssh('case "$command" in\n'
                          '  *"capacity-only"*"mktemp"*) cat "%s"; echo; command="workspace=${command##*&& workspace=}";;\n'
                          '  *"def local_capacity"*) cat "%s"; exit 0;;\n'
                          'esac\n'
                          'export TEST_CLOUD=1' % (self.root / 'probe.json', self.root / 'probe.json'))
        with (self.root / 'script.py').open('a') as script:
            script.write('import os, time\n'
                         'time.sleep(.3)\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND_REPORT"):\n'
                         '    Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text(os.environ["CLOUD_COMPUTE_BACKEND"])\n')
        result, _ = self.run_job('--allow-cloud')
        summary = json.loads(result.stdout)
        self.assertEqual(summary['jobs'][0]['host'], 'demo', result.stderr[-2000:])
        speeds = json.loads((self.home / '.local/state/cloud-compute-skill/speeds.json').read_text())
        self.assertIn('cpu', speeds['demo'])
        self.assertLess(speeds['demo']['cpu'], 1)  # About 0.3 s of a 6 s declared shard.
        self.assertGreater(speeds['demo']['cpu'], 0)

    def model_hosts(self, measured, extra=()):
        """Real profile entries, so every field the scheduler reads is present."""
        from runtime.cloud_compute import read_profile

        workers = [{'ssh': name, 'slots': 1, 'speedup': 1, 'up_mbps': 100, 'down_mbps': 100,
                    'setup_seconds': 0, 'transfer_seconds': 0, 'price_per_hour': 0} for name, _ in measured]
        local_profile = self.root / 'model-profile.json'
        local_profile.write_text(json.dumps({'local_slots': 1, 'hosts': [*workers, *extra]}))
        local, hosts, *_ = read_profile(local_profile, True)
        for host in hosts:
            host['measured'] = {kind: ratio for name, ratio in measured
                                for kind in ('cpu',) if name == host['ssh']}
        return local, hosts

    def test_allocation_matches_the_model_for_measured_cpu_speeds(self):
        from runtime.cloud_compute import read_job, schedule

        # Model: three 10 s shards, one lane per machine, the worker measured at 5 s per shard.
        self.cpu_only_job(count=3, seconds=10)
        (self.root / 'job.json').write_text(json.dumps(self.job))
        root, job = read_job(self.root / 'job.json')
        local, hosts = self.model_hosts([('demo', .5)])
        route = schedule(job, [local, *hosts], 'rolling')
        split = {lane['host']['ssh']: len(lane['jobs']) for lane in route['lanes']}
        self.assertEqual(split, {'demo': 2, 'local': 1})   # The optimal split for those times.
        self.assertLessEqual(route['estimated_seconds'], 10.5)  # One 10 s shard plus small transfers.

    def test_unmeasured_worker_is_not_in_the_measured_allocation(self):
        from runtime.cloud_compute import read_job, schedule

        self.cpu_only_job(count=2, seconds=10)
        (self.root / 'job.json').write_text(json.dumps(self.job))
        root, job = read_job(self.root / 'job.json')
        local, hosts = self.model_hosts([('demo', .5)])
        guess = {**hosts[0], 'ssh': 'other', 'speedup': 100, 'measured': {}}
        route = schedule(job, [local, hosts[0], guess], 'rolling')
        used = {lane['host']['ssh'] for lane in route['lanes']}
        self.assertNotIn('other', used)  # A guessed 100x worker never enters a measured allocation.
        self.assertLessEqual(used, {'demo', 'local'})
        self.assertLessEqual(route['estimated_seconds'], 10.5)

    def test_stalled_gpu_measurement_does_not_block_other_gpus(self):
        # Two GPUs: one answers fast, the other's measurement hangs. The fast one must still take over,
        # and the shard stuck on the slow GPU must not be started a second time on the fast one.
        self.job.update(backend='auto', optimize='fastest', restart_safe=True,
                        jobs=[self.shard(name, 6) for name in 'abcd'])
        self.profile['local_slots'] = 1
        fixture = self.profile['hosts'][0]
        fixture.update(speedup=1, setup_seconds=.1, transfer_seconds=.01, tags=['cuda'], slots=4)
        self.profile['hosts'] = [fixture, {**fixture, 'ssh': 'stall'}]
        report = json.dumps({'os': 'Linux', 'arch': 'x86_64', 'visible_cpus': 8, 'running_jobs': 0,
                             'memory_available_bytes': 8 << 30, 'cuda_devices': 1,
                             'gpus': [{'cuda_device_0': True, 'vram_mib': 24000, 'vram_used_mib': 0,
                                       'utilization_percent': 0}]})
        (self.root / 'probe.json').write_text(report)
        self.simulate_ssh('case "$command" in\n'
                          '  *"capacity-only"*"mktemp"*) cat "%s"; echo; command="workspace=${command##*&& workspace=}";;\n'
                          '  *"def local_capacity"*) cat "%s"; exit 0;;\n'
                          'esac\n'
                          'export TEST_CLOUD=1 TEST_HOST="$host"' % (self.root / 'probe.json', self.root / 'probe.json'))
        with (self.root / 'script.py').open('a') as script:
            script.write('import os, time\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND") == "cuda":\n'
                         '    if os.environ.get("TEST_HOST") == "stall":\n'
                         '        time.sleep(30)\n'
                         'else:\n'
                         '    time.sleep(6)\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND_REPORT"):\n'
                         '    Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text(os.environ["CLOUD_COMPUTE_BACKEND"])\n')
        result, _ = self.run_job('--allow-cloud')
        summary = json.loads(result.stdout)
        hosts = {job['id']: (job['host'], job.get('backend_reported')) for job in summary['jobs']}
        self.assertIn('demo', summary['cuda_measurement']['seconds_per_local_second'], result.stderr[-3000:])
        self.assertNotIn('stall', summary['cuda_measurement']['seconds_per_local_second'])
        self.assertGreaterEqual(sum(value == ('demo', 'cuda') for value in hosts.values()), 2, hosts)
        self.assertNotIn('stall', {host for host, _ in hosts.values()})
        self.assertLess(summary['total_seconds'], 12)

    def test_measured_gpu_takes_over_after_it_frees_up(self):
        # Right after measurement another session reserves the GPU's whole capacity for 3 s.
        # The run must keep re-deciding and move pending work once the GPU is free again.
        import fcntl, threading
        self.job.update(backend='auto', optimize='fastest', restart_safe=True,
                        jobs=[self.shard(name, 6) for name in 'abcd'])
        self.profile['local_slots'] = 1
        self.profile['hosts'][0].update(speedup=1, setup_seconds=.1, transfer_seconds=.01, tags=['cuda'], slots=4)
        report = json.dumps({'os': 'Linux', 'arch': 'x86_64', 'visible_cpus': 8, 'running_jobs': 0,
                             'memory_available_bytes': 8 << 30, 'cuda_devices': 1,
                             'gpus': [{'cuda_device_0': True, 'vram_mib': 24000, 'vram_used_mib': 0,
                                       'utilization_percent': 0}]})
        (self.root / 'probe.json').write_text(report)
        self.simulate_ssh('case "$command" in\n'
                          '  *"capacity-only"*"mktemp"*) cat "%s"; echo; command="workspace=${command##*&& workspace=}";;\n'
                          '  *"def local_capacity"*) cat "%s"; exit 0;;\n'
                          'esac\n'
                          'export TEST_CLOUD=1' % (self.root / 'probe.json', self.root / 'probe.json'))
        marker = self.root / 'measured'
        with (self.root / 'script.py').open('a') as script:
            script.write('import os, time\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND") == "cuda":\n'
                         f'    Path({str(marker)!r}).touch()\n'
                         'else:\n'
                         '    time.sleep(6)\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND_REPORT"):\n'
                         '    Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text(os.environ["CLOUD_COMPUTE_BACKEND"])\n')
        folder = self.home / '.local/state/cloud-compute-skill/reservations/demo'
        released = []

        def occupy():
            deadline = time.monotonic() + 15
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(.02)
            folder.mkdir(parents=True, exist_ok=True)
            handles = []
            for index in range(8):
                handle = (folder / f'other{index}.lock').open('wb')
                fcntl.flock(handle, fcntl.LOCK_EX)
                handles.append(handle)
            time.sleep(3)
            released.append(time.monotonic())
            for handle in handles:
                handle.close()
                Path(handle.name).unlink(missing_ok=True)

        holder = threading.Thread(target=occupy, daemon=True)
        holder.start()
        started = time.monotonic()
        result, _ = self.run_job('--allow-cloud')
        holder.join(5)
        summary = json.loads(result.stdout)
        cuda = [job['id'] for job in summary['jobs'] if job.get('backend_reported') == 'cuda']
        self.assertTrue(released, 'The GPU was never occupied')
        self.assertEqual(summary['switch']['backend'], 'cuda', result.stderr[-3000:])
        self.assertGreaterEqual(len(cuda), 2)
        self.assertLess(summary['total_seconds'], 14)

    def test_gpu_backends_must_name_known_backends(self):
        self.job.update(backend='auto', gpu_backends=['opencl'])
        result = self.cli('plan')
        self.assertEqual(result.returncode, 2)
        self.assertIn('gpu_backends', result.stderr)

    def metal_job(self, metal_code, cpu_seconds=6):
        self.job.update(backend='auto', gpu_backends=['metal'], restart_safe=True,
                        jobs=[self.shard(name, 6) for name in 'abcd'])
        self.profile['local_slots'] = 1
        with (self.root / 'script.py').open('a') as script:
            script.write('import os, time\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND") == "metal":\n'
                         f'    {metal_code}\n'
                         'else:\n'
                         f'    time.sleep({cpu_seconds})\n'
                         'if os.environ.get("CLOUD_COMPUTE_BACKEND_REPORT"):\n'
                         '    Path(os.environ["CLOUD_COMPUTE_BACKEND_REPORT"]).write_text(os.environ["CLOUD_COMPUTE_BACKEND"])\n')
        result, _ = self.run_job()
        return result, json.loads(result.stdout)

    @unittest.skipUnless(sys.platform == 'darwin' and os.uname().machine == 'arm64', 'needs Apple silicon')
    def test_local_metal_lane_races_local_cpu(self):
        result, summary = self.metal_job('pass')
        backends = [job.get('backend_reported') for job in summary['jobs']]
        self.assertGreaterEqual(backends.count('metal'), 3, result.stderr[-3000:])
        self.assertEqual(summary['backend'], 'mixed')
        self.assertEqual(sorted(job['state'] for job in summary['jobs']), ['succeeded'] * 4)
        self.assertLess(summary['total_seconds'], 12)  # CPU alone takes 24 s.

    @unittest.skipUnless(sys.platform == 'darwin' and os.uname().machine == 'arm64', 'needs Apple silicon')
    def test_failing_metal_path_leaves_cpu_results(self):
        result, summary = self.metal_job('raise SystemExit(3)', cpu_seconds=1)
        self.assertEqual([job.get('backend_reported') for job in summary['jobs']], ['cpu'] * 4)
        self.assertEqual(summary['local_gpu']['won'], [])
        self.assertEqual(result.stderr.count('metal attempt failed'), 1)

    def test_local_overrun_triggers_switch_to_remote(self):
        # The manifest declares 1 s, but the local shards really take far longer.
        self.job.update(restart_safe=True, jobs=[self.shard('a', 1), self.shard('b', 1)])
        self.profile['local_slots'] = 2
        # At the declared 1 s the 1.5 s setup loses; once the overrun is seen, the 20x worker wins clearly.
        self.profile['hosts'][0].update(speedup=20, setup_seconds=1.5, transfer_seconds=.01)
        # Answer the hardware probe at once, so suite load cannot delay the switch.
        self.simulate_ssh('case "$command" in *"def local_capacity"*) printf \'%s\\n\' '
                          '\'{"os": "Linux", "arch": "x86_64", "visible_cpus": 8, '
                          '"memory_available_bytes": 8589934592}\'; exit 0;; esac\n'
                          'export TEST_CLOUD=1')
        with (self.root / 'script.py').open('a') as script:
            script.write('import os, time\n'
                         'if "TEST_CLOUD" not in os.environ:\n'
                         '    time.sleep(10)\n')
        result, directory = self.run_job('--allow-cloud')
        summary = json.loads(result.stdout)
        self.assertEqual({job['host'] for job in summary['jobs']}, {'demo'}, result.stderr[-3000:])
        self.assertGreater(summary['switch']['local_overrun'], 1)
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')
        self.assertLess(summary['total_seconds'], 9)

    def test_auto_parallelism_accounts_for_current_occupancy_and_job_resources(self):
        from unittest.mock import patch
        from runtime.cloud_compute import build_plan

        fixture = self.profile['hosts'][0]
        fixture.pop('slots')
        fixture['tags'] = ['cuda']
        self.job['requires'] = ['cuda']
        self.job['jobs'] = [self.shard(name) for name in 'abcd']
        hardware = {'host': 'demo', 'reachable': True, 'running_jobs': 1, 'visible_cpus': 16,
                    'cpu_utilization_percent': 3, 'memory_available_bytes': 48 << 30, 'cuda_devices': 1,
                    'gpus': [{'cuda_device_0': True, 'vram_mib': 24576, 'vram_used_mib': 500, 'utilization_percent': 1}]}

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

    def test_a_worker_that_comes_online_mid_run_joins_without_a_new_request(self):
        import shlex
        marker = self.root / 'online'
        self.simulate_ssh(f'test -f {shlex.quote(str(marker))} || exit 255')
        (self.root / 'script.py').write_text('from pathlib import Path\nimport sys, time\n'
                                             'time.sleep(1)\nPath("result.txt").write_text(sys.argv[1])\n')
        self.job = {'shared': ['script.py'], 'restart_safe': True, 'jobs': [
            {'id': f'shard-{index}', 'argv': ['python3', 'script.py', f'shard-{index}'],
             'outputs': ['result.txt'], 'local_seconds': 1, 'timeout_seconds': 60}
            for index in range(10)]}
        online = subprocess.Popen(['/bin/sh', '-c', f'sleep 1; : > {shlex.quote(str(marker))}'])
        self.addCleanup(online.wait)
        result, directory = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        self.assertIn('demo', {job['host'] for job in report['jobs']})
        self.assertIn('demo', (directory / '.notice').read_text())
        for index in range(10):
            self.assertEqual((directory / f'shard-{index}/result.txt').read_text(), f'shard-{index}')

    def test_a_worker_that_drops_before_its_first_shard_reports_and_finishes_elsewhere(self):
        self.simulate_ssh('case "$command" in *mktemp*|*"tar -xf"*|*"mkdir -p"*) exit 255;; esac')
        (self.root / 'script.py').write_text('from pathlib import Path\nimport sys, time\n'
                                             'time.sleep(.5)\nPath("result.txt").write_text("done " + sys.argv[1])\n')
        self.job = {'shared': ['script.py'], 'restart_safe': True, 'jobs': [
            {'id': f'shard-{index}', 'argv': ['python3', 'script.py', f'shard-{index}'],
             'outputs': ['result.txt'], 'local_seconds': 30, 'timeout_seconds': 60}
            for index in range(4)]}
        result, directory = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        self.assertEqual({job['host'] for job in report['jobs']}, {'local'})
        self.assertIn('断开', (directory / '.notice').read_text())
        self.assertIn('demo', report['notice'])
        self.assertEqual(report['switch']['failures'][0]['failure_kind'], 'ssh_unavailable')
        for index in range(4):
            self.assertEqual((directory / f'shard-{index}/result.txt').read_text(), f'done shard-{index}')

    def test_shared_queue_runs_as_many_local_lanes_as_the_plan_reports(self):
        self.simulate_ssh('exit 255')
        del self.profile['local_slots']
        (self.root / 'script.py').write_text('from pathlib import Path\nimport sys, time\n'
                                             'time.sleep(1)\nPath("result.txt").write_text(sys.argv[1])\n')
        self.job = {'shared': ['script.py'], 'restart_safe': True, 'jobs': [
            {'id': f's{index}', 'argv': ['python3', 'script.py', f's{index}'],
             'outputs': ['result.txt'], 'local_seconds': 1, 'timeout_seconds': 60} for index in range(4)]}
        result, _ = self.run_job('--allow-cloud')
        report = json.loads(result.stdout)
        self.assertEqual(report['switch']['reason'], 'shared work queue')
        self.assertEqual(len(report['selected']['lanes']), 4)
        self.assertLess(report['elapsed_seconds'], 3)

    def test_workers_offline_for_the_whole_run_finish_locally_and_report_it(self):
        self.simulate_ssh('exit 255')
        (self.root / 'script.py').write_text('from pathlib import Path\nimport sys, time\n'
                                             'time.sleep(1)\nPath("result.txt").write_text("done " + sys.argv[1])\n')
        self.job.update(restart_safe=True)
        self.job['jobs'][0].update(local_seconds=1)
        result, directory = self.run_job('--allow-cloud', '--first-check')
        report = json.loads(result.stdout)
        self.assertEqual(report['jobs'][0]['host'], 'local')
        self.assertIn('demo', report['notice'])
        self.assertEqual((directory / 'a/result.txt').read_text(), 'done a')

    def test_exit_failure_is_reported(self):
        self.job['jobs'][0].update(argv=['python3', '-c', 'raise SystemExit(9)'], outputs=[])
        result = self.cli('run', '--allow-cloud')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(json.loads(result.stdout)['jobs'][0]['exit_code'], 9)


if __name__ == '__main__':
    unittest.main()
