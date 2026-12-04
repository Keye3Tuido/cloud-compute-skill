import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from runtime import host_admin
from runtime.cloud_compute import read_profile


class HostAdminTests(unittest.TestCase):
    def test_add_uses_fixed_profile_and_rejects_override(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            fixed = home / '.config' / 'cloud-compute-skill' / 'profile.json'
            alternate = home / 'alternate.json'
            args = ['add', 'new-box', '--speedup', '2', '--up-mbps', '50', '--down-mbps', '50',
                    '--price-per-hour', '1']
            probe = {'ready': True, 'os': 'Linux', 'arch': 'x86_64'}
            with patch('pathlib.Path.home', return_value=home), \
                    patch('runtime.host_admin.inspect_host', return_value=probe) as inspect, \
                    patch('sys.stdout'), patch('sys.stderr'):
                with self.assertRaises(SystemExit) as result:
                    host_admin.main([*args, '--config', str(alternate)])
                self.assertEqual(result.exception.code, 2)
                inspect.assert_not_called()
                self.assertFalse(alternate.exists())
                self.assertEqual(host_admin.main(args), 0)
            self.assertEqual(json.loads(fixed.read_text())['hosts'][0]['ssh'], 'new-box')

    def test_authorize_copies_selected_key_and_verifies_noninteractive_login(self):
        with tempfile.TemporaryDirectory() as directory:
            identity = Path(directory) / 'id_ed25519'
            identity.touch()
            public_key = identity.with_suffix('.pub')
            public_key.touch()
            failure = subprocess.CompletedProcess([], 255)
            success = subprocess.CompletedProcess([], 0)
            with patch('runtime.host_admin.subprocess.run', side_effect=[failure, success, success]) as run:
                self.assertTrue(host_admin.authorize('new-box', public_key, trust_new_host=True)['ready'])
            first, copy, verify = (call.args[0] for call in run.call_args_list)
            self.assertEqual(copy[0], 'ssh-copy-id')
            self.assertIn(str(public_key), copy)
            self.assertIn('StrictHostKeyChecking=accept-new', copy)
            self.assertIn('StrictHostKeyChecking=yes', verify)
            self.assertIn('BatchMode=yes', verify)
            self.assertIn('PreferredAuthentications=publickey', verify)
            self.assertIn(str(identity), verify)
            self.assertEqual(first, verify)

    def test_authorize_skips_install_when_selected_key_already_works(self):
        with tempfile.TemporaryDirectory() as directory:
            identity = Path(directory) / 'id_ed25519'
            identity.touch()
            public_key = identity.with_suffix('.pub')
            public_key.touch()
            with patch('runtime.host_admin.subprocess.run', return_value=subprocess.CompletedProcess([], 0)) as run:
                self.assertEqual(host_admin.authorize('new-box', public_key),
                                 {'host': 'new-box', 'ready': True, 'installation_attempted': False})
            run.assert_called_once()

    def test_discover_candidates_and_separate_registered_hosts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'config').write_text('Host * alpha !ignore\nInclude conf.d/*.conf\nHost beta # comment\n')
            (root / 'conf.d').mkdir()
            (root / 'conf.d/one.conf').write_text('Host gamma a?\nInclude config\n')
            profile = root / 'profile.json'
            profile.write_text('{"hosts":[{"ssh":"beta"},{"ssh":"other"}]}')
            self.assertEqual(host_admin.discover(profile, root / 'config'),
                             {'configured': ['beta', 'other'], 'candidates': ['alpha', 'gamma']})

    def test_inspect_connected_host_with_no_python(self):
        tools = [name for name in (*host_admin.RUNNER_COMMANDS, 'uv') if name != 'python3']
        report_lines = ['Linux', 'x86_64', 'actual-name', '1', '-', *['0' if x == 'uv' else '1' for x in tools]]
        response = subprocess.CompletedProcess([], 0, '\n'.join(report_lines), '')
        with patch('runtime.host_admin.ssh', return_value=response) as ssh:
            report = host_admin.inspect_host('new-box', ['uv'])
        self.assertTrue(report['reachable'])
        self.assertFalse(report['ready'])
        self.assertEqual(report['missing'], ['python3', 'uv'])
        self.assertEqual(ssh.call_count, 1)

    def test_inspect_checks_tools_with_the_cuda_toolkit_on_path(self):
        response = subprocess.CompletedProcess([], 0, '\n'.join([
            'Linux', 'x86_64', 'actual-name', '1', '-', *['1'] * len(host_admin.RUNNER_COMMANDS)]), '')
        with patch.object(host_admin, 'remote', return_value=response) as remote:
            report = host_admin.inspect_host('new-box', ['nvcc'])
        self.assertTrue(remote.call_args_list[0].args[1].startswith(host_admin.host_probe.CUDA_PATH))
        self.assertNotIn('nvcc', report['missing'])

    def test_cuda_path_adds_an_installed_toolkit_only_when_nvcc_is_missing(self):
        with tempfile.TemporaryDirectory() as directory:
            toolkit = Path(directory) / 'cuda' / 'bin'
            toolkit.mkdir(parents=True)
            (toolkit / 'nvcc').write_text('#!/bin/sh\n')
            (toolkit / 'nvcc').chmod(0o755)
            snippet = host_admin.host_probe.CUDA_PATH.replace('/usr/local/cuda/bin', str(toolkit))
            run = lambda path: subprocess.run(['/bin/sh', '-c', snippet + 'command -v nvcc; echo "$CUDA_HOME"'],
                                              capture_output=True, text=True, env={'PATH': path}).stdout.split()
            self.assertEqual(run('/usr/bin:/bin'), [str(toolkit / 'nvcc'), str(toolkit.parent)])
            self.assertEqual(run(f'{toolkit}:/usr/bin:/bin'), [str(toolkit / 'nvcc')])

    def test_inspect_uses_conda_to_probe_hardware_without_changing_runner_requirements(self):
        python = '/root/miniconda3/bin/python3'
        response = subprocess.CompletedProcess([], 0, '\n'.join([
            'Linux', 'x86_64', 'actual-name', '1', python, *['1'] * (len(host_admin.RUNNER_COMMANDS) - 1),
        ]), '')
        hardware = {'os': 'Linux', 'cpu': 'Xeon', 'gpus': [{'name': 'RTX 4090 D'}], 'cuda_devices': 1}
        with patch.object(host_admin, 'remote', side_effect=[response, subprocess.CompletedProcess(
                [], 0, json.dumps(hardware), '')]) as remote:
            report = host_admin.inspect_host('new-box')
        self.assertIn('miniconda3/bin/python3', remote.call_args_list[0].args[1])
        self.assertTrue(remote.call_args.args[1].startswith(python + ' -c'))
        self.assertEqual(report['hostname'], 'actual-name')
        self.assertEqual(report['hardware'], hardware)
        self.assertEqual(report['missing'], ['python3'])
        self.assertFalse(report['ready'])

    def test_prepare_checks_skips_and_reports_failed_verification(self):
        recipe = {'check': [['uv', '--version']], 'setup': [['sh', '-c', 'install-example']]}
        success = subprocess.CompletedProcess([], 0, '', '')
        failure = subprocess.CompletedProcess([], 127, '', '')
        with patch('runtime.host_admin.ssh', side_effect=[success, success]) as ssh:
            self.assertFalse(host_admin.prepare('new-box', recipe)['setup_attempted'])
            self.assertEqual(ssh.call_count, 2)
        with patch('runtime.host_admin.ssh', side_effect=[success, failure, success, failure]) as ssh:
            result = host_admin.prepare('new-box', recipe)
            self.assertFalse(result['ready'])
            self.assertEqual(result['phase'], 'verify')
            self.assertEqual(ssh.call_count, 4)

    def test_enrollment_requires_readiness_and_preserves_profile(self):
        with tempfile.TemporaryDirectory() as directory:
            profile = Path(directory) / 'profile.json'
            profile.write_text('{"budget":3}')
            estimates = {'speedup': 1.2, 'price_per_hour': 1, 'up_mbps': 50, 'down_mbps': 50}
            with patch('runtime.host_admin.inspect_host', return_value={'ready': False, 'missing': ['python3']}):
                with self.assertRaisesRegex(ValueError, 'python3'):
                    host_admin.enroll(profile, 'new-box', estimates)
            self.assertEqual(json.loads(profile.read_text()), {'budget': 3})
            probe = {'ready': True, 'os': 'Linux', 'arch': 'x86_64'}
            with patch('runtime.host_admin.inspect_host', return_value=probe):
                host_admin.enroll(profile, 'new-box', estimates)
                with self.assertRaisesRegex(ValueError, 'already'):
                    host_admin.enroll(profile, 'new-box', estimates)
            _, hosts, budget, *_ = read_profile(profile, True)
            self.assertEqual(budget, 3)
            self.assertEqual(hosts[0]['tags'], ['linux', 'x86_64'])
