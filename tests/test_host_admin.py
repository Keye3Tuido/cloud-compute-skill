import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import host_admin
from cloud_compute import read_profile


class HostAdminTests(unittest.TestCase):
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
        tools = [*host_admin.RUNNER_COMMANDS, 'uv']
        report_lines = ['Linux', 'x86_64', '1', *['0' if x in ('python3', 'uv') else '1' for x in tools]]
        response = subprocess.CompletedProcess([], 0, '\n'.join(report_lines), '')
        with patch('host_admin.ssh', return_value=response) as ssh:
            report = host_admin.inspect_host('new-box', ['uv'])
        self.assertTrue(report['reachable'])
        self.assertFalse(report['ready'])
        self.assertEqual(report['missing'], ['python3', 'uv'])
        self.assertEqual(ssh.call_count, 1)

    def test_prepare_checks_skips_and_reports_failed_verification(self):
        recipe = {'check': [['uv', '--version']], 'setup': [['sh', '-c', 'install-example']]}
        success = subprocess.CompletedProcess([], 0, '', '')
        failure = subprocess.CompletedProcess([], 127, '', '')
        with patch('host_admin.ssh', side_effect=[success, success]) as ssh:
            self.assertFalse(host_admin.prepare('new-box', recipe)['setup_attempted'])
            self.assertEqual(ssh.call_count, 2)
        with patch('host_admin.ssh', side_effect=[success, failure, success, failure]) as ssh:
            result = host_admin.prepare('new-box', recipe)
            self.assertFalse(result['ready'])
            self.assertEqual(result['phase'], 'verify')
            self.assertEqual(ssh.call_count, 4)

    def test_enrollment_requires_readiness_and_preserves_profile(self):
        with tempfile.TemporaryDirectory() as directory:
            profile = Path(directory) / 'profile.json'
            profile.write_text('{"budget":3}')
            estimates = {'speedup': 1.2, 'price_per_hour': 1, 'up_mbps': 50, 'down_mbps': 50}
            with patch('host_admin.inspect_host', return_value={'ready': False, 'missing': ['python3']}):
                with self.assertRaisesRegex(ValueError, 'python3'):
                    host_admin.enroll(profile, 'new-box', estimates)
            self.assertEqual(json.loads(profile.read_text()), {'budget': 3})
            probe = {'ready': True, 'os': 'Linux', 'arch': 'x86_64'}
            with patch('host_admin.inspect_host', return_value=probe):
                host_admin.enroll(profile, 'new-box', estimates)
                with self.assertRaisesRegex(ValueError, 'already'):
                    host_admin.enroll(profile, 'new-box', estimates)
            _, hosts, budget, *_ = read_profile(profile, True)
            self.assertEqual(budget, 3)
            self.assertEqual(hosts[0]['tags'], ['linux', 'x86_64'])
