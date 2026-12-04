from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch

from runtime import host_admin, host_dashboard


class DashboardTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.profile = Path(directory.name) / 'profile.json'
        self.dashboard = host_dashboard.Dashboard(self.profile, self.profile.parent / 'ssh' / 'config')

    def test_cli_can_open_registration_directly(self):
        with patch.object(host_dashboard, 'serve', return_value=0) as serve:
            self.assertEqual(host_admin.main(['dashboard', '--no-open', '--register']), 0)
        serve.assert_called_once_with(host_admin.profile_path(), open_browser=False, show_registration=True)

    def test_status_probes_hardware_and_samples_only_selected_ssh_link(self):
        profile = json.dumps({'hosts': [{'ssh': 'active', 'price_per_hour': 7}], 'inactive_hosts': [
            {'ssh': 'check-me', 'authorization': 'authorized'}, {'ssh': 'disabled', 'enabled': False},
            {'ssh': 'pending', 'authorization': 'pending'}]})
        self.profile.write_text(profile)
        hardware = {'cpu': 'Xeon', 'gpus': [{'name': 'RTX 4090 D'}], 'cuda_devices': 1}

        def inspect(name, **_):
            return {'host': name, 'reachable': True, 'ready': False, 'hostname': f'{name}-real',
                    'hardware': hardware, 'missing': ['python3'], 'error': 'private detail'}

        with patch.object(host_admin, 'inspect_host', side_effect=inspect), \
                patch.object(host_dashboard, 'measure_network', side_effect=[
                    {'up_mbps': 23, 'down_mbps': 67}, subprocess.TimeoutExpired('ssh', 4)]) as measure:
            probes = self.dashboard.status(measure='check-me')['probes']
            self.assertEqual([probe['host'] for probe in probes], ['active', 'check-me'])
            self.assertNotIn('network', probes[0])
            self.assertNotIn('error', probes[1])
            self.assertEqual(probes[1]['hostname'], 'check-me-real')
            self.assertEqual(probes[1]['hardware'], hardware)
            self.assertEqual(probes[1]['network']['up_mbps'], 23)
            self.assertIn('observed_at', probes[1]['network'])
            self.assertIn('head -c', measure.call_args.kwargs['command'])
            self.assertEqual(self.dashboard.status(measure='check-me')['probes'][1]['network']['state'], 'unavailable')
            self.dashboard.status(measure='disabled')
            self.assertEqual(measure.call_count, 2)
        self.assertNotIn('price_per_hour', self.dashboard.records()[0])
        self.assertEqual(self.profile.read_text(), profile)

    def test_register_only_needs_command_and_password_and_retries_pending_host(self):
        with patch.object(host_dashboard, 'authorize_with_password', side_effect=[
                {'ready': False}, {'ready': True}]) as authorize, \
                patch.object(host_admin, 'inspect_host', return_value={
                    'reachable': True, 'ready': True, 'os': 'Linux', 'arch': 'x86_64'}), \
                patch.object(host_dashboard, 'measure_network', return_value={'up_mbps': 23, 'down_mbps': 67}):
            pending = self.dashboard.register('ssh -p 2222 alice@box.test', 'secret')
            self.assertEqual(self.dashboard.records()[0]['authorization'], 'pending')
            ready = self.dashboard.register('ssh -p 2222 alice@box.test', '')
        self.assertEqual(ready['ssh'], pending['ssh'])
        self.assertEqual(ready['authorization'], 'authorized')
        self.assertEqual(authorize.call_args_list[0].args, (pending['ssh'], 'secret'))
        self.assertIn('Port 2222', self.dashboard.ssh_config.read_text())
        self.assertNotIn('secret', self.profile.read_text())
        self.assertEqual(json.loads(self.profile.read_text())['hosts'][0]['up_mbps'], 23)

    def test_interrupted_registration_is_retryable(self):
        self.profile.write_text(json.dumps({'inactive_hosts': [{
            'ssh': 'box', 'authorization': 'pending', 'attention': 'verification_needed',
            'registration_attempt': 'old', 'registration_expires': 1,
        }]}))
        self.assertEqual(self.dashboard.records()[0]['attention'], 'authorization_failed')
        with patch.object(host_dashboard, 'authorize_with_password', return_value={'ready': False}):
            self.assertEqual(self.dashboard.register('ssh box', '')['authorization'], 'pending')
        self.assertNotIn('registration_attempt', self.profile.read_text())

    def test_manage_managed_host_and_preserve_manual_ssh_configuration(self):
        original = 'Host personal\n    HostName personal.test\n'
        self.dashboard.ssh_config.parent.mkdir()
        self.dashboard.ssh_config.write_text(original)
        with patch.object(host_dashboard, 'authorize_with_password', return_value={'ready': True}), \
                patch.object(host_admin, 'inspect_host', return_value={
                    'reachable': True, 'ready': True, 'os': 'Linux', 'arch': 'x86_64'}), \
                patch.object(host_dashboard, 'measure_network', return_value={'up_mbps': 23, 'down_mbps': 67}):
            name = self.dashboard.register('ssh -p 2222 alice@box.test', '')['ssh']
        self.assertEqual([host['ssh'] for host in host_admin.read_profile(self.profile, True)[1]], [name])
        self.dashboard.change(name, 'disable')
        self.assertEqual(host_admin.read_profile(self.profile, True)[1], [])
        self.assertFalse(self.dashboard.records()[0]['enabled'])
        self.assertIn(f'Host {name}', self.dashboard.ssh_config.read_text())
        self.dashboard.change(name, 'enable')
        self.assertEqual([host['ssh'] for host in host_admin.read_profile(self.profile, True)[1]], [name])
        self.dashboard.change(name, 'delete')
        self.assertEqual(host_admin.read_profile(self.profile, True)[1], [])
        self.assertEqual(self.dashboard.records(), [])
        self.assertEqual(self.dashboard.ssh_config.read_text(), original)

    def test_http_requires_token_and_origin_for_registration(self):
        self.profile.write_text('{"hosts":[{"ssh":"example"}]}')
        with host_dashboard.DashboardServer(self.dashboard) as server:
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                with closing(HTTPConnection('127.0.0.1', server.server_port)) as connection:
                    connection.request('GET', '/api/hosts')
                    result = connection.getresponse()
                    self.assertEqual(result.status, 403)
                    result.read()
                    headers = {'X-Dashboard-Token': server.token}
                    connection.request('GET', '/api/hosts', headers=headers)
                    result = connection.getresponse()
                    self.assertEqual(result.status, 200)
                    self.assertEqual(json.load(result)['hosts'][0]['ssh'], 'example')
                    connection.request('POST', '/api/hosts', '{}', {**headers, 'Origin': 'http://other.test'})
                    result = connection.getresponse()
                    self.assertEqual(result.status, 403)
                    result.read()
                    headers.update(Origin=f'http://{server.host_header}')
                    headers['Content-Type'] = 'application/json'
                    with patch.object(self.dashboard, 'register', return_value={'ssh': 'registered'}) as register:
                        connection.request('POST', '/api/hosts', '{"command":"ssh box","password":"demo"}', headers)
                        result = connection.getresponse()
                        self.assertEqual(result.status, 200)
                        self.assertEqual(json.load(result), {'ssh': 'registered'})
                        register.assert_called_once_with('ssh box', 'demo')
                    connection.request('POST', '/api/hosts/change', '{"ssh":"example","action":"delete"}',
                                       {**headers, 'Origin': 'http://other.test'})
                    result = connection.getresponse()
                    self.assertEqual(result.status, 403)
                    result.read()
                    connection.request('POST', '/api/hosts/change', '{"ssh":"example","action":"delete"}', headers)
                    result = connection.getresponse()
                    self.assertEqual(result.status, 200)
                    result.read()
            finally:
                server.shutdown()
                thread.join()
        self.assertEqual(self.dashboard.records(), [])
