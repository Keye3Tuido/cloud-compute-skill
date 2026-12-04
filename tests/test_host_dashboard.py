from contextlib import closing
import hashlib
from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch

from runtime import host_admin, host_dashboard
from runtime.cloud_compute import read_profile


class DashboardTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        self.profile = self.home / 'profile.json'
        self.dashboard = host_dashboard.Dashboard(self.profile, self.home / '.ssh' / 'config')
        self.metrics = {'speedup': 2, 'up_mbps': 30, 'down_mbps': 80}

    def test_cli_routes_self_service_to_registration(self):
        with patch.object(host_dashboard, 'serve', return_value=0) as serve:
            self.assertEqual(host_admin.main(['dashboard', '--register', '--no-open']), 0)
        serve.assert_called_once_with(host_admin.profile_path(), open_browser=False, show_registration=True)

    def test_ssh_command_is_parsed_never_executed(self):
        self.assertEqual(host_dashboard.parse_ssh('ssh -p 2222 alice@[2001:db8::1]'),
                         ('2001:db8::1', 'alice', 2222))
        self.assertEqual(host_dashboard.parse_ssh('ssh -lann -p2222 test'), ('test', 'ann', 2222))
        for command in ('ssh -o ProxyCommand=x host', 'ssh a@host touch x', 'ssh -p 0 host',
                        'ssh a@host;id', 'ssh -l bob alice@box', 'ssh -F config box',
                        'ssh "alice@[fe80::1%test\nProxyCommand unsupported]"'):
            with self.subTest(command=command), self.assertRaises(ValueError):
                host_dashboard.parse_ssh(command)

    def test_failed_password_persists_pending_and_cli_can_complete(self):
        secret = 'one-time-password'
        with patch.object(host_dashboard, 'authorize_with_password', return_value={'ready': False}):
            record = self.dashboard.register({'command': 'ssh -p 2222 alice@example.test',
                                              'password': secret, 'metrics': self.metrics})
        data = json.loads(self.profile.read_text())
        name = record['ssh']
        self.assertEqual(data['inactive_hosts'][0]['authorization'], 'pending')
        self.assertNotIn(secret, self.profile.read_text())
        self.assertEqual(read_profile(self.profile, True)[1], [])
        self.assertEqual(host_admin.discover(self.profile, self.dashboard.ssh_config)['inactive'][0]['ssh'], name)
        with patch.object(host_admin, 'inspect_host', return_value={'ready': True, 'os': 'Linux', 'arch': 'x86_64'}):
            host_admin.enroll(self.profile, name, self.metrics)
        self.assertEqual(read_profile(self.profile, True)[1][0]['ssh'], name)
        self.assertEqual(self.dashboard.records()[0]['connection']['port'], 2222)

    def test_pause_resume_and_delete_preserve_unrelated_configuration(self):
        self.profile.write_text(json.dumps({'budget': 5, 'hosts': [{'ssh': 'legacy', **self.metrics}]}))
        self.dashboard.ssh_config.parent.mkdir()
        original = 'Host *\n  ServerAliveInterval 7\n'
        self.dashboard.ssh_config.write_text(original)
        with patch.object(host_dashboard, 'authorize_with_password', return_value={'ready': True}), \
                patch.object(host_admin, 'inspect_host', return_value={'ready': True, 'os': 'Linux', 'arch': 'x86_64'}):
            name = self.dashboard.register({'command': 'ssh alice@example.test', 'password': 'secret',
                                            'metrics': self.metrics})['ssh']
        self.dashboard.change(name, 'disable')
        self.assertEqual([host['ssh'] for host in read_profile(self.profile, True)[1]], ['legacy'])
        self.dashboard.change(name, 'enable')
        self.assertEqual({host['ssh'] for host in read_profile(self.profile, True)[1]}, {'legacy', name})
        self.dashboard.change(name, 'delete')
        self.assertEqual(self.dashboard.ssh_config.read_text(), original)
        self.assertEqual(json.loads(self.profile.read_text())['budget'], 5)

    def test_password_only_reaches_askpass_prompt(self):
        password = 'password-with-ü'
        fingerprint = hashlib.sha256((password + '\n').encode()).hexdigest()
        fake_ssh = ('import hashlib, os, subprocess, sys\n'
                    'assert os.environ["SSH_ASKPASS_REQUIRE"] == "force"\n'
                    'assert sys.stdin.read() == "public key\\n"\n'
                    'reply = subprocess.check_output([os.environ["SSH_ASKPASS"], "Password:"])\n'
                    f'assert hashlib.sha256(reply).hexdigest() == {fingerprint!r}\n'
                    'assert reply.strip().decode() not in str(dict(os.environ))\n')
        reply = host_dashboard.password_ssh([sys.executable, '-c', fake_ssh], password, 'public key\n')
        # The helper's stdout is consumed by SSH, never by the HTTP response.
        self.assertEqual(reply.returncode, 0, reply.stderr)
        self.assertEqual(reply.stdout, '')

    def test_alias_edit_is_rolled_back_if_profile_cannot_be_written(self):
        self.dashboard.ssh_config.parent.mkdir()
        self.dashboard.ssh_config.write_text('Host *\n  ServerAliveInterval 7\n')
        original = self.dashboard.ssh_config.read_text()
        atomic_write = host_admin.atomic_write

        def fail_profile(path, *args, **kwargs):
            if path == self.profile:
                raise PermissionError('profile not writable')
            return atomic_write(path, *args, **kwargs)

        with patch.object(host_admin, 'atomic_write', side_effect=fail_profile):
            with self.assertRaises(PermissionError):
                self.dashboard.register({'command': 'ssh alice@example.test', 'password': 'secret'})
        self.assertEqual(self.dashboard.ssh_config.read_text(), original)
        self.assertFalse(self.profile.exists())

    def test_http_rejects_untrusted_host_origin_and_missing_token(self):
        self.profile.write_text(json.dumps({'hosts': [{'ssh': 'active-example', **self.metrics}]}))
        with host_dashboard.DashboardServer(self.dashboard) as server:
            worker = Thread(target=server.serve_forever)
            worker.start()
            try:
                def request(method, path, headers=None, body=None):
                    with closing(HTTPConnection('127.0.0.1', server.server_port)) as conn:
                        conn.request(method, path, headers=headers or {}, body=body)
                        response = conn.getresponse()
                        return response.status, response.read()

                authorization = {'X-Dashboard-Token': server.token}
                self.assertEqual(request('GET', '/api/hosts')[0], 403)
                self.assertEqual(request('GET', '/api/hosts', {**authorization, 'Host': 'foreign.test'})[0], 403)
                self.assertIn(b'active-example', request('GET', '/api/hosts', authorization)[1])
                body = json.dumps({'ssh': 'active-example', 'action': 'disable'})
                headers = {**authorization, 'Content-Type': 'application/json'}
                self.assertEqual(request('POST', '/api/hosts/change', {**headers, 'Origin': 'https://foreign.test'}, body)[0], 403)
                self.assertEqual(request('POST', '/api/hosts/change', {**headers, 'Origin': server.origin}, body)[0], 200)
                self.assertEqual(read_profile(self.profile, True)[1], [])
            finally:
                server.shutdown()
                worker.join()
