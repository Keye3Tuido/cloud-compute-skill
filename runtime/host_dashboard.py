"""On-demand loopback dashboard for SSH worker registration and inspection."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import socket
import subprocess
import sys
import tempfile
from threading import Event, Lock, Thread
import time
from urllib.parse import parse_qs, urlsplit
import webbrowser

if __package__:
    from . import host_admin
    from .cloud_compute import NETWORK_SAMPLE_BYTES, NETWORK_SAMPLE_TIMEOUT_SECONDS, measure_network
else:
    import host_admin
    from cloud_compute import NETWORK_SAMPLE_BYTES, NETWORK_SAMPLE_TIMEOUT_SECONDS, measure_network


ASSETS = {'/': ('host_dashboard.html', 'text/html'), '/dashboard.css': ('host_dashboard.css', 'text/css'),
          '/dashboard.js': ('host_dashboard.js', 'text/javascript')}


ATTENTION_AUTH = 'authorization_failed'
KEY_CREATION = Lock()
REGISTRATION_TIMEOUT = 120


def parse_ssh(command):
    if not isinstance(command, str) or len(command) > 1024:
        raise ValueError('请输入有效的 SSH 命令。')
    try:
        program, *args = shlex.split(command)
    except ValueError:
        raise ValueError('请输入完整的 SSH 命令。') from None
    if program != 'ssh':
        raise ValueError('SSH 命令必须以 ssh 开头。')
    options = {}
    target = None
    while args:
        arg = args.pop(0)
        option = arg[:2]
        if option in ('-p', '-l') and option not in options and (len(arg) > 2 or args):
            options[option] = arg[2:] or args.pop(0)
        elif not arg.startswith('-') and target is None:
            target = arg
        else:
            raise ValueError('支持 SSH 主机名、用户名、-p 端口和 -l 用户名。')
    if target is None:
        raise ValueError('请输入 SSH 主机名。')
    user, at, name = target.rpartition('@')
    if at and ('-l' in options or not user):
        raise ValueError('请指定一个 SSH 用户名。')
    user = user if at else options.get('-l')
    if user is not None and not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}', user):
        raise ValueError('SSH 用户名格式无效。')
    if name.startswith('[') and name.endswith(']'):
        name = name[1:-1]
    if ':' in name:
        try:
            if '%' in name:
                raise ValueError('Scoped IPv6 addresses are not supported')
            name = ipaddress.IPv6Address(name).compressed
        except ValueError:
            raise ValueError('IPv6 地址格式无效。') from None
    elif not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]{0,252}', name):
        raise ValueError('SSH 主机名格式无效。')
    port_text = options.get('-p')
    if port_text is not None and (not re.fullmatch(r'[0-9]{1,5}', port_text) or not 1 <= int(port_text) <= 65535):
        raise ValueError('SSH 端口须为 1–65535。')
    return name, user, int(port_text) if port_text is not None else None


def update_ssh_alias(path, name, rollback, connection=None):
    start = f'# cloud-compute-skill begin {name}\n'
    end = f'# cloud-compute-skill end {name}\n'
    existed = path.exists()
    original = path.read_bytes().decode() if existed else ''
    if connection is None:
        text = re.sub(r'^' + re.escape(start) + r'.*?^' + re.escape(end), '', original,
                      flags=re.MULTILINE | re.DOTALL)
    else:
        if re.search(rf'^\s*host[\s=]+[^#\n]*\b{re.escape(name)}(?:\s|$)',
                     original, flags=re.MULTILINE | re.IGNORECASE):
            raise ValueError('生成的 SSH 别名已存在。')
        directives = [f'Host {name}', f'    HostName {connection["host"]}']
        if connection['user']:
            directives.append(f'    User {connection["user"]}')
        if connection['port'] is not None:
            directives.append(f'    Port {connection["port"]}')
        text = start + '\n'.join(directives) + '\nHost *\n' + end + original
    if text != original:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        host_admin.atomic_write(path, text)
        if existed:
            rollback.callback(host_admin.atomic_write, path, original)
        else:
            rollback.callback(path.unlink, missing_ok=True)


def password_ssh(argv, password, public_key):
    """Provide the password to OpenSSH over a private, one-use askpass socket."""
    with tempfile.TemporaryDirectory(prefix='cc-ask-', dir='/tmp') as directory:
        endpoint = str(Path(directory) / 'ask.sock')
        helper = Path(directory) / 'askpass'
        script = ('import socket, sys\n'
                  'with socket.socket(socket.AF_UNIX) as client:\n'
                  '    client.connect(sys.argv[1])\n'
                  '    sys.stdout.buffer.write(client.makefile("rb").read() + b"\\n")\n')
        helper.write_text('#!/bin/sh\nexec ' + shlex.join([sys.executable, '-c', script, endpoint]) + '\n')
        helper.chmod(0o700)
        with socket.socket(socket.AF_UNIX) as server:
            server.bind(endpoint)
            server.listen(1)
            server.settimeout(0.2)
            finished = Event()

            def answer_prompt():
                while not finished.is_set():
                    try:
                        client, _ = server.accept()
                    except TimeoutError:
                        continue
                    with client:
                        try:
                            client.sendall(password.encode('utf-8'))
                        except OSError:
                            pass
                    return

            worker = Thread(target=answer_prompt, daemon=True)
            worker.start()
            try:
                env = {**os.environ, 'SSH_ASKPASS': str(helper), 'SSH_ASKPASS_REQUIRE': 'force'}
                return subprocess.run(argv, input=public_key, capture_output=True, text=True, errors='replace',
                                      env=env, timeout=25, start_new_session=True)
            finally:
                finished.set()
                worker.join()


def authorize_with_password(name, password):
    identity = Path.home() / '.ssh' / 'id_ed25519'
    public = identity.with_suffix('.pub')
    options = ['ssh', '-T', '-o', 'ConnectTimeout=8', '-o', 'ControlPath=none', '-o', 'ClearAllForwardings=yes',
               '-o', 'ForwardAgent=no']

    def ready(checking):
        verify = [*options, '-o', 'BatchMode=yes', '-o', 'PreferredAuthentications=publickey',
                  '-o', f'StrictHostKeyChecking={checking}', '--', name, 'true']
        return subprocess.run(verify, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                              errors='replace', timeout=12, env={**os.environ, 'LC_ALL': 'C'})

    try:
        initial = ready('accept-new')
        if initial.returncode == 0:
            return {'ready': True}
        error = initial.stderr.lower()
        if 'host identification has changed' in error or 'host key verification failed' in error:
            return {'ready': False, 'attention': 'host_key'}
        if not password:
            return {'ready': False, 'attention': 'key_required'}
        with KEY_CREATION:
            if not public.exists() and not identity.exists():
                identity.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(identity)],
                               stdin=subprocess.DEVNULL, capture_output=True, check=True, timeout=10)
        if not public.is_file() or not identity.is_file():
            return {'ready': False, 'attention': 'local_key_missing'}
        key = public.read_text().strip()
        if not re.fullmatch(r'ssh-ed25519 [A-Za-z0-9+/=]+(?: [^\r\n\x00]*)?', key):
            return {'ready': False, 'attention': 'local_key_missing'}
        install = ('umask 077; IFS= read -r key && mkdir -p "$HOME/.ssh" && '
                   'file="$HOME/.ssh/authorized_keys" && touch "$file" && '
                   '(grep -Fqx -- "$key" "$file" || printf "\\n%s\\n" "$key" >> "$file")')
        result = password_ssh([*options, '-o', 'StrictHostKeyChecking=yes', '-o', 'BatchMode=no',
                               '-o', 'PreferredAuthentications=password', '-o', 'NumberOfPasswordPrompts=1',
                               '--', name, install], password, key + '\n')
        if result.returncode:
            error = result.stderr.lower()
            if 'host key' in error or 'host identification has changed' in error:
                return {'ready': False, 'attention': 'host_key'}
            if 'permission denied' in error:
                return {'ready': False, 'attention': 'password_rejected'}
            return {'ready': False, 'attention': ATTENTION_AUTH}
        return {'ready': ready('yes').returncode == 0, 'attention': 'key_verification'}
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return {'ready': False, 'attention': ATTENTION_AUTH}


def registration_in_progress(record):
    return bool(record.get('registration_attempt') and time.time() < record.get('registration_expires', 0))


class Dashboard:
    def __init__(self, profile, ssh_config=None):
        self.profile = profile
        self.ssh_config = (ssh_config or Path.home() / '.ssh' / 'config').resolve()

    def records(self):
        profile = host_admin.load_profile(self.profile)
        return [{'ssh': host['ssh'], 'enabled': host.get('enabled', True),
                 'connection': host.get('connection'), 'work_root': host.get('work_root'),
                 'authorization': host.get('authorization'),
                 'attention': ('authorization_failed' if host.get('attention') == 'verification_needed'
                               and not registration_in_progress(host) else host.get('attention'))}
                for group in ('hosts', 'inactive_hosts') for host in profile.get(group, [])]

    def status(self, *, measure=None):
        def inspect(record):
            probe = host_admin.inspect_host(record['ssh'], work_root=record['work_root'])
            if record['ssh'] == measure:
                rates = self.sample(record) if probe.get('reachable') else {}
                probe['network'] = {'state': 'measured' if rates else 'unavailable', **rates,
                                    'observed_at': datetime.now(timezone.utc).isoformat()}
            probe.pop('error', None)
            return probe

        with ThreadPoolExecutor(max_workers=8) as pool:
            probes = list(pool.map(inspect, (host for host in self.records()
                                             if host['enabled'] and host['authorization'] != 'pending')))
        return {'observed_at': datetime.now(timezone.utc).isoformat(), 'probes': probes}

    @staticmethod
    def sample(record):
        # The link can be sampled even when the remote runtime lacks Python.
        size = NETWORK_SAMPLE_BYTES
        command = (f'printf R && head -c {size} >/dev/null && printf U '
                   f'&& dd if=/dev/urandom bs={size} count=1 2>/dev/null')
        try:
            return measure_network(record, time.monotonic() + NETWORK_SAMPLE_TIMEOUT_SECONDS,
                                   Event(), command=command)
        except (OSError, ValueError, subprocess.SubprocessError):
            return {}

    def register(self, command, password):
        target, user, port = parse_ssh(command)
        if not isinstance(password, str) or len(password) > 1024 or any(c in password for c in '\0\r\n'):
            raise ValueError('SSH 密码格式无效。')
        managed = user is not None or port is not None or not host_admin.ID.fullmatch(target) or target == 'local'
        if managed:
            digest = hashlib.sha256(repr((target, user, port)).encode()).hexdigest()[:12]
            name = f'cc-{target.replace(":", "-")[:36]}-{digest}'
            connection = {'host': target, 'user': user, 'port': port}
        else:
            name, connection = target, None
        attempt = secrets.token_hex(16)
        with host_admin.edit_profile(self.profile) as (data, rollback):
            inactive = data.setdefault('inactive_hosts', [])
            record = next((host for host in inactive if host['ssh'] == name), None)
            if (any(host['ssh'] == name for host in data.get('hosts', []))
                    or (record and (record.get('configured') or registration_in_progress(record)
                                    or record.get('connection') != connection))):
                raise ValueError('该服务器已登记或正在验证。')
            if record is None:
                record = {'ssh': name}
                if connection:
                    update_ssh_alias(self.ssh_config, name, rollback, connection)
                    record['connection'] = connection
                inactive.append(record)
            record.update(authorization='pending', attention='verification_needed', registration_attempt=attempt,
                          registration_expires=time.time() + REGISTRATION_TIMEOUT)
        result = authorize_with_password(name, password)
        probe = host_admin.inspect_host(name, work_root=record.get('work_root')) if result['ready'] else {}
        rates = self.sample(record) if probe.get('reachable') else {}
        with host_admin.edit_profile(self.profile) as (data, _):
            inactive = data.get('inactive_hosts', [])
            current = next((host for host in inactive if host['ssh'] == name), None)
            if current is None or current.get('registration_attempt') != attempt:
                raise ValueError('登记状态已变化，请刷新后查看。')
            current.pop('registration_attempt')
            current.pop('registration_expires')
            if result['ready']:
                current.update(authorization='authorized', **rates)
                current.pop('environment_missing', None)
                if rates and 'speedup' not in current:
                    current.update(speedup=1, speedup_source='task')
                if probe.get('ready') and all(key in current for key in ('speedup', 'up_mbps', 'down_mbps')):
                    current['configured'] = True
                    current['tags'] = list(dict.fromkeys([probe['os'].lower(), probe['arch'], *current.get('tags', [])]))
                    current.pop('attention', None)
                    if current.get('enabled', True):
                        inactive.remove(current)
                        data.setdefault('hosts', []).append(current)
                else:
                    current['attention'] = 'network_needed' if probe.get('ready') else 'environment_needed'
                    if probe.get('missing'):
                        current['environment_missing'] = probe['missing']
            else:
                current['attention'] = result.get('attention', ATTENTION_AUTH)
        return {'ssh': name, 'authorization': current['authorization'], 'attention': current.get('attention')}


    def change(self, name, action):
        if not isinstance(name, str) or not host_admin.ID.fullmatch(name) or name == 'local':
            raise ValueError('无效的 SSH 别名。')
        if action not in ('disable', 'enable', 'delete'):
            raise ValueError('未知的服务器操作。')
        with host_admin.edit_profile(self.profile) as (data, rollback):
            active = data.setdefault('hosts', [])
            inactive = data.setdefault('inactive_hosts', [])
            for group in (active, inactive):
                record = next((host for host in group if host['ssh'] == name), None)
                if record is not None:
                    break
            else:
                raise ValueError('找不到该服务器，请刷新列表。')
            if action == 'delete':
                if registration_in_progress(record):
                    raise ValueError('正在验证服务器，请等验证结束后再删除。')
                group.remove(record)
                if record.get('connection'):
                    update_ssh_alias(self.ssh_config, name, rollback)
            elif action == 'disable':
                record['enabled'] = False
                if group is active:
                    record['configured'] = True
                    active.remove(record)
                    inactive.append(record)
            else:
                record.pop('enabled', None)
                if group is inactive and record.get('configured'):
                    inactive.remove(record)
                    active.append(record)


class DashboardServer(ThreadingHTTPServer):
    def __init__(self, dashboard):
        self.dashboard = dashboard
        self.token = secrets.token_urlsafe(32)
        super().__init__(('127.0.0.1', 0), DashboardHandler)
        self.host_header = f'127.0.0.1:{self.server_port}'


class DashboardHandler(BaseHTTPRequestHandler):
    timeout = 8

    def log_message(self, *_args):
        pass

    def respond(self, status, body, content_type='application/json'):
        self.send_response(status)
        self.send_header('Content-Type', f'{content_type}; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Referrer-Policy', 'no-referrer')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('Content-Security-Policy',
                         "default-src 'none'; style-src 'self'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)

    def json_response(self, status, value):
        self.respond(status, json.dumps(value, ensure_ascii=False).encode())

    def permitted(self, *, api=False):
        if self.headers.get('Host') != self.server.host_header:
            return False
        return not api or secrets.compare_digest(self.headers.get('X-Dashboard-Token', '').encode(),
                                                 self.server.token.encode())

    def do_GET(self):
        if not self.permitted(api=self.path.startswith('/api/')):
            self.json_response(403, {'error': '请使用终端给出的完整面板地址。'})
            return
        try:
            if self.path in ASSETS:
                file, content_type = ASSETS[self.path]
                self.respond(200, Path(__file__).with_name(file).read_bytes(), content_type)
            elif self.path == '/api/hosts':
                self.json_response(200, {'hosts': self.server.dashboard.records()})
            elif (url := urlsplit(self.path)).path == '/api/status':
                measure = parse_qs(url.query).get('measure', [None])[0]
                self.json_response(200, self.server.dashboard.status(measure=measure))
            else:
                self.json_response(404, {'error': '页面不存在。'})
        except (ValueError, OSError, KeyError, TypeError):
            self.json_response(500, {'error': '无法读取本机算力配置。'})

    def do_POST(self):
        if not self.permitted(api=True) or self.headers.get('Origin') != f'http://{self.server.host_header}':
            self.json_response(403, {'error': '请使用终端给出的完整面板地址。'})
            return
        if self.path not in ('/api/hosts', '/api/hosts/change'):
            self.json_response(404, {'error': '页面不存在。'})
            return
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= 16384 or self.headers.get_content_type() != 'application/json':
                raise ValueError('登记请求格式无效。')
            try:
                request = json.loads(self.rfile.read(size))
            except (ValueError, UnicodeError):
                raise ValueError('登记请求格式无效。') from None
            expected = {'command', 'password'} if self.path == '/api/hosts' else {'ssh', 'action'}
            if not isinstance(request, dict) or request.keys() != expected:
                raise ValueError('请求格式无效。')
            if self.path == '/api/hosts':
                self.json_response(200, self.server.dashboard.register(request['command'], request['password']))
            else:
                self.server.dashboard.change(request['ssh'], request['action'])
                self.json_response(200, {'ok': True})
        except ValueError as error:
            self.json_response(400, {'error': str(error)})
        except (OSError, KeyError, TypeError):
            self.json_response(500, {'error': '无法完成操作。请检查本机算力配置。'})


def serve(profile, *, open_browser=True, show_registration=False):
    with DashboardServer(Dashboard(profile)) as server:
        destination = '/register' if show_registration else ''
        url = f'http://{server.host_header}/#{server.token}{destination}'
        print(f'服务器探测面板\n{url}\n按 Ctrl+C 关闭。', flush=True)
        if open_browser:
            Thread(target=webbrowser.open, args=(url,), daemon=True).start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0
