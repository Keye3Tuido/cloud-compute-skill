"""On-demand loopback web page for managing the local worker profile."""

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
import webbrowser

if __package__:
    from . import host_admin
    from .cloud_compute import read_profile
else:
    import host_admin
    from cloud_compute import read_profile


REQUIRED_METRICS = {'speedup', 'up_mbps', 'down_mbps'}
ASSETS = {'/': ('host_dashboard.html', 'text/html'), '/dashboard.css': ('host_dashboard.css', 'text/css'),
          '/dashboard.js': ('host_dashboard.js', 'text/javascript')}
ATTENTION_AUTH = 'authorization_failed'
KEY_CREATION = Lock()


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


def edit_ssh_alias(path, name, rollback, connection=None):
    """Maintain only the block owned by this dashboard record."""
    start = f'# cloud-compute-skill begin {name}\n'
    end = f'# cloud-compute-skill end {name}\n'
    existed = path.exists()
    original = path.read_bytes().decode() if existed else ''
    clean = re.sub(re.escape(start) + r'.*?' + re.escape(end), '', original, flags=re.DOTALL)
    if connection is not None:
        if original != clean or re.search(rf'^\s*host[\s=]+[^#\n]*\b{re.escape(name)}(?:\s|$)',
                                          clean, flags=re.MULTILINE | re.IGNORECASE):
            raise ValueError('生成的 SSH 别名已存在。')
        directives = [f'Host {name}', f'    HostName {connection["host"]}']
        if connection['user']:
            directives.append(f'    User {connection["user"]}')
        if connection['port'] is not None:
            directives.append(f'    Port {connection["port"]}')
        # Close the new Host section so existing global directives keep their scope.
        clean = start + '\n'.join(directives) + '\nHost *\n' + end + clean
    if clean != original:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        host_admin.atomic_write(path, clean)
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


def authorize_with_password(name, password, trust_new_host):
    identity = Path.home() / '.ssh' / 'id_ed25519'
    public = identity.with_suffix('.pub')
    options = ['ssh', '-T', '-o', 'ConnectTimeout=8', '-o', 'ControlPath=none', '-o', 'ClearAllForwardings=yes',
               '-o', 'ForwardAgent=no']
    strict = 'accept-new' if trust_new_host else 'yes'

    def ready(checking):
        verify = [*options, '-o', 'BatchMode=yes', '-o', 'PreferredAuthentications=publickey',
                  '-o', f'StrictHostKeyChecking={checking}', '--', name, 'true']
        return subprocess.run(verify, stdin=subprocess.DEVNULL, capture_output=True, timeout=12).returncode == 0

    try:
        if ready(strict):
            return {'ready': True}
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
        result = password_ssh([*options, '-o', f'StrictHostKeyChecking={strict}', '-o', 'BatchMode=no',
                               '-o', 'PreferredAuthentications=password', '-o', 'NumberOfPasswordPrompts=1',
                               '--', name, install], password, key + '\n')
        if result.returncode:
            error = result.stderr.lower()
            if 'host key' in error or 'host identification has changed' in error:
                return {'ready': False, 'attention': 'host_key'}
            if 'permission denied' in error:
                return {'ready': False, 'attention': 'password_rejected'}
            return {'ready': False, 'attention': ATTENTION_AUTH}
        return {'ready': ready('yes'), 'attention': 'key_verification'}
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return {'ready': False, 'attention': ATTENTION_AUTH}


class Dashboard:
    def __init__(self, profile, ssh_config=None):
        self.profile = profile
        self.ssh_config = (ssh_config or Path.home() / '.ssh' / 'config').resolve()

    def records(self):
        data = host_admin.load_profile(self.profile)
        return [{**host, 'scheduled': group == 'hosts'} for group in ('hosts', 'inactive_hosts')
                for host in data.get(group, [])]

    def status(self):
        def inspect(record):
            return host_admin.inspect_host(record['ssh'], work_root=record.get('work_root'))

        eligible = [record for record in self.records() if record.get('enabled', True)]
        with ThreadPoolExecutor(max_workers=8) as pool:
            probes = list(pool.map(inspect, eligible))
        for probe in probes:
            # Remote diagnostics are kept out of the browser. Show the connection result and tool checks.
            probe.pop('error', None)
        return {'observed_at': datetime.now(timezone.utc).isoformat(), 'probes': probes}

    def register(self, request):
        target, user, port = parse_ssh(request.get('command'))
        password = request.get('password', '')
        trust = request.get('trust_new_host', False)
        if (not isinstance(password, str) or len(password) > 1024 or any(c in password for c in '\0\r\n')
                or type(trust) is not bool):
            raise ValueError('SSH 密码格式无效。')
        metrics = request.get('metrics', {})
        if not isinstance(metrics, dict) or set(metrics) - host_admin.METRICS:
            raise ValueError('调度参数格式无效。')
        if metrics and not REQUIRED_METRICS <= metrics.keys():
            raise ValueError('请同时填写速度比、上传速率和下载速率。')
        managed = user is not None or port is not None or not host_admin.ID.fullmatch(target) or target == 'local'
        digest = hashlib.sha256(repr((target, user, port)).encode()).hexdigest()[:12]
        name = f'cc-{target.replace(":", "-")[:36]}-{digest}' if managed else target
        connection = {'host': target, 'user': user, 'port': port} if managed else None
        if metrics:
            read_profile(None, True, profile={'hosts': [{'ssh': name, **metrics}]})
        attempt = secrets.token_hex(16)
        record = {'ssh': name, **metrics, 'authorization': 'pending', 'configured': False,
                  'attention': 'verification_needed', 'registration_attempt': attempt}
        if connection:
            record['connection'] = connection
        with host_admin.edit_profile(self.profile) as (data, rollback):
            if any(host['ssh'] == name for group in ('hosts', 'inactive_hosts') for host in data.get(group, [])):
                raise ValueError('该 SSH 服务器已登记。')
            if managed:
                edit_ssh_alias(self.ssh_config, name, rollback, connection)
            data.setdefault('inactive_hosts', []).append(record)
        result = authorize_with_password(name, password, trust)
        probe = host_admin.inspect_host(name, work_root=metrics.get('work_root')) if result['ready'] else {}
        with host_admin.edit_profile(self.profile) as (data, _):
            inactive = data.get('inactive_hosts', [])
            current = next((item for item in inactive if item['ssh'] == name), None)
            if (current is None or current.get('registration_attempt') != attempt
                    or current.get('authorization') != 'pending'):
                return current
            current.pop('registration_attempt')
            if result['ready']:
                current['authorization'] = 'authorized'
                if probe.get('ready') and metrics:
                    current['configured'] = True
                    current['tags'] = list(dict.fromkeys([probe['os'].lower(), probe['arch'], *metrics.get('tags', [])]))
                    current.pop('attention', None)
                    if current.get('enabled', True):
                        inactive.remove(current)
                        data.setdefault('hosts', []).append(current)
                else:
                    current['attention'] = 'metrics_needed' if probe.get('ready') else 'environment_needed'
            else:
                current['attention'] = result.get('attention', ATTENTION_AUTH)
        return current

    def change(self, name, action):
        host_admin.alias(name)
        with host_admin.edit_profile(self.profile) as (data, rollback):
            active = data.setdefault('hosts', [])
            inactive = data.setdefault('inactive_hosts', [])
            for group in (active, inactive):
                record = next((host for host in group if host['ssh'] == name), None)
                if record is not None:
                    break
            else:
                raise ValueError('找不到该服务器。')
            if action == 'delete':
                group.remove(record)
                if record.get('connection'):
                    edit_ssh_alias(self.ssh_config, name, rollback)
            elif action == 'disable':
                record['enabled'] = False
                if group is active:
                    record['configured'] = True
                    active.remove(record)
                    inactive.append(record)
            elif action == 'enable':
                record.pop('enabled', None)
                if group is inactive and record.get('configured'):
                    inactive.remove(record)
                    active.append(record)
            else:
                raise ValueError('未知的服务器操作。')


class DashboardServer(ThreadingHTTPServer):
    def __init__(self, dashboard):
        self.dashboard = dashboard
        self.token = secrets.token_urlsafe(32)
        super().__init__(('127.0.0.1', 0), DashboardHandler)
        self.host_header = f'127.0.0.1:{self.server_port}'
        self.origin = f'http://{self.host_header}'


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

    def permitted(self, *, api=False, write=False):
        if self.headers.get('Host') != self.server.host_header:
            return False
        if write and self.headers.get('Origin') != self.server.origin:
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
            elif self.path == '/api/status':
                self.json_response(200, self.server.dashboard.status())
            else:
                self.json_response(404, {'error': '页面不存在。'})
        except (ValueError, OSError, KeyError, TypeError):
            self.json_response(500, {'error': '无法读取本机服务器记录。请检查配置文件。'})

    def do_POST(self):
        if not self.permitted(api=True, write=True):
            self.json_response(403, {'error': '请使用终端给出的完整面板地址。'})
            return
        try:
            size = int(self.headers.get('Content-Length', 0))
            if not 0 < size <= 16384 or self.headers.get_content_type() != 'application/json':
                raise ValueError('请求格式无效。')
            body = json.loads(self.rfile.read(size))
            if not isinstance(body, dict):
                raise ValueError('请求格式无效。')
            if self.path == '/api/hosts':
                self.server.dashboard.register(body)
            elif self.path == '/api/hosts/change' and isinstance(body.get('ssh'), str):
                self.server.dashboard.change(body['ssh'], body.get('action'))
            else:
                self.json_response(404, {'error': '操作不存在。'})
                return
            self.json_response(200, {'ok': True})
        except json.JSONDecodeError:
            self.json_response(400, {'error': '请求格式无效。'})
        except ValueError as error:
            self.json_response(400, {'error': str(error)})
        except (OSError, KeyError, TypeError):
            self.json_response(500, {'error': '无法更新本机服务器记录。请刷新后核对。'})


def serve(profile, *, open_browser=True, show_registration=False):
    with DashboardServer(Dashboard(profile)) as server:
        destination = '/register' if show_registration else ''
        url = f'{server.origin}/#{server.token}{destination}'
        print(f'服务器管理面板\n{url}\n按 Ctrl+C 关闭。', flush=True)
        if open_browser:
            Thread(target=webbrowser.open, args=(url,), daemon=True).start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0
