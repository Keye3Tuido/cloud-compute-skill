"""Discover, inspect and enroll authorized SSH workers and prepare their environment."""

import argparse
from contextlib import ExitStack, contextmanager
import fcntl
import glob
import json
from pathlib import Path
import re
import shlex
import subprocess
import tempfile

if __package__:
    from .cloud_compute import ID, read_profile, ssh, strings
    from . import host_probe
else:
    from cloud_compute import ID, read_profile, ssh, strings
    import host_probe


RUNNER_COMMANDS = ('python3', 'tar', 'mktemp', 'mkdir', 'cp', 'env', 'rm', 'sh')
COMMAND = re.compile(r'[a-zA-Z0-9_][a-zA-Z0-9_.+-]*\Z')
METRICS = {'speedup', 'price_per_hour', 'up_mbps', 'down_mbps', 'slots', 'tags',
           'work_root', 'setup_seconds', 'transfer_seconds', 'operation_timeout',
           'up_price_per_gb', 'down_price_per_gb', 'fixed_cost', 'compress'}


def profile_path(config=None):
    return (config or Path.home() / '.config' / 'cloud-compute-skill' / 'profile.json').expanduser().resolve()


def alias(value):
    if not ID.fullmatch(value) or value == 'local':
        raise ValueError('Use a literal SSH alias or hostname. Store usernames and ports in SSH config.')
    return value


def load_profile(path):
    profile = json.loads(path.read_text()) if path.exists() else {}
    if not isinstance(profile, dict) or any(not isinstance(profile.get(key, []), list)
                                            for key in ('hosts', 'inactive_hosts')):
        raise ValueError('Invalid worker profile')
    return profile


@contextmanager
def edit_profile(profile):
    profile.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with profile.with_name(f'.{profile.name}.lock').open('a') as lock, ExitStack() as rollback:
        fcntl.flock(lock, fcntl.LOCK_EX)
        data = load_profile(profile)
        yield data, rollback
        atomic_write(profile, json.dumps(data, ensure_ascii=False, indent=2) + '\n',
                     validate=lambda path: read_profile(path, True))
        rollback.pop_all()


def atomic_write(path, text, validate=None):
    with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            file.write(text)
            file.flush()
            if validate:
                validate(temporary)
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def discover(profile, config=None):
    """Read literal aliases from the user's config and its includes without connecting."""
    config = config or Path.home() / '.ssh' / 'config'
    visited, candidates = set(), set()

    def visit(path):
        path = path.resolve()
        if path in visited or not path.is_file():
            return
        visited.add(path)
        for line in path.read_text().splitlines():
            option, separator, value = line.strip().partition('=')
            if separator and option.strip().lower() in ('host', 'include'):
                line = f'{option.strip()} {value}'
            parts = shlex.split(line, comments=True)
            if not parts:
                continue
            if parts[0].lower() == 'host':
                candidates.update(item for item in parts[1:] if ID.fullmatch(item) and item != 'local')
            elif parts[0].lower() == 'include':
                for pattern in parts[1:]:
                    included = Path(pattern).expanduser()
                    if not included.is_absolute():
                        included = config.parent / included
                    for file in glob.glob(str(included)):
                        visit(Path(file))

    visit(config)
    data = load_profile(profile)
    configured = {host['ssh'] for host in data.get('hosts', [])}
    inactive = data.get('inactive_hosts', [])
    result = {'configured': sorted(configured),
              'candidates': sorted(candidates - configured - {host['ssh'] for host in inactive})}
    if inactive:
        result['inactive'] = inactive
    return result


def remote(name, command, timeout=20):
    return ssh({'ssh': alias(name), 'operation_timeout': timeout}, command,
               capture_output=True, text=True, errors='replace')



def authorize(name, public_key=None, *, trust_new_host=False):
    """Install one public key through OpenSSH and verify it without a password prompt."""
    name = alias(name)
    public_key = (public_key or Path.home() / '.ssh' / 'id_ed25519.pub').expanduser().absolute()
    identity = public_key.with_suffix('')
    if public_key.suffix != '.pub' or not public_key.is_file() or not identity.is_file():
        raise ValueError('Provide a .pub file with its matching private key on this computer')
    options = ['-o', 'ConnectTimeout=8', '-o', 'ControlPath=none']
    verify = ['ssh', '-T', *options, '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
              '-o', 'PreferredAuthentications=publickey', '-o', 'IdentitiesOnly=yes',
              '-i', str(identity), '--', name, 'true']

    def works():
        return subprocess.run(verify, stdin=subprocess.DEVNULL, capture_output=True, timeout=20).returncode == 0

    if works():
        return {'host': name, 'ready': True, 'installation_attempted': False}
    trust = 'accept-new' if trust_new_host else 'ask'
    install = ['ssh-copy-id', '-i', str(public_key), *options, '-o', f'StrictHostKeyChecking={trust}',
               '-o', 'NumberOfPasswordPrompts=1', name]
    if subprocess.run(install, timeout=180).returncode:
        return {'host': name, 'ready': False, 'installation_attempted': True, 'phase': 'install'}
    return {'host': name, 'ready': works(), 'installation_attempted': True, 'phase': 'verify'}

def inspect_host(name, required=(), work_root=None):
    commands = list(dict.fromkeys([*RUNNER_COMMANDS, *required]))
    if any(not COMMAND.fullmatch(command) for command in commands):
        raise ValueError('Required tools must be plain executable names')
    if work_root is not None and (not isinstance(work_root, str) or not work_root.startswith('/')
                                  or any(char in work_root for char in '\0\r\n')):
        raise ValueError('work_root must be an absolute remote directory')
    root = '"$HOME"' if work_root is None else shlex.quote(work_root)
    # Check tools in the same PATH that CUDA jobs get.
    statement = host_probe.CUDA_PATH + f'uname -s; uname -m; uname -n; if [ -d {root} ] && [ -w {root} ]; then echo 1; else echo 0; fi; '
    statement += ('if command -v python3 >/dev/null 2>&1; then echo python3; else '
                  'for python in "$HOME/miniconda3/bin/python3" "$HOME/anaconda3/bin/python3" '
                  '"$HOME/miniforge3/bin/python3" /opt/conda/bin/python3; do '
                  'if [ -x "$python" ]; then printf "%s\\n" "$python"; break; fi; done; '
                  '[ -x "$python" ] || echo -; fi; ')
    tools = [name for name in commands if name != 'python3']
    statement += ('for tool in ' + shlex.join(tools) + '; do '
                  'if command -v "$tool" >/dev/null 2>&1; then echo 1; else echo 0; fi; done')
    try:
        reply = remote(name, statement)
    except (OSError, subprocess.SubprocessError) as error:
        return {'host': name, 'reachable': False, 'ready': False, 'error': type(error).__name__}
    if reply.returncode:
        return {'host': name, 'reachable': False, 'ready': False,
                'error': reply.stderr.strip()[-2000:] or f'SSH exit code {reply.returncode}'}
    lines = reply.stdout.splitlines()
    if len(lines) != 5 + len(tools) or any(value not in ('0', '1') for value in (lines[3], *lines[5:])):
        return {'host': name, 'reachable': True, 'ready': False, 'error': 'Unexpected remote shell output'}
    system, arch, hostname, writable, python, *available = lines
    # An alternate interpreter can inspect hardware, but tasks still require python3 on PATH.
    present = dict(zip(tools, available), python3='1' if python == 'python3' else '0')
    missing = [cmd for cmd in commands if present[cmd] == '0']
    result = {'host': name, 'reachable': True, 'os': system, 'arch': arch, 'hostname': hostname,
              'work_root_writable': writable == '1', 'missing': missing}
    if python != '-':
        source = Path(host_probe.__file__).read_text()
        try:
            hardware = remote(name, shlex.join([python, '-c', source]))
            if hardware.returncode == 0:
                result['hardware'] = json.loads(hardware.stdout)
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
        if not isinstance(result.get('hardware'), dict) or 'os' not in result['hardware']:
            result.pop('hardware', None)
            result['error'] = 'python3 could not complete the hardware probe'
    result['ready'] = writable == '1' and not missing and 'error' not in result
    return result


def prepare(name, recipe):
    """Run an explicit recipe with prechecks, setup and postchecks, even before Python is present."""
    if not isinstance(recipe, dict) or set(recipe) != {'check', 'setup'}:
        raise ValueError('Recipe must contain check and setup command lists')
    for phase, commands in recipe.items():
        if not isinstance(commands, list) or not commands:
            raise ValueError(f'{phase} must contain at least one command')
        for argv in commands:
            if not strings(argv, phase) or not argv[0] or argv[0].startswith('-'):
                raise ValueError(f'Invalid {phase} command')
    steps = []

    def run(phase, commands):
        success = True
        for index, argv in enumerate(commands, 1):
            # Pass arguments as quoted values to a shell on the authorized host.
            try:
                reply = remote(name, 'sh -c ' + shlex.quote('exec "$@"') + ' sh ' + shlex.join(argv),
                               timeout=300 if phase == 'setup' else 20)
                steps.append({'phase': phase, 'step': index, 'exit_code': reply.returncode,
                              'output': (reply.stdout + reply.stderr)[-4000:]})
            except (OSError, subprocess.SubprocessError) as error:
                steps.append({'phase': phase, 'step': index, 'error': type(error).__name__})
                return False, False
            if reply.returncode == 255:
                return False, False
            if reply.returncode != 0:
                success = False
                if phase in ('connect', 'setup'):
                    break
        return success, True

    def result(phase, ready, setup_attempted):
        return {'host': name, 'ready': ready, 'phase': phase, 'setup_attempted': setup_attempted, 'steps': steps}

    if not run('connect', [['true']])[0]:
        return result('connect', False, False)
    ready, connected = run('check', recipe['check'])
    if ready or not connected:
        return result('check', ready, False)
    if not run('setup', recipe['setup'])[0]:
        return result('setup', False, True)
    return result('verify', run('verify', recipe['check'])[0], True)


def enroll(profile, name, estimates):
    alias(name)
    if set(estimates) - METRICS:
        raise ValueError('Unexpected worker profile fields')
    for key in ('speedup', 'up_mbps', 'down_mbps'):
        if key not in estimates:
            raise ValueError(f'Provide an estimate for {key}')
    probe = inspect_host(name, work_root=estimates.get('work_root'))
    if not probe['ready']:
        detail = probe.get('error') or ', '.join(probe.get('missing', [])) or 'work directory is not writable'
        raise ValueError(f'Worker is not ready: {detail}')
    tags = strings(estimates.get('tags', []), 'tags')
    host = {**estimates, 'ssh': name,
            'tags': list(dict.fromkeys((probe['os'].lower(), probe['arch'], *tags)))}
    with edit_profile(profile) as (data, _):
        hosts = data.setdefault('hosts', [])
        if any(worker['ssh'] == name for worker in hosts):
            raise ValueError(f'{name} is already configured')
        inactive = data.get('inactive_hosts', [])
        previous = next((record for record in inactive if record['ssh'] == name), None)
        if previous is not None:
            host = {**previous, **host, 'authorization': 'authorized', 'configured': True}
            host.pop('attention', None)
            host.pop('environment_missing', None)
            host.pop('registration_attempt', None)
            read_profile(None, True, profile={'hosts': [dict(host)]})
            inactive.remove(previous)
        if host.get('enabled', True):
            hosts.append(host)
        else:
            inactive.append(host)
    return {'profile': str(profile), 'host': host, 'environment': probe}


def main(argv):
    parser = argparse.ArgumentParser(prog='cloud-compute-skill hosts', description=__doc__)
    actions = parser.add_subparsers(dest='action', required=True)
    dashboard = actions.add_parser('dashboard', help='Open the local server monitoring page')
    dashboard.add_argument('--register', action='store_true', help='Open the registration form directly')
    dashboard.add_argument('--no-open', action='store_true', help='Print the URL without opening a browser')
    commands = {name: actions.add_parser(name) for name in ('list', 'inspect', 'prepare', 'authorize', 'add')}
    for name, command in commands.items():
        if name in ('list', 'inspect'):
            command.add_argument('--config', type=Path, help='Worker profile in JSON')
        if name != 'list':
            command.add_argument('host')
    commands['inspect'].add_argument('--require', action='append', default=[], metavar='TOOL')
    commands['inspect'].add_argument('--work-root')
    commands['prepare'].add_argument('recipe', type=Path)
    commands['authorize'].add_argument('--public-key', type=Path)
    commands['authorize'].add_argument('--trust-new-host', action='store_true',
                                       help='Accept the initial server host key without a prompt')
    add = commands['add']
    for key in ('speedup', 'up-mbps', 'down-mbps'):
        add.add_argument('--' + key, type=float, required=True)
    add.add_argument('--price-per-hour', type=float, help='Leave unset when the hourly rate is unknown')
    add.add_argument('--slots', type=int, help='Optional concurrency ceiling')
    add.add_argument('--tag', action='append', default=[], dest='tags')
    add.add_argument('--work-root')
    args = parser.parse_args(argv)
    if args.action == 'dashboard':
        if __package__:
            from .host_dashboard import serve
        else:
            from host_dashboard import serve
        return serve(profile_path(), open_browser=not args.no_open, show_registration=args.register)
    if args.action == 'list':
        result = discover(profile_path(args.config))
    elif args.action == 'inspect':
        data = load_profile(profile_path(args.config))
        configured = [*data.get('hosts', []), *data.get('inactive_hosts', [])]
        work_root = next((host.get('work_root') for host in configured if host['ssh'] == args.host), None)
        result = inspect_host(args.host, args.require, args.work_root or work_root)
    elif args.action == 'prepare':
        result = prepare(args.host, json.loads(args.recipe.read_text()))
    elif args.action == 'authorize':
        result = authorize(args.host, args.public_key, trust_new_host=args.trust_new_host)
    else:
        estimates = {key: value for key, value in vars(args).items() if key in METRICS and value is not None}
        result = enroll(profile_path(), args.host, estimates)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result.get('ready', True) else 1
