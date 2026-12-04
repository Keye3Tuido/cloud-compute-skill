#!/usr/bin/env python3
"""Install or control the macOS user LaunchAgent for the shared MCP service."""

import argparse
import fcntl
from http.client import HTTPException
import json
import os
from pathlib import Path
import plistlib
import subprocess
import sys
import tempfile
import time

from mcp_relay import DEFAULT_SOCKET, health

LABEL = 'io.github.keye3tuido.cloud-compute-skill'
PLIST = Path.home() / 'Library' / 'LaunchAgents' / f'{LABEL}.plist'
DOMAIN = f'gui/{os.getuid()}'
TARGET = f'{DOMAIN}/{LABEL}'
SHARED = Path.home() / '.agents' / 'skills' / 'cloud-compute-skill'
RELEASES = SHARED.parent.parent / '.cloud-compute-skill-releases'


def launchctl(*args, check=True):
    return subprocess.run(['/bin/launchctl', *args], check=check, capture_output=True, text=True, timeout=15)


def loaded():
    return launchctl('print', TARGET, check=False).returncode == 0


def socket_in_use():
    try:
        lock = DEFAULT_SOCKET.with_suffix('.lock').open('rb')
    except FileNotFoundError:
        return False
    with lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def stop():
    if loaded():
        launchctl('bootout', TARGET)
        deadline = time.monotonic() + 36
        while loaded() or socket_in_use():
            if time.monotonic() >= deadline:
                raise ValueError('Timed out waiting for the previous MCP service to exit')
            time.sleep(0.15)


def plist_for(args):
    workspace = args.workspace.resolve(strict=True)
    if not workspace.is_dir() or workspace == Path.home() or workspace == Path('/'):
        raise ValueError('Select a specific trusted workspace directory')
    command = [sys.executable, str(server_entry()),
               '--socket', str(DEFAULT_SOCKET), '--workspace', str(workspace)]
    if args.config:
        command.extend(['--config', str(args.config.resolve(strict=True))])
    if not args.allow_submit:
        command.append('--read-only')
    if args.allow_cloud:
        command.append('--allow-cloud')
    elif args.allow_probe:
        command.append('--allow-probe')
    config = {
        'Label': LABEL, 'ProgramArguments': command, 'RunAtLoad': True, 'KeepAlive': True,
        'ThrottleInterval': 10, 'ExitTimeOut': 35,
        'WorkingDirectory': str(workspace),
        'EnvironmentVariables': {'PATH': '/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin'},
        'StandardErrorPath': str(DEFAULT_SOCKET.parent / 'service.log'),
    }
    if args.allow_submit:
        # User-requested compute subprocesses must not inherit daemon CPU/I/O limits.
        config['ProcessType'] = 'Interactive'
    return plistlib.dumps(config)


def server_entry():
    entry = Path(os.path.abspath(__file__)).with_name('mcp_server.py')
    shared = SHARED / entry.name
    if shared.is_file() and shared.resolve() == entry.resolve():
        return shared
    return entry


def write_plist(content):
    PLIST.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=PLIST.parent, delete=False) as file:
        pending = Path(file.name)
    try:
        pending.write_bytes(content)
        pending.replace(PLIST)
    finally:
        pending.unlink(missing_ok=True)


def install(args):
    content = plist_for(args)
    if PLIST.is_file() and PLIST.read_bytes() == content:
        return
    stop()
    write_plist(content)


def migrate_shared_entry():
    """Upgrade launch configurations pinned to an older managed release."""
    if not PLIST.is_file():
        return
    shared = SHARED / 'mcp_server.py'
    if server_entry() != shared:
        return
    config = plistlib.loads(PLIST.read_bytes())
    arguments = config['ProgramArguments']
    old = Path(arguments[1])
    if old.name != shared.name or not (old == shared or old.resolve() == shared.resolve() or
                                      old.is_relative_to(RELEASES)):
        return
    changed = old != shared
    arguments[1] = str(shared)
    if '--read-only' not in arguments and 'ProcessType' not in config:
        config['ProcessType'] = 'Interactive'
        changed = True
    if changed:
        write_plist(plistlib.dumps(config))


def ensure():
    if not loaded():
        if not PLIST.is_file():
            raise ValueError('Run install with a trusted workspace first')
        launchctl('bootstrap', DOMAIN, str(PLIST))
    deadline = time.monotonic() + 12
    while True:
        try:
            return health(DEFAULT_SOCKET)
        except (OSError, HTTPException, KeyError, ValueError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.25)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='action', required=True)
    setup = commands.add_parser('install', help='Configure the LaunchAgent and ensure it is healthy')
    setup.add_argument('--workspace', required=True, type=Path)
    setup.add_argument('--config', type=Path)
    setup.add_argument('--allow-submit', action='store_true')
    setup.add_argument('--allow-probe', action='store_true')
    setup.add_argument('--allow-cloud', action='store_true')
    for command in ('ensure', 'status', 'stop', 'restart'):
        commands.add_parser(command)
    args = parser.parse_args()
    if sys.platform != 'darwin':
        parser.error('Use your user service manager with mcp_server.py --socket on this platform')
    state = DEFAULT_SOCKET.parent
    try:
        state.mkdir(parents=True, exist_ok=True, mode=0o700)
        if state.is_symlink() or state.stat().st_uid != os.getuid() or state.stat().st_mode & 0o077:
            raise ValueError('Service state directory must be user-owned and private (0700)')
        with (state / 'control.lock').open('ab') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if args.action == 'install':
                install(args)
            if args.action in ('stop', 'restart'):
                stop()
            if args.action == 'restart':
                migrate_shared_entry()
            if args.action == 'status' and not loaded() or args.action == 'stop':
                print(json.dumps({'state': 'stopped'}))
            else:
                identity = health(DEFAULT_SOCKET) if args.action == 'status' else ensure()
                print(json.dumps({'state': 'ready', 'identity': identity, 'socket': str(DEFAULT_SOCKET)}))
    except (OSError, HTTPException, subprocess.SubprocessError, KeyError, ValueError) as error:
        parser.exit(1, f'{getattr(error, "stderr", None) or error}\n')


if __name__ == '__main__':
    main()
