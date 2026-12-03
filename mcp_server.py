#!/usr/bin/env python3
"""Expose the cloud compute runner to local MCP clients over stdio."""

import argparse
import fcntl
import json
from pathlib import Path
import re
import subprocess
import sys
from threading import Thread
from typing import Any
from uuid import uuid4

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from cloud_compute import build_plan, default_profile, probe_hosts, read_profile
import host_admin


RUNNER = Path(__file__).with_name('cloud_compute.py').resolve()
JOB_ID = re.compile(r'[0-9a-f]{32}\Z')

# The supervisor holds the run lock and writes the exit code even after a client disconnects.
SUPERVISOR = '''
from pathlib import Path
import subprocess, sys
try:
    code = subprocess.call(sys.argv[2:])
except OSError as error:
    print(error, file=sys.stderr)
    code = 2
status = Path(sys.argv[1])
pending = status.with_suffix('.tmp')
pending.write_text(str(code))
pending.replace(status)
'''


def create_server(workspace, config, allow_cloud, allow_probe=False, read_only=False,
                  allowed_hosts=(), allow_enroll=False, allow_setup=False):
    workspace = workspace.resolve(strict=True)
    if not workspace.is_dir():
        raise ValueError('Workspace must be a directory')
    allowed_hosts = frozenset(host_admin.alias(name) for name in allowed_hosts)
    profile = host_admin.profile_path(config)
    store = workspace / '.cloud-compute-results' / 'mcp'
    server = MCPServer('cloud-compute-skill')
    read_hint = ToolAnnotations(read_only_hint=True)

    def workspace_path(path):
        resolved = path.resolve()
        if not resolved.is_relative_to(workspace):
            raise ToolError('Path is outside the configured workspace')
        return resolved

    def request(manifest, use_cloud, jobs, check_hosts):
        relative = Path(manifest)
        if relative.is_absolute():
            raise ToolError('Use a manifest path relative to the configured workspace')
        path = workspace_path(workspace / relative)
        if use_cloud and not allow_cloud:
            raise ToolError('Cloud use is disabled for this server. Start it with --allow-cloud to enable it.')
        try:
            return path, build_plan(path, config=config, allow_cloud=use_cloud,
                                    job_ids=jobs or [], check_hosts=check_hosts)[3]
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError(str(error)) from error

    def run_path(job_id):
        if not JOB_ID.fullmatch(job_id):
            raise ToolError('Invalid job ID')
        directory = workspace_path(store / job_id)
        if not (directory / 'run.lock').is_file():
            raise ToolError('Unknown job ID')
        return directory

    def state(directory):
        def finished():
            exit_file = directory / 'exit_code'
            if exit_file.is_file():
                code = int(exit_file.read_text())
                return ('succeeded' if code == 0 else 'failed'), code
            return None

        result = finished()
        if result is not None:
            return result
        with (directory / 'run.lock').open('rb') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return 'running', None
            return finished() or ('interrupted', None)

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_probe(include_remote: bool = False) -> dict[str, Any]:
        """Inspect the local and optionally configured SSH hosts without sending job files."""
        if include_remote and not (allow_probe or allow_cloud):
            raise ToolError('Remote probing is disabled. Start the server with --allow-probe.')
        try:
            local, hosts, *_ = read_profile(default_profile(config), include_remote)
            return probe_hosts(local, hosts)
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError(str(error)) from error

    def permitted_host(name, require_allowlist=False):
        if name in allowed_hosts:
            return
        if not require_allowlist and (allow_probe or allow_cloud):
            configured = host_admin.load_profile(profile).get('hosts', [])
            if any(host['ssh'] == name for host in configured):
                return
        raise ToolError('SSH host is not authorized. Configure it or add it with --allow-host as applicable.')

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_host_list() -> dict[str, Any]:
        """List hosts this server is permitted to inspect, without connecting."""
        try:
            configured = {host['ssh'] for host in host_admin.load_profile(profile).get('hosts', [])}
            visible = configured if allow_cloud or allow_probe else configured & allowed_hosts
            return {'configured': sorted(visible), 'candidates': sorted(allowed_hosts - configured)}
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError(str(error)) from error

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_host_inspect(host: str, required: list[str] | None = None) -> dict[str, Any]:
        """Check an authorized SSH host and optional executable names without uploading job files."""
        try:
            permitted_host(host)
            config_hosts = host_admin.load_profile(profile).get('hosts', [])
            work_root = next((entry.get('work_root') for entry in config_hosts if entry['ssh'] == host), None)
            return host_admin.inspect_host(host, required or [], work_root)
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError(str(error)) from error

    def compute_host_enroll(host: str, estimates: dict[str, Any]) -> dict[str, Any]:
        """Recheck an allowlisted host and add it to the fixed worker profile using supplied metrics."""
        permitted_host(host, require_allowlist=True)
        try:
            return host_admin.enroll(profile, host, estimates)
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError(str(error)) from error

    def compute_host_prepare(host: str, recipe: str) -> dict[str, Any]:
        """Check, execute if needed, and recheck the trusted workspace-relative environment recipe."""
        permitted_host(host, require_allowlist=True)
        relative = Path(recipe)
        if relative.is_absolute():
            raise ToolError('Use a recipe path relative to the configured workspace')
        try:
            path = workspace_path(workspace / relative)
            if not path.is_file():
                raise ValueError('Recipe must be a regular file')
            return host_admin.prepare(host, json.loads(path.read_text()))
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError(str(error)) from error

    if not read_only and allow_enroll:
        server.tool(structured_output=True)(compute_host_enroll)
    if not read_only and allow_setup:
        server.tool(structured_output=True)(compute_host_prepare)

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_plan(manifest: str, use_cloud: bool = False, jobs: list[str] | None = None,
                     check_hosts: bool = False) -> dict[str, Any]:
        """Estimate routes and cost for a workspace-relative job manifest without executing or uploading."""
        return request(manifest, use_cloud, jobs, check_hosts)[1]

    def compute_submit(manifest: str, use_cloud: bool = False, jobs: list[str] | None = None,
                       check_hosts: bool = False) -> dict[str, Any]:
        """Start a trusted workspace manifest in the background and return a job ID for polling."""
        path, plan = request(manifest, use_cloud, jobs, check_hosts)
        job_id = uuid4().hex
        directory = workspace_path(store / job_id)
        directory.mkdir(parents=True, mode=0o700)
        command = [sys.executable, str(RUNNER), 'run', str(path), '--output', str(directory / 'artifacts')]
        if config is not None:
            command += ['--config', str(config)]
        if use_cloud:
            command.append('--allow-cloud')
        if check_hosts:
            command.append('--check-hosts')
        for job in jobs or []:
            command.extend(['--job', job])
        with ((directory / 'run.lock').open('xb') as lock,
              (directory / 'logs.txt').open('xb') as logs,
              (directory / 'report.json').open('xb') as report):
            fcntl.flock(lock, fcntl.LOCK_EX)
            child = subprocess.Popen(
                [sys.executable, '-c', SUPERVISOR, str(directory / 'exit_code'), *command],
                cwd=workspace, stdin=subprocess.DEVNULL, stdout=report, stderr=logs,
                pass_fds=(lock.fileno(),), start_new_session=True,
            )
        Thread(target=child.wait, daemon=True).start()
        return {'job_id': job_id, 'plan': plan['selected']}

    if not read_only:
        server.tool(structured_output=True)(compute_submit)

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_status(job_id: str) -> dict[str, Any]:
        """Return run state, completed shards, exit code and locally available artifact paths."""
        directory = run_path(job_id)
        current, exit_code = state(directory)
        artifacts = next((directory / 'artifacts').glob('run-*'), None)
        finished_jobs = []
        if artifacts is not None:
            finished_jobs = [json.loads(path.read_text()) for path in sorted((artifacts / '.status').glob('*.json'))]
        report = directory / 'report.json'
        return {'job_id': job_id, 'state': current, 'exit_code': exit_code,
                'jobs': finished_jobs, 'directory': str(artifacts) if artifacts else None,
                'report': str(report) if exit_code in (0, 1) else None}

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_logs(job_id: str, offset: int = 0, max_bytes: int = 16384) -> dict[str, Any]:
        """Read up to 65536 log bytes and return the next cursor. Poll until eof is true."""
        if offset < 0 or not 1 <= max_bytes <= 65536:
            raise ToolError('Use a nonnegative byte offset and max_bytes between 1 and 65536')
        directory = run_path(job_id)
        current, _ = state(directory)
        with (directory / 'logs.txt').open('rb') as logs:
            size = logs.seek(0, 2)
            logs.seek(min(offset, size))
            data = logs.read(max_bytes)
            next_offset = logs.tell()
            eof = current != 'running' and next_offset == logs.seek(0, 2)
        return {'job_id': job_id, 'text': data.decode('utf-8', errors='replace'),
                'next_offset': next_offset, 'eof': eof}

    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', required=True, type=Path, help='Trusted project with job manifests')
    parser.add_argument('--config', type=Path, help='Host profile in JSON')
    parser.add_argument('--read-only', action='store_true', help='Disable job submission')
    parser.add_argument('--allow-probe', action='store_true', help='Allow inspection of configured SSH hosts')
    parser.add_argument('--allow-cloud', action='store_true', help='Allow MCP calls to consider configured SSH workers')
    parser.add_argument('--allow-host', action='append', default=[], metavar='ALIAS',
                        help='Permit inspecting this additional SSH alias and include it in the management allowlist')
    parser.add_argument('--allow-enroll', action='store_true', help='Permit adding allowlisted workers to the profile')
    parser.add_argument('--allow-setup', action='store_true', help='Permit running trusted recipes on allowlisted hosts')
    args = parser.parse_args()
    config = args.config.resolve() if args.config else None
    create_server(args.workspace, config, args.allow_cloud, args.allow_probe, args.read_only,
                  args.allow_host, args.allow_enroll, args.allow_setup).run(transport='stdio')


if __name__ == '__main__':
    main()
