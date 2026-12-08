#!/usr/bin/env python3
"""Expose the cloud compute runner to local MCP clients over stdio or a private Unix socket."""

import argparse
from collections import OrderedDict
from contextlib import ExitStack, contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
from threading import Lock, Thread
import time
from typing import Any
from uuid import uuid4

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

if __package__:
    from .cloud_compute import (build_plan, check_availability, cuda_hosts, default_profile, probe_hosts, read_profile,
                                recovery_files, summary_exit_code)
    from . import host_admin
else:
    from cloud_compute import (build_plan, check_availability, cuda_hosts, default_profile, probe_hosts, read_profile,
                               recovery_files, summary_exit_code)
    import host_admin


RUNNER = Path(__file__).with_name('cloud_compute.py').resolve()
JOB_ID = re.compile(r'[0-9a-f]{32}\Z')
KEEP_RUNS = 50  # Finished runs kept per workspace; older ones are removed after each submission.
KEEP_DAYS = 7  # Finished runs older than this are removed even below the count limit.

# Both processes hold the run lock so the runner can finish if the supervisor is interrupted.
SUPERVISOR = '''
from pathlib import Path
import os, subprocess, sys
observation_fd = int(sys.argv[2])
lock_fd = int(sys.argv[3])
env = os.environ.copy()
fds = (lock_fd,)
if observation_fd >= 0:
    env['CLOUD_COMPUTE_OBSERVATION_FD'] = str(observation_fd)
    fds += (observation_fd,)
try:
    code = subprocess.call(sys.argv[4:], env=env, pass_fds=fds)
except OSError as error:
    print(error, file=sys.stderr)
    code = 2
status = Path(sys.argv[1])
if code not in (0, 1) and status.exists():
    sys.exit(0)
pending = status.with_suffix('.tmp')
pending.write_text(str(code))
pending.replace(status)
'''


def create_server(workspace, config, allow_cloud, allow_probe=False, read_only=False,
                  allowed_hosts=(), allow_enroll=False, allow_setup=False, keep_runs=KEEP_RUNS,
                  keep_days=KEEP_DAYS):
    workspace = workspace.resolve(strict=True)
    if not workspace.is_dir():
        raise ValueError('Workspace must be a directory')
    allowed_hosts = frozenset(host_admin.alias(name) for name in allowed_hosts)
    profile = host_admin.profile_path(config)
    if allow_enroll and not read_only and profile != host_admin.profile_path():
        raise ValueError('Host enrollment requires the fixed profile at ~/.config/cloud-compute-skill/profile.json')
    store = workspace / '.cloud-compute-results' / 'mcp'
    server = MCPServer('cloud-compute-skill')
    read_hint = ToolAnnotations(read_only_hint=True)
    observations = OrderedDict()
    observation_lock = Lock()

    def workspace_path(path):
        resolved = path.resolve()
        if not resolved.is_relative_to(workspace):
            raise ToolError('workspace_boundary: Use a path inside the directory returned by compute_probe.')
        return resolved

    def request(manifest, use_cloud, jobs, check_hosts, first_check=False, *, start_local=False):
        relative = Path(manifest)
        if relative.is_absolute():
            raise ToolError('manifest_path_required: Give compute_plan a workspace-relative manifest path.')
        path = workspace_path(workspace / relative)
        if not path.is_file():
            raise ToolError('manifest_not_found: Create the manifest in the workspace returned by compute_probe.')
        if use_cloud and not allow_cloud:
            raise ToolError('cloud_execution_disabled: Use use_cloud=false or enable --allow-cloud in the service configuration.')
        try:
            key = (path, tuple(sorted(set(jobs or []))), check_hosts)
            with observation_lock:
                previous = observations.get(key) if use_cloud else None
            planning = {}
            report = build_plan(path, config=config, allow_cloud=use_cloud, job_ids=jobs or [],
                                check_hosts=check_hosts, first_check=first_check, start_local=start_local,
                                planning=planning, observation=previous)[3]
            observation = planning.get('observation')
            if observation is not None:
                with observation_lock:
                    current = observations.get(key)
                    if current is None or observation['measured_at'] >= current['measured_at']:
                        observations[key] = observation
                        observations.move_to_end(key)
                        if len(observations) > 64:
                            observations.popitem(last=False)
            return path, report, observation
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError(str(error)) from error

    def run_path(job_id):
        if not JOB_ID.fullmatch(job_id):
            raise ToolError('invalid_job_id: Use the job_id returned by compute_submit.')
        directory = workspace_path(store / job_id)
        if not (directory / 'run.lock').is_file():
            raise ToolError('job_not_found: Check the job ID and the workspace returned by compute_probe.')
        return directory

    def run_artifacts(directory):
        artifact = next((directory / 'artifacts').glob('run-*'), None)
        return workspace_path(artifact) if artifact else None

    def state(directory):
        with (directory / 'run.lock').open('rb') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return 'running', None, None, {}
            # The report is published by the runner before the supervisor records its exit code.
            artifacts = run_artifacts(directory)
            if artifacts is not None:
                report = workspace_path(artifacts / 'summary.json')
                try:
                    summary = json.loads(report.read_text())
                    code = summary_exit_code(summary)
                except (FileNotFoundError, ValueError, KeyError, TypeError):
                    pass
                else:
                    return ('failed' if code else 'succeeded'), code, report, summary
            try:
                code = int((directory / 'exit_code').read_text())
            except FileNotFoundError:
                return 'interrupted', None, None, {}
            report = directory / 'report.json'
            summary = {}
            if code in (0, 1):
                try:
                    summary = json.loads(report.read_text())
                except (FileNotFoundError, ValueError):
                    report = None
            else:
                report = None
            return ('failed' if code else 'succeeded'), code, report, summary

    def prune_runs(current):
        """Remove finished runs beyond the retention limits. Running and recoverable runs are kept."""
        finished = []
        try:
            directories = [path for path in store.iterdir() if JOB_ID.fullmatch(path.name) and path.name != current]
        except OSError:
            return
        for directory in directories:
            try:
                if directory.is_symlink() or not (directory / 'run.lock').is_file():
                    continue
                if state(directory)[0] == 'running':
                    continue
                artifacts = run_artifacts(directory)
                if artifacts is not None and recovery_files(artifacts):
                    continue  # Cloud receipts are needed by compute_recover.
                finished.append((max(path.stat().st_mtime for path in (directory, *directory.iterdir())), directory))
            except (OSError, ValueError, ToolError):
                continue
        finished.sort(reverse=True)
        cutoff = time.time() - keep_days * 86400
        for index, (modified, directory) in enumerate(finished):
            if index < keep_runs and modified >= cutoff:
                continue
            try:
                with (directory / 'submit.lock').open('ab') as submission:
                    fcntl.flock(submission, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    if state(directory)[0] == 'running':
                        continue
                    shutil.rmtree(directory)
            except (OSError, BlockingIOError):
                continue

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_probe(include_remote: bool = False) -> dict[str, Any]:
        """Inspect the local and optionally configured SSH hosts without sending job files."""
        if include_remote and not (allow_probe or allow_cloud):
            raise ToolError('remote_probe_disabled: Enable --allow-probe in the service configuration for SSH checks.')
        try:
            local, hosts, *_ = read_profile(default_profile(config), include_remote)
            result = probe_hosts(local, hosts)
            result['cuda_hosts'] = cuda_hosts(result['machines'])
            return {**result, 'workspace': str(workspace), 'allow_cloud': allow_cloud,
                    'allow_probe': allow_probe or allow_cloud}
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError(str(error)) from error

    @server.tool(structured_output=True)
    def compute_check(first_check: bool = False) -> dict[str, Any]:
        """Check registered workers without uploading inputs and return a notice only on a change."""
        try:
            return check_availability(config, probe_remote=allow_probe or allow_cloud, first_check=first_check)
        except (ValueError, OSError, KeyError, TypeError) as error:
            raise ToolError('availability_check_failed: Check the worker profile and state directory; local tasks can continue.') from error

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
                     check_hosts: bool = False, first_check: bool = False) -> dict[str, Any]:
        """Estimate routes and cost. Probe authorized SSH workers only if needed, without uploading."""
        return request(manifest, use_cloud, jobs, check_hosts, first_check)[1]

    def compute_submit(manifest: str, use_cloud: bool = False, jobs: list[str] | None = None,
                       check_hosts: bool = False, request_id: str | None = None,
                       first_check: bool = False) -> dict[str, Any]:
        """Submit a trusted manifest and let the service choose and execute the route.

        For authorized cloud work, the runner handles host probes and any declared calibration.
        Submit known dependencies together. A shard may use steps to run consecutive commands
        in one workspace and transfer only its declared outputs.
        Supply a lowercase UUID v4 hex request_id and reuse it on retry or in compute_status.
        """
        if request_id is not None and not JOB_ID.fullmatch(request_id):
            raise ToolError('invalid_request_id: Use a 32-character lowercase hexadecimal UUID.')
        if use_cloud and not allow_cloud:
            raise ToolError('cloud_execution_disabled: Use use_cloud=false or enable --allow-cloud in the service configuration.')
        job_id = request_id if request_id is not None else uuid4().hex
        signature = {'manifest': manifest, 'use_cloud': use_cloud, 'jobs': sorted(set(jobs or [])),
                     'check_hosts': check_hosts}
        directory = workspace_path(store / job_id)
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        with (directory / 'submit.lock').open('ab') as submission:
            fcntl.flock(submission, fcntl.LOCK_EX)
            record = directory / 'submission.json'
            if record.is_file():
                saved = json.loads(record.read_text())
                if saved['request'] != signature:
                    raise ToolError('request_id_conflict: This request ID belongs to a different submission.')
                return saved['response']
            if (directory / 'run.lock').is_file():
                raise ToolError('request_id_conflict: Use compute_status for the existing job.')
            path, plan, observation = request(manifest, use_cloud, jobs, check_hosts, first_check, start_local=True)
            response = {'job_id': job_id, 'plan': plan['selected'],
                        'task_structure': plan['task_structure'], 'backend': plan['backend'],
                        'cuda_hosts': plan['cuda_hosts']}
            if plan.get('initial_stage_only'):
                response['initial_stage_only'] = True
                response['initial_stage_estimated_delivery_seconds'] = plan['initial_stage_estimated_delivery_seconds']
            if 'notice' in plan:
                response['notice'] = plan['notice']
            if plan.get('issues'):
                response['issues'] = plan['issues']
            if plan.get('background_evaluation'):
                response['background_evaluation'] = True
            command = [sys.executable, str(RUNNER), 'run', str(path), '--output', str(directory / 'artifacts')]
            if config is not None:
                command += ['--config', str(config)]
            if use_cloud:
                command.append('--allow-cloud')
            if first_check and plan.get('background_evaluation'):
                command.append('--first-check')
            if check_hosts:
                command.append('--check-hosts')
            for job in signature['jobs']:
                command.extend(['--job', job])
            with (ExitStack() as inherited,
                  (directory / 'logs.txt').open('wb') as logs,
                  (directory / 'report.json').open('wb') as report,
                  (directory / 'run.lock').open('xb') as lock):
                fds = [lock.fileno()]
                observation_fd = -1
                if observation is not None:
                    handle = inherited.enter_context(tempfile.TemporaryFile(mode='w+t', encoding='utf-8'))
                    json.dump(observation, handle)
                    handle.seek(0)
                    observation_fd = handle.fileno()
                    fds.append(observation_fd)
                fcntl.flock(lock, fcntl.LOCK_EX)
                # Publish recovery metadata before the supervisor can start work.
                pending = record.with_suffix('.tmp')
                pending.write_text(json.dumps({'request': signature, 'response': response}))
                pending.replace(record)
                try:
                    child = subprocess.Popen(
                        [sys.executable, '-c', SUPERVISOR, str(directory / 'exit_code'), str(observation_fd),
                         str(lock.fileno()), *command],
                        cwd=workspace, stdin=subprocess.DEVNULL, stdout=report, stderr=logs,
                        pass_fds=tuple(fds), start_new_session=True,
                    )
                except OSError as error:
                    logs.write(f'Could not start supervisor: {error}\n'.encode())
                    failed = directory / 'exit_code.tmp'
                    failed.write_text('2')
                    failed.replace(directory / 'exit_code')
                    raise ToolError(f'submission_start_failed: Check job {job_id} with compute_status.') from error
            Thread(target=child.wait, daemon=True).start()
            Thread(target=prune_runs, args=(job_id,), daemon=True).start()
            return response

    if not read_only:
        server.tool(structured_output=True)(compute_submit)

    def compute_recover(job_id: str) -> dict[str, Any]:
        """Resume collection of an existing cloud run after reconnecting, without executing compute commands."""
        directory = run_path(job_id)
        with (directory / 'submit.lock').open('ab') as submission:
            fcntl.flock(submission, fcntl.LOCK_EX)
            current = state(directory)[0]
            if current in ('running', 'succeeded'):
                return {'job_id': job_id, 'state': current}
            artifacts = run_artifacts(directory)
            if artifacts is None or not recovery_files(artifacts):
                raise ToolError('nothing_to_recover: This run has no retained cloud transfer or execution receipt.')
            command = [sys.executable, str(RUNNER), 'recover', str(artifacts), '--allow-cloud']
            if config is not None:
                command += ['--config', str(config)]
            exit_file = directory / 'exit_code'
            with ((directory / 'run.lock').open('rb') as lock,
                  (directory / 'logs.txt').open('ab') as logs):
                fcntl.flock(lock, fcntl.LOCK_EX)
                try:
                    child = subprocess.Popen([sys.executable, '-c', SUPERVISOR, str(exit_file), '-1',
                        str(lock.fileno()), *command], cwd=workspace, stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL, stderr=logs,
                        pass_fds=(lock.fileno(),), start_new_session=True)
                except OSError as error:
                    raise ToolError(f'recovery_start_failed: Check job {job_id} with compute_status.') from error
            Thread(target=child.wait, daemon=True).start()
        return {'job_id': job_id, 'state': 'running'}

    if allow_cloud and not read_only:
        server.tool(structured_output=True)(compute_recover)

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_status(job_id: str) -> dict[str, Any]:
        """Return run state, completed shards, artifact paths and any background availability notice."""
        directory = run_path(job_id)
        current, exit_code, report, summary = state(directory)
        artifacts = run_artifacts(directory)
        finished_jobs = []
        if artifacts is not None:
            finished_jobs = [json.loads(path.read_text()) for path in sorted((artifacts / '.status').glob('*.json'))]
        response = {'job_id': job_id, 'state': current, 'exit_code': exit_code,
                    'jobs': finished_jobs, 'directory': str(artifacts) if artifacts else None,
                    'report': str(report) if report else None}
        if artifacts is not None:
            if current in ('failed', 'interrupted'):
                recoverable = [path.stem for path in recovery_files(artifacts)]
                if recoverable:
                    response['recoverable_shards'] = recoverable
            try:
                response['notice'] = (artifacts / '.notice').read_text(encoding='utf-8')
            except FileNotFoundError:
                pass
        for key in ('task_structure', 'cuda_hosts'):
            if key in summary:
                response[key] = summary[key]
        return response

    @server.tool(annotations=read_hint, structured_output=True)
    def compute_logs(job_id: str, offset: int = 0, max_bytes: int = 16384) -> dict[str, Any]:
        """Read up to 65536 log bytes and return the next cursor. Poll until eof is true."""
        if offset < 0 or not 1 <= max_bytes <= 65536:
            raise ToolError('Use a nonnegative byte offset and max_bytes between 1 and 65536')
        directory = run_path(job_id)
        current = state(directory)[0]
        with (directory / 'logs.txt').open('rb') as logs:
            size = logs.seek(0, 2)
            logs.seek(min(offset, size))
            data = logs.read(max_bytes)
            next_offset = logs.tell()
            eof = current != 'running' and next_offset == logs.seek(0, 2)
        return {'job_id': job_id, 'text': data.decode('utf-8', errors='replace'),
                'next_offset': next_offset, 'eof': eof}

    return server


def serve_socket(server, socket):
    import uvicorn

    class SocketServer(uvicorn.Server):
        @contextmanager
        def capture_signals(self):
            signals = (signal.SIGINT, signal.SIGTERM)
            previous = {sig: signal.signal(sig, self.handle_exit) for sig in signals}
            try:
                yield
            finally:
                for sig, handler in previous.items():
                    signal.signal(sig, handler)

    if not socket.is_absolute() or socket.parent.is_symlink():
        raise ValueError('Use an absolute socket path in a private directory')
    socket.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = socket.parent.stat()
    if directory.st_uid != os.getuid() or directory.st_mode & 0o077:
        raise ValueError('Socket directory must be user-owned and private (0700)')
    with socket.with_suffix('.lock').open('ab') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            previous = socket.lstat()
        except FileNotFoundError:
            pass
        else:
            if previous.st_uid != os.getuid() or not stat.S_ISSOCK(previous.st_mode):
                raise ValueError('Refusing to replace a non-service socket path')
            socket.unlink()
        try:
            app = server.streamable_http_app(stateless_http=True, json_response=True)
            SocketServer(uvicorn.Config(app, uds=str(socket), access_log=False, log_level='warning',
                                        timeout_graceful_shutdown=30)).run()
        finally:
            socket.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workspace', required=True, type=Path, help='Trusted project with job manifests')
    parser.add_argument('--socket', type=Path, help='Serve MCP over a private Unix socket instead of stdio')
    parser.add_argument('--config', type=Path, help='Host profile in JSON')
    parser.add_argument('--read-only', action='store_true', help='Disable job submission')
    parser.add_argument('--allow-probe', action='store_true', help='Allow inspection of configured SSH hosts')
    parser.add_argument('--allow-cloud', action='store_true', help='Allow MCP calls to consider configured SSH workers')
    parser.add_argument('--allow-host', action='append', default=[], metavar='ALIAS',
                        help='Permit inspecting this additional SSH alias and include it in the management allowlist')
    parser.add_argument('--allow-enroll', action='store_true', help='Permit adding allowlisted workers to the profile')
    parser.add_argument('--allow-setup', action='store_true', help='Permit running trusted recipes on allowlisted hosts')
    parser.add_argument('--keep-runs', type=int, default=KEEP_RUNS, help='Finished runs to keep (default %(default)s)')
    parser.add_argument('--keep-days', type=float, default=KEEP_DAYS,
                        help='Remove finished runs older than this many days (default %(default)s)')
    args = parser.parse_args()
    config = args.config.resolve() if args.config else None
    server = create_server(args.workspace, config, args.allow_cloud, args.allow_probe, args.read_only,
                           args.allow_host, args.allow_enroll, args.allow_setup,
                           max(0, args.keep_runs), max(0.0, args.keep_days))
    if args.socket:
        serve_socket(server, args.socket)
    else:
        server.run(transport='stdio')


if __name__ == '__main__':
    main()
