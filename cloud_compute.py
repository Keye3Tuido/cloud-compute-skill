#!/usr/bin/env python3
"""Plan and run independent, explicitly staged jobs on local or SSH workers."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
from queue import Empty, Queue
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time

import host_probe


ID = re.compile(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}\Z')
SSH = ['ssh', '-T', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
       '-o', 'ConnectTimeout=10', '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=2']
LOCAL = {'ssh': 'local', 'speedup': 1, 'price_per_hour': 0}

# The worker times out the command even if the client loses its connection.
WORKER = '''
import json, os, signal, subprocess, sys
with subprocess.Popen(json.loads(sys.argv[2]), stdin=subprocess.DEVNULL,
                      start_new_session=True) as child:
    try:
        status = child.wait(float(sys.argv[1]))
    except subprocess.TimeoutExpired:
        status = 124
    finally:
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
sys.exit(128 - status if status < 0 else status)
'''

PACK_OUTPUT = '''
import json, pathlib, sys, tarfile
with tarfile.open(fileobj=sys.stdout.buffer, mode='w|') as archive:
    for name in json.loads(sys.argv[1]):
        path = pathlib.Path(name)
        if not path.is_file() or any(p.is_symlink() for p in [path, *path.parents]):
            sys.exit('Missing or unsafe output: ' + name)
        archive.add(path, arcname=name, recursive=False)
'''


def number(value, label, lower=0):
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not math.isfinite(value) or value < lower):
        raise ValueError(f'{label} must be a finite number >= {lower}')
    return value


def strings(value, label):
    if not isinstance(value, list) or any(not isinstance(item, str) or '\0' in item for item in value):
        raise ValueError(f'{label} must be a list of strings')
    return value


def paths(value, label):
    items = strings(value, label)
    for name in items:
        if any(part in ('', '.', '..') for part in name.split('/')) or '\\' in name:
            raise ValueError(f'Invalid relative path in {label}: {name}')
    unique = set(items)
    if len(unique) != len(items) or any(str(parent) in unique for name in items
                                        for parent in PurePosixPath(name).parents):
        raise ValueError(f'Duplicate or overlapping paths in {label}')
    return items


def regular(root, name):
    file = root / name
    relative = PurePosixPath(name)
    if not file.is_file() or any((root / part).is_symlink() for part in (relative, *relative.parents)):
        raise ValueError(f'Missing or unsafe regular file: {name}')
    return file


def file_bytes(root, files):
    return sum(regular(root, name).stat().st_size + 512 for name in files)


def read_job(manifest):
    root = manifest.resolve().parent
    job = json.loads(manifest.read_text())
    shared = paths(job.get('shared', []), 'shared')
    job['shared'] = shared
    job['shared_bytes'] = file_bytes(root, shared)
    job['requires'] = strings(job.get('requires', []), 'requires')
    seen = set()
    if not isinstance(job.get('jobs'), list) or not job['jobs']:
        raise ValueError('jobs must contain at least one job')
    for shard in job['jobs']:
        name = shard['id']
        if not isinstance(name, str) or not ID.fullmatch(name) or name in seen or name == 'summary.json':
            raise ValueError(f'Invalid or duplicate job id: {name}')
        seen.add(name)
        if not strings(shard['argv'], 'argv') or not shard['argv'][0]:
            raise ValueError(f'argv is empty: {name}')
        shard['inputs'] = paths(shard.get('inputs', []), 'inputs')
        paths(shared + shard['inputs'], 'combined inputs')
        shard['input_bytes'] = file_bytes(root, shard['inputs'])
        shard['outputs'] = paths(shard.get('outputs', []), 'outputs')
        shard['local_seconds'] = number(shard.get('local_seconds', 0), 'local_seconds')
        shard['output_bytes'] = number(shard.get('output_mb', 0), 'output_mb') * 1_000_000
        if shard['outputs'] and 'output_mb' not in shard:
            # Small text results can use this default. Large artifacts need an estimate.
            shard['output_bytes'] = 1_000_000
        shard['timeout_seconds'] = number(shard.get('timeout_seconds', 1800), 'timeout_seconds', 1)
    return root, job


def slots(value):
    if type(value) is not int or not 1 <= value <= 128:
        raise ValueError('slots must be an integer between 1 and 128')
    return value


def read_profile(config, allow_cloud):
    profile = json.loads(config.read_text()) if config else {}
    local = dict(LOCAL, slots=slots(profile.get('local_slots', 1)),
                 tags=strings(profile.get('local_tags', []), 'local_tags'))
    budget = number(profile.get('budget', 0), 'budget')
    saving = number(profile.get('min_saving', 0.2), 'min_saving')
    if saving >= 1:
        raise ValueError('min_saving must be less than 1')
    hosts = []
    seen = {'local'}
    for host in profile.get('hosts', []) if allow_cloud else []:
        name = host['ssh']
        if not isinstance(name, str) or not ID.fullmatch(name) or name in seen:
            raise ValueError(f'Invalid or duplicate SSH alias: {name}')
        seen.add(name)
        host['slots'] = slots(host.get('slots', 1))
        host['tags'] = strings(host.get('tags', []), 'tags')
        for field in ('speedup', 'up_mbps', 'down_mbps'):
            number(host[field], field, 0.000001)
        host['price_per_hour'] = number(host['price_per_hour'], 'price_per_hour')
        for field in ('setup_seconds', 'transfer_seconds'):
            host[field] = number(host.get(field, 1), field)
        for field in ('up_price_per_gb', 'down_price_per_gb', 'fixed_cost'):
            host[field] = number(host.get(field, 0), field)
        work_root = host.get('work_root')
        if work_root is not None and (not isinstance(work_root, str) or not work_root.startswith('/')
                                      or any(char in work_root for char in '\0\r\n')):
            raise ValueError('work_root must be an absolute remote directory')
        host['operation_timeout'] = number(host.get('operation_timeout', 300), 'operation_timeout', 1)
        if type(host.get('compress', False)) is not bool:
            raise ValueError('compress must be true or false')
        hosts.append(host)
    dynamic = profile.get('dynamic', False)
    if type(dynamic) is not bool:
        raise ValueError('dynamic must be true or false')
    return local, hosts, budget, saving, dynamic


def transfer(host, size, direction, concurrency=1):
    return host['transfer_seconds'] + size * 8 * concurrency / (host[f'{direction}_mbps'] * 1_000_000)


def compute_seconds(host, job):
    return job['local_seconds'] / host['speedup']


def overhead(host, shard, mode):
    if host['ssh'] == 'local':
        return 0
    download = transfer(host, shard['output_bytes'], 'down', host['slots']) if shard['outputs'] else 0
    upload = transfer(host, shard['input_bytes'], 'up', host['slots']) if shard['inputs'] and mode == 'rolling' else 0
    return upload + download


def schedule(job, hosts, mode):
    lanes = [{'host': host, 'jobs': [], 'work': 0} for host in hosts
             for _ in range(min(host['slots'], len(job['jobs'])))]
    initial = {host['ssh']: (host['setup_seconds'] + transfer(host, job['shared_bytes'], 'up')
                            if host['ssh'] != 'local' else 0) for host in hosts}
    staged = {host['ssh']: 0 for host in hosts}
    for shard in sorted(job['jobs'], key=lambda shard: -shard['local_seconds']):
        def finish(lane):
            host = lane['host']
            name = host['ssh']
            bulk = 0
            if name != 'local' and mode == 'bulk' and staged[name] + shard['input_bytes']:
                bulk = transfer(host, staged[name] + shard['input_bytes'], 'up')
            return initial[name] + bulk + lane['work'] + compute_seconds(host, shard) + overhead(host, shard, mode)

        lane = min(lanes, key=finish)
        shard_host = lane['host']
        lane['jobs'].append(shard)
        lane['work'] += compute_seconds(shard_host, shard) + overhead(shard_host, shard, mode)
        staged[shard_host['ssh']] += shard['input_bytes']
    lanes = [lane for lane in lanes if lane['jobs']]
    end = {}
    result_bytes = dict.fromkeys(initial, 0)
    for lane in lanes:
        host = lane['host']
        name = host['ssh']
        bulk = transfer(host, staged[name], 'up') if name != 'local' and mode == 'bulk' and staged[name] else 0
        end[name] = max(end.get(name, 0), initial[name] + bulk + lane['work'])
        result_bytes[name] += sum(shard['output_bytes'] for shard in lane['jobs'] if shard['outputs'])
    remote_names = set(end) - {'local'}
    selected_mode = 'local' if not remote_names else 'split' if len(end) > 1 else 'remote'
    dispatch = 'dynamic' if selected_mode == 'split' and mode == 'rolling' else 'fixed'
    cost = 0
    for host in hosts:
        name = host['ssh']
        if name in remote_names:
            cost += host['fixed_cost'] + end[name] * host['price_per_hour'] / 3600
            cost += (job['shared_bytes'] + staged[name]) / 1_000_000_000 * host['up_price_per_gb']
            cost += result_bytes[name] / 1_000_000_000 * host['down_price_per_gb']
    return {'mode': selected_mode, 'transfer': mode if remote_names else 'none', 'dispatch': dispatch,
            'estimated_seconds': max(end.values()), 'estimated_cost': cost, 'lanes': lanes}


def plan(job, local, hosts, budget, saving, dynamic=False, worker=None):
    required = set(job['requires'])
    baseline = schedule(job, [local], 'rolling') if required <= set(local['tags']) else None
    eligible = [host for host in hosts if required <= set(host['tags'])]
    estimates_known = all(shard['local_seconds'] > 0 for shard in job['jobs'])
    transfers = ('rolling',) if dynamic else ('bulk', 'rolling')
    if worker is not None:
        matching = [host for host in eligible if host['ssh'] == worker]
        if not matching or not estimates_known:
            raise ValueError('Sample needs an eligible SSH worker, cloud permission and runtime estimates.')
        candidates = [schedule(job, matching, mode) for mode in transfers]
        feasible = [option for option in candidates if option['estimated_cost'] <= budget]
        if not feasible:
            raise ValueError('Sample exceeds the estimated budget.')
        return min(feasible, key=lambda option: option['estimated_seconds']), candidates, baseline, estimates_known
    candidates = [baseline] if baseline else []
    if estimates_known:
        for mode in transfers:
            for host in eligible:
                candidates.append(schedule(job, [host], mode))
                if baseline and len(job['jobs']) > 1:
                    candidates.append(schedule(job, [local, host], mode))
            if len(eligible) > 1 and len(job['jobs']) > 1:
                candidates.append(schedule(job, eligible, mode))
                if baseline:
                    candidates.append(schedule(job, [local, *eligible], mode))
    feasible = [option for option in candidates if option['estimated_cost'] <= budget and
                (option['mode'] == 'local' or not baseline or
                 option['estimated_seconds'] < baseline['estimated_seconds'] * (1 - saving))]
    if not feasible:
        raise ValueError('No eligible plan. Check required tags, runtime estimates, cloud permission and budget.')
    selected = min(feasible, key=lambda option: (option['estimated_seconds'], option['estimated_cost'],
                                                option['dispatch'] != 'dynamic'))
    return selected, candidates, baseline, estimates_known


def public(option):
    return {**option, 'estimated_seconds': option['estimated_seconds'] or None,
            'lanes': [{'host': lane['host']['ssh'], 'jobs': [job['id'] for job in lane['jobs']]}
                                for lane in option['lanes']]}


def ssh(host, command, **kwargs):
    kwargs.setdefault('stdin', subprocess.DEVNULL)
    return subprocess.run([*SSH, '--', host['ssh'], command], timeout=host.get('operation_timeout', 300), **kwargs)



def default_profile(config):
    default = Path.home() / '.config' / 'cloud-compute-skill' / 'profile.json'
    return config or (default if default.is_file() else None)


def probe_hosts(local, hosts):
    source = Path(host_probe.__file__).read_text()

    def inspect(host):
        name = host['ssh']
        info = {'host': name, 'configured_slots': host['slots'], 'tags': host['tags']}
        try:
            if name == 'local':
                hardware = host_probe.collect()
            else:
                command = shlex.join(['python3', '-c', source])
                response = ssh({**host, 'operation_timeout': 15}, command, capture_output=True, text=True, check=True)
                hardware = json.loads(response.stdout)
                if not isinstance(hardware, dict) or 'os' not in hardware:
                    raise ValueError('Invalid hardware report')
            return {**info, 'reachable': True, **hardware}
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            return {**info, 'reachable': False, 'error': type(error).__name__}

    with ThreadPoolExecutor(max_workers=min(16, len(hosts) + 1)) as pool:
        machines = list(pool.map(inspect, [local, *hosts]))
    return {'observed_at': datetime.now(timezone.utc).isoformat(), 'machines': machines}


def remote_cd(root, command):
    return f'cd {shlex.quote(root)} && {command}'


def upload(host, root, workspace, entries):
    if not entries:
        return
    compressed = host.get('compress', False)
    with tempfile.TemporaryFile() as data:
        archive_options = {'mode': 'w:gz', 'compresslevel': 1} if compressed else {'mode': 'w'}
        with tarfile.open(fileobj=data, **archive_options) as archive:
            for source, target in entries:
                archive.add(regular(root, source), arcname=target, recursive=False)
        data.seek(0)
        ssh(host, remote_cd(workspace, 'tar -xzf -' if compressed else 'tar -xf -'), stdin=data, check=True)


def collect(data, outputs, target):
    expected = set(outputs)
    with tarfile.open(fileobj=data, mode='r|') as archive:
        for member in archive:
            if member.name not in expected or not member.isfile():
                raise ValueError(f'Unexpected archive entry: {member.name}')
            expected.remove(member.name)
            file = target / member.name
            file.parent.mkdir(parents=True, exist_ok=True)
            with archive.extractfile(member) as source, file.open('xb') as destination:
                shutil.copyfileobj(source, destination)
    if expected:
        raise ValueError(f'Missing output files: {sorted(expected)}')


def log(message):
    print(message, file=sys.stderr, flush=True)


def stream(argv, prefix, cwd=None):
    with subprocess.Popen(argv, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, errors='replace', bufsize=1) as child:
        for line in child.stdout:
            log(f'[{prefix}] {line.rstrip()}')
        return child.wait()


def prepare_remote(host, root, job, shards, mode, stack):
    template = ('"$HOME/.cloud-compute.XXXXXXXX"' if not host.get('work_root') else
                shlex.quote(host['work_root'].rstrip('/') + '/.cloud-compute.XXXXXXXX'))
    response = ssh(host, f'mktemp -d {template}', capture_output=True, text=True, check=True)
    workspace = response.stdout.strip()
    if not re.fullmatch(r'/(?:[^\r\n]*/)?\.cloud-compute\.[A-Za-z0-9]+', workspace):
        raise ValueError(f'Unexpected temporary path from {host["ssh"]}')

    def cleanup():
        try:
            ssh(host, f'rm -rf -- {shlex.quote(workspace)}', check=True)
        except (OSError, subprocess.SubprocessError):
            log(f'[{host["ssh"]}] cleanup failed for {workspace}')

    stack.callback(cleanup)
    directories = ['base', *(f'jobs/{shard["id"]}' for shard in shards)]
    ssh(host, remote_cd(workspace, shlex.join(['mkdir', '-p', *directories])), check=True)
    entries = [(file, f'base/{file}') for file in job['shared']]
    if mode == 'bulk':
        entries += [(file, f'jobs/{shard["id"]}/{file}') for shard in shards for file in shard['inputs']]
    upload(host, root, workspace, entries)
    return workspace


def run_shard(host, root, shared, shard, mode, remote, local, results):
    name = shard['id']
    prefix = f'{host["ssh"]}/{name}'
    status = {'id': name, 'host': host['ssh'], 'exit_code': None}
    start = time.monotonic()
    try:
        log(f'[{prefix}] preparing')
        worker = ['python3', '-u', '-c', WORKER, str(shard['timeout_seconds']), json.dumps(shard['argv'])]
        target = results / name
        if remote:
            work = f'{remote}/jobs/{name}'
            if mode == 'rolling':
                upload(host, root, work, [(file, file) for file in shard['inputs']])
            command = remote_cd(work, 'cp -R ../../base/. . && ' + shlex.join(['env', 'PYTHONUNBUFFERED=1', *worker]))
            command_start = time.monotonic()
            status['exit_code'] = stream([*SSH, '--', host['ssh'], command], prefix)
            status['command_seconds'] = round(time.monotonic() - command_start, 3)
            if status['exit_code'] == 0 and shard['outputs']:
                pack = shlex.join(['python3', '-c', PACK_OUTPUT, json.dumps(shard['outputs'])])
                with tempfile.TemporaryFile() as data:
                    ssh(host, remote_cd(work, pack), stdout=data, check=True)
                    data.seek(0)
                    collect(data, shard['outputs'], target)
        else:
            work = local / name
            work.mkdir()
            for file in shared + shard['inputs']:
                destination = work / file
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(regular(root, file), destination)
            worker[0] = sys.executable
            command_start = time.monotonic()
            status['exit_code'] = stream(['env', 'PYTHONUNBUFFERED=1', *worker], prefix, cwd=work)
            status['command_seconds'] = round(time.monotonic() - command_start, 3)
            if status['exit_code'] == 0:
                for file in shard['outputs']:
                    destination = target / file
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(regular(work, file), destination)
        if target.exists():
            status['outputs'] = str(target)
    except (OSError, ValueError, subprocess.SubprocessError, tarfile.TarError) as error:
        shutil.rmtree(results / name, ignore_errors=True)
        status['error'] = str(error)
    status['elapsed_seconds'] = round(time.monotonic() - start, 3)
    log(f'[{prefix}] done {json.dumps(status, ensure_ascii=False)}')
    return status


def execute(root, job, selected, output):
    start = time.monotonic()
    output.mkdir(exist_ok=True, parents=True)
    results = Path(tempfile.mkdtemp(prefix='run-', dir=output)).resolve()
    progress = results / '.status'
    progress.mkdir()
    log(f'Results: {results}')

    def save_status(status):
        target = progress / (status['id'] + '.json')
        pending = target.with_suffix('.tmp')
        pending.write_text(json.dumps(status, ensure_ascii=False) + '\n')
        pending.replace(target)
        return status
    groups = {}
    for lane in selected['lanes']:
        groups.setdefault(lane['host']['ssh'], []).append(lane)

    dynamic = selected['dispatch'] == 'dynamic'
    queue = Queue()
    if dynamic:
        for shard in sorted(job['jobs'], key=lambda item: -item['local_seconds']):
            queue.put(shard)

    def run_group(lanes):
        host = lanes[0]['host']
        shards = [shard for lane in lanes for shard in lane['jobs']]
        with ExitStack() as stack:
            try:
                if host['ssh'] == 'local':
                    local = Path(stack.enter_context(tempfile.TemporaryDirectory()))
                    remote = None
                else:
                    local = None
                    log(f'[{host["ssh"]}] staging {len(shards)} job(s)')
                    needed = job['jobs'] if dynamic else shards
                    remote = prepare_remote(host, root, job, needed, selected['transfer'], stack)
            except (OSError, ValueError, subprocess.SubprocessError, tarfile.TarError) as error:
                log(f'[{host["ssh"]}] staging failed: {error}')
                if dynamic:
                    return []
                return [save_status({'id': shard['id'], 'host': host['ssh'], 'exit_code': None,
                                     'error': str(error)}) for shard in shards]

            def pending_shards(lane):
                if not dynamic:
                    yield from lane['jobs']
                    return
                while True:
                    try:
                        yield queue.get_nowait()
                    except Empty:
                        return

            def run_lane(lane):
                return [save_status(run_shard(host, root, job['shared'], shard, selected['transfer'],
                                              remote, local, results)) for shard in pending_shards(lane)]

            with ThreadPoolExecutor(max_workers=len(lanes)) as pool:
                return [status for lane in pool.map(run_lane, lanes) for status in lane]

    with ThreadPoolExecutor(max_workers=len(groups)) as pool:
        futures = [pool.submit(run_group, lanes) for lanes in groups.values()]
        statuses = sorted((status for done in as_completed(futures) for status in done.result()), key=lambda item: item['id'])
    while not queue.empty():
        shard = queue.get_nowait()
        statuses.append(save_status({'id': shard['id'], 'host': None, 'exit_code': None,
                                     'error': 'No selected worker completed setup'}))
    statuses.sort(key=lambda item: item['id'])
    report = {'directory': str(results), 'elapsed_seconds': round(time.monotonic() - start, 3),
              'selected': public(selected), 'jobs': statuses}
    (results / 'summary.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(report, ensure_ascii=False), flush=True)
    return int(any(item['exit_code'] != 0 or 'error' in item for item in statuses))


def build_plan(manifest, config=None, allow_cloud=False, sample_worker=None, job_ids=(), check_hosts=False):
    root, job = read_job(manifest)
    if job_ids:
        missing = set(job_ids) - {item['id'] for item in job['jobs']}
        if missing:
            raise ValueError(f'Unknown job IDs: {sorted(missing)}')
        job['jobs'] = [item for item in job['jobs'] if item['id'] in job_ids]
    local, hosts, budget, saving, dynamic = read_profile(default_profile(config), allow_cloud)
    inspection = probe_hosts(local, hosts) if check_hosts else None
    if inspection:
        online = {machine['host'] for machine in inspection['machines'] if machine['reachable']}
        hosts = [host for host in hosts if host['ssh'] in online]
    selected, candidates, baseline, estimated = plan(
        job, local, hosts, budget, saving, dynamic, worker=sample_worker)
    baseline_seconds = baseline['estimated_seconds'] if baseline and estimated else None
    report = {'selected': public(selected), 'candidates': [public(item) for item in candidates],
              'estimates_complete': estimated, 'local_baseline_seconds': baseline_seconds,
              'estimated_saving': (1 - selected['estimated_seconds'] / baseline_seconds
                                   if baseline_seconds else None)}
    if inspection:
        report['probe'] = inspection
    return root, job, selected, report


def main():
    if sys.argv[1:2] == ['hosts']:
        from host_admin import main as hosts_main
        try:
            return hosts_main(sys.argv[2:])
        except (ValueError, OSError, KeyError, TypeError) as error:
            log(f'cloud-compute-skill: {error}')
            return 2
    parser = argparse.ArgumentParser(prog='cloud-compute-skill', description=__doc__,
                                     epilog='Use hosts --help to discover and configure SSH workers.')
    parser.add_argument('mode', choices=('plan', 'run', 'probe'))
    parser.add_argument('manifest', type=Path, nargs='?')
    parser.add_argument('--config', type=Path, help='Worker profile in JSON')
    parser.add_argument('--sample-worker', help='Pin an explicitly approved sample to an SSH alias for calibration')
    parser.add_argument('--allow-cloud', action='store_true', help='Consider configured SSH workers for declared files')
    parser.add_argument('--check-hosts', action='store_true', help='Probe workers and skip unreachable hosts')
    parser.add_argument('--remote', action='store_true', help='Include configured SSH hosts in probe mode')
    parser.add_argument('--job', action='append', default=[], help='Restrict execution to this job ID, repeatable')
    parser.add_argument('--output', type=Path, default=Path('.cloud-compute-results'))
    args = parser.parse_args()
    try:
        if args.mode == 'probe':
            if args.manifest:
                parser.error('probe does not take a manifest')
            local, hosts, *_ = read_profile(default_profile(args.config), args.remote)
            print(json.dumps(probe_hosts(local, hosts), ensure_ascii=False, indent=2))
            return 0
        if not args.manifest:
            parser.error('plan and run require a manifest')
        root, job, selected, report = build_plan(args.manifest, args.config, args.allow_cloud,
                                                  args.sample_worker, args.job, args.check_hosts)
        if args.mode == 'run':
            log('Plan: ' + json.dumps(report['selected'], ensure_ascii=False))
            return execute(root, job, selected, args.output)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError, TypeError) as error:
        log(f'cloud-compute-skill: {error}')
        return 2


if __name__ == '__main__':
    sys.exit(main())
