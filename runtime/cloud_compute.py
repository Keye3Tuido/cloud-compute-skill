#!/usr/bin/env python3
"""Plan and run independent, explicitly staged jobs on local or SSH workers."""

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import select
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
from threading import Event, Lock, Thread, Timer
from uuid import uuid4

if __package__:
    from . import host_probe
else:
    import host_probe


ID = re.compile(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}\Z')
SSH = ['ssh', '-T', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
       '-o', 'ConnectTimeout=10', '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=2']
LOCAL = {'ssh': 'local', 'speedup': 1, 'price_per_hour': 0}
SSH_PROBE_TIMEOUT_SECONDS = 15
NETWORK_SAMPLE_BYTES = 256 * 1024
NETWORK_SAMPLE_TIMEOUT_SECONDS = 4
PROBE_MAX_AGE_SECONDS = 5
GPU_TAGS = {'cuda', 'gpu', 'rocm'}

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
status = 128 - status if status < 0 else status
if len(sys.argv) > 3:
    print('\\n' + sys.argv[3] + ':' + str(status), flush=True)
sys.exit(status)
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
    # Older versions used this name for internal execution state. Never accept it from a manifest.
    job.pop('_probe_hosts', None)
    shared = paths(job.get('shared', []), 'shared')
    job['shared'] = shared
    job['shared_bytes'] = file_bytes(root, shared)
    job['requires'] = strings(job.get('requires', []), 'requires')
    if type(job.get('restart_safe', False)) is not bool:
        raise ValueError('restart_safe must be true or false')
    resources = job.get('resources', {})
    defaults = {'cpu_cores': 1, 'memory_mib': 1024, 'gpu_memory_mib': 4096, 'gpu_percent': 50}
    if not isinstance(resources, dict) or resources.keys() - defaults.keys():
        raise ValueError('resources must contain only cpu_cores, memory_mib, gpu_memory_mib or gpu_percent')
    job['resources'] = {key: number(resources.get(key, default), 'resources.' + key, 1)
                        for key, default in defaults.items()}
    if job['resources']['gpu_percent'] > 100:
        raise ValueError('resources.gpu_percent must be <= 100')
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
        shard['timeout_seconds'] = number(shard.get('timeout_seconds', max(1800, 2 * shard['local_seconds'])), 'timeout_seconds', 1)
    return root, job


def slots(value):
    if type(value) is not int or not 1 <= value <= 128:
        raise ValueError('slots must be an integer between 1 and 128')
    return value


def read_profile(config, allow_cloud, *, profile=None):
    if profile is None:
        profile = json.loads(config.read_text()) if config else {}
    local_limit = profile.get('local_slots')
    local = dict(LOCAL, slots=slots(local_limit) if local_limit is not None else None,
                 tags=strings(profile.get('local_tags', []), 'local_tags'))
    budget = profile.get('budget', 0)
    if budget is not None:
        budget = number(budget, 'budget')
    saving = number(profile.get('min_saving', 0.2), 'min_saving')
    if saving >= 1:
        raise ValueError('min_saving must be less than 1')
    hosts = []
    seen = {'local'}
    for host in profile.get('hosts', []) if allow_cloud else []:
        if host.get('enabled') is False:
            continue
        name = host['ssh']
        if not isinstance(name, str) or not ID.fullmatch(name) or name in seen:
            raise ValueError(f'Invalid or duplicate SSH alias: {name}')
        seen.add(name)
        if host.get('slots') is not None:
            host['slots'] = slots(host['slots'])
        host['tags'] = strings(host.get('tags', []), 'tags')
        for field in ('speedup', 'up_mbps', 'down_mbps'):
            number(host[field], field, 0.000001)
        rate = host.get('price_per_hour')
        host['price_per_hour'] = None if rate is None else number(rate, 'price_per_hour')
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
    return max(host['transfer_seconds'], host.get('ssh_seconds', 0)) + (
        size * 8 * concurrency / (host[f'{direction}_mbps'] * 1_000_000))


def compute_seconds(host, job):
    return job['local_seconds'] / host['speedup']


def command_fits(host, shard):
    return compute_seconds(host, shard) < shard['timeout_seconds']


def overhead(host, shard, mode, concurrency):
    if host['ssh'] == 'local':
        return 0
    download = transfer(host, shard['output_bytes'], 'down', concurrency) if shard['outputs'] else 0
    upload = transfer(host, shard['input_bytes'], 'up', concurrency) if shard['inputs'] and mode == 'rolling' else 0
    return max(host['transfer_seconds'], host.get('ssh_seconds', 0)) + upload + download


def schedule(job, hosts, mode):
    lanes = [{'host': host, 'jobs': [], 'work': 0} for host in hosts
             for _ in range(min(host['slots'], len(job['jobs'])))]
    concurrency = {host['ssh']: min(host['slots'], len(job['jobs'])) for host in hosts}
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
            return initial[name] + bulk + lane['work'] + compute_seconds(host, shard) + overhead(host, shard, mode, concurrency[name])

        lane = min((lane for lane in lanes if command_fits(lane['host'], shard)),
                   key=finish, default=None)
        if lane is None:
            return None
        shard_host = lane['host']
        lane['jobs'].append(shard)
        lane['work'] += compute_seconds(shard_host, shard) + overhead(shard_host, shard, mode, concurrency[shard_host['ssh']])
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
    cost_known = True
    within_timeouts = True
    active = [lane['host'] for lane in lanes]
    dynamic_safe = all(command_fits(host, shard) for host in active for shard in job['jobs'])
    for host in hosts:
        name = host['ssh']
        if name in remote_names:
            limit = host['operation_timeout']
            upload_bytes = job['shared_bytes'] + (staged[name] if mode == 'bulk' else 0)
            assigned = [shard for lane in lanes if lane['host']['ssh'] == name for shard in lane['jobs']]

            def transfers_fit(shard):
                return (not shard['inputs'] or mode == 'bulk' or
                        transfer(host, shard['input_bytes'], 'up', concurrency[name]) < limit) and (
                        not shard['outputs'] or
                        transfer(host, shard['output_bytes'], 'down', concurrency[name]) < limit)

            within_timeouts &= transfer(host, upload_bytes, 'up') < limit and all(map(transfers_fit, assigned))
            if dispatch == 'dynamic':
                dynamic_safe &= all(map(transfers_fit, job['jobs']))
            rate = host['price_per_hour']
            cost += host['fixed_cost']
            if rate is None:
                cost_known = False
            else:
                cost += end[name] * rate / 3600
            cost += (job['shared_bytes'] + staged[name]) / 1_000_000_000 * host['up_price_per_gb']
            cost += result_bytes[name] / 1_000_000_000 * host['down_price_per_gb']
    if not dynamic_safe:
        dispatch = 'fixed'
    return {'mode': selected_mode, 'transfer': mode if remote_names else 'none', 'dispatch': dispatch,
            'estimated_seconds': max(end.values()), 'estimated_cost': cost if cost_known else None,
            'within_timeouts': within_timeouts, 'lanes': lanes}


def plan(job, local, hosts, budget, saving, dynamic=False, worker=None, *, probe_seconds=0):
    required = set(job['requires'])
    local_supported = required <= set(local['tags'])
    baseline = schedule(job, [local], 'rolling') if local_supported else None
    eligible = [host for host in hosts if required <= set(host['tags'])]
    estimates_known = all(shard['local_seconds'] > 0 for shard in job['jobs'])
    transfers = ('rolling',) if dynamic else ('bulk', 'rolling')

    def within_budget(option):
        cost = option['estimated_cost']
        return budget is None or (cost is not None and cost <= budget)

    if worker is not None:
        matching = [host for host in eligible if host['ssh'] == worker]
        if not matching or not estimates_known:
            raise ValueError('Sample needs an eligible SSH worker, cloud permission and runtime estimates.')
        candidates = [route for mode in transfers if (route := schedule(job, matching, mode)) is not None]
        feasible = [option for option in candidates if option['within_timeouts'] and within_budget(option)]
        if not feasible:
            raise ValueError('Sample exceeds the estimated budget, command deadline or transfer timeout.')
        return min(feasible, key=lambda option: option['estimated_seconds']), candidates, baseline, estimates_known
    candidates = [baseline] if baseline else []
    if estimates_known:
        for mode in transfers:
            for host in eligible:
                candidates.append(schedule(job, [host], mode))
                if local_supported and len(job['jobs']) > 1:
                    candidates.append(schedule(job, [local, host], mode))
            if len(eligible) > 1 and len(job['jobs']) > 1:
                candidates.append(schedule(job, eligible, mode))
                if local_supported:
                    candidates.append(schedule(job, [local, *eligible], mode))
    candidates = [option for option in candidates if option is not None]
    feasible = [option for option in candidates if option['within_timeouts'] and within_budget(option) and
                (option['mode'] == 'local' or not baseline or
                 option['estimated_seconds'] + probe_seconds < baseline['estimated_seconds'] * (1 - saving))]
    if not feasible:
        raise ValueError('No eligible plan. Check tags, runtime estimates, cloud permission, command deadlines, transfer limits and budget.')
    selected = min(feasible, key=lambda option: (option['estimated_seconds'] +
                                                (probe_seconds if option['mode'] != 'local' else 0),
                                                math.inf if option['estimated_cost'] is None else option['estimated_cost'],
                                                option['dispatch'] != 'dynamic'))
    return selected, candidates, baseline, estimates_known


def public(option):
    return {**option, 'estimated_seconds': option['estimated_seconds'] or None,
            'lanes': [{'host': lane['host']['ssh'], 'jobs': [job['id'] for job in lane['jobs']]}
                                for lane in option['lanes']]}


def ssh(host, command, **kwargs):
    kwargs.setdefault('stdin', subprocess.DEVNULL)
    return subprocess.run([*SSH, '--', host['ssh'], command], timeout=host.get('operation_timeout', 300), **kwargs)


def probe_ssh(host, command, timeout, stop):
    argv = [*SSH, '--', host['ssh'], command]
    with subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, start_new_session=True) as child:
        deadline = time.monotonic() + timeout
        try:
            while not stop.is_set() and (remaining := deadline - time.monotonic()) > 0:
                try:
                    stdout, stderr = child.communicate(timeout=min(.05, remaining))
                    response = subprocess.CompletedProcess(argv, child.returncode, stdout, stderr)
                    response.check_returncode()
                    return response
                except subprocess.TimeoutExpired:
                    pass
            raise subprocess.TimeoutExpired(argv, timeout)
        finally:
            if child.returncode is None:
                kill_group(child)


def default_profile(config):
    default = Path.home() / '.config' / 'cloud-compute-skill' / 'profile.json'
    return config or (default if default.is_file() else None)


def active_worker_names(config):
    try:
        profile = json.loads(config.read_text())
        return {host['ssh'] for host in profile.get('hosts', []) if host.get('enabled') is not False}
    except (OSError, ValueError, AttributeError, TypeError, KeyError):
        return set()


def probe_hosts(local, hosts, *, include_local=True, connectivity_only=False, local_snapshot=None, stop=None,
                timeout=None):
    command = ('command -v python3 >/dev/null' if connectivity_only else
               shlex.join(['python3', '-c', Path(host_probe.__file__).read_text()]))
    maximum = 6 if connectivity_only else SSH_PROBE_TIMEOUT_SECONDS
    deadline = time.monotonic() + (min(timeout, maximum) if timeout is not None else maximum)
    stop = stop or Event()

    def inspect(host):
        name = host['ssh']
        info = {'host': name, 'configured_slots': host.get('slots'), 'tags': host['tags']}
        try:
            if name == 'local':
                hardware = host_probe.collect() if local_snapshot is None else local_snapshot
            else:
                if stop.is_set():
                    return {**info, 'reachable': False, 'failure_kind': 'canceled'}
                started = time.monotonic()
                remaining = deadline - started
                if remaining <= 0:
                    raise subprocess.TimeoutExpired('ssh', 0)
                response = probe_ssh(host, command, remaining, stop)
                elapsed = time.monotonic() - started
                if connectivity_only:
                    return {**info, 'reachable': True}
                hardware = json.loads(response.stdout)
                if not isinstance(hardware, dict) or 'os' not in hardware:
                    raise ValueError('Invalid hardware report')
                hardware['ssh_seconds'] = max(0, elapsed - hardware.pop('collection_seconds', 0))
            return {**info, 'reachable': True, **hardware}
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            return {**info, 'reachable': False, 'error': type(error).__name__,
                    'failure_kind': failure_kind(error)}

    workers = [local, *hosts] if include_local else hosts
    with ThreadPoolExecutor(max_workers=max(1, min(16, len(workers)))) as pool:
        machines = list(pool.map(inspect, workers))
    return {'observed_at': datetime.now(timezone.utc).isoformat(), 'machines': machines}


def worker_capacity(machine, ceiling, job):
    """Return the number of additional jobs allowed by resources and the optional ceiling."""
    running = machine.get('running_jobs') or 0
    demand = job['resources']
    core_counts = [machine.get(key) for key in ('visible_cpus', 'cpu_quota')]
    cores = min((item for item in core_counts if item is not None), default=None)
    cpu_load = machine.get('cpu_utilization_percent') or 0
    ram_free = machine.get('memory_available_bytes')
    limits = []
    if cores is not None:
        # A default single-threaded job can also run on a fractional CPU quota.
        nominal = max(1, int(cores // demand['cpu_cores'])) if demand['cpu_cores'] == 1 else int(cores // demand['cpu_cores'])
        spare = math.ceil(cores * (1 - cpu_load / 100) / demand['cpu_cores'])
        limits.extend([max(0, nominal - running), spare])
    if cpu_load >= 90:
        limits.append(0)
    if ram_free is not None:
        limits.append(int(ram_free // (demand['memory_mib'] * 2**20)))
    if GPU_TAGS.intersection(job['requires']):
        # The scheduler does not bind a shard to a device; use the default GPU.
        gpus = [gpu for gpu in machine.get('gpus', []) if gpu.get('vram_mib')]
        if gpus:
            gpu = gpus[0]
            share = demand['gpu_percent']
            nominal = min(int(100 // share), int(gpu['vram_mib'] // demand['gpu_memory_mib']))
            load = gpu.get('utilization_percent') or 0
            used = gpu.get('vram_used_mib') or 0
            # Tolerate five percentage points of background load in this short sample.
            limits.extend([max(0, nominal - running), 0 if load >= 90 else int((105 - load) // share),
                           int((gpu['vram_mib'] - used) // demand['gpu_memory_mib'])])
        else:
            limits.append(max(0, (ceiling or 1) - running))
    if ceiling is not None and ceiling <= running:
        return 0, 'configured_limit'
    if not limits:
        limits.append(max(0, (ceiling or 1) - running))
    capacity = max(0, min(*limits, 128, (ceiling - running) if ceiling is not None else 128))
    return capacity, 'available' if capacity else 'resource_headroom'


def local_for_job(local, job):
    try:
        machine = host_probe.local_capacity()
    except OSError:
        machine = {}
    capacity, _ = worker_capacity(machine, local['slots'], job)
    # Keep a usable local fallback when a temporary resource dip gives a zero estimate.
    return {**local, 'slots': max(1, capacity)}, capacity, machine


def state_path():
    return Path.home() / '.local' / 'state' / 'cloud-compute-skill'


def reservation_path():
    return state_path() / 'reservations'


@contextmanager
def admission(enabled, *, wait=True):
    if not enabled:
        yield
        return
    root = reservation_path()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (root / 'admission.lock').open('ab') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def active_reservations(name, *, prune=False):
    active = set()
    for path in (reservation_path() / name).glob('*.lock'):
        try:
            with path.open('rb') as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    active.add(path.stem)
                else:
                    if prune:
                        path.unlink(missing_ok=True)
        except FileNotFoundError:
            continue
    return active


def reserve(route, scope):
    for lane in route['lanes']:
        name = lane['host']['ssh']
        if name == 'local':
            continue
        path = reservation_path() / name / (uuid4().hex + '.lock')
        path.parent.mkdir(exist_ok=True, mode=0o700)
        lock = scope.enter_context(path.open('xb'))
        fcntl.flock(lock, fcntl.LOCK_EX)
        scope.callback(path.unlink, missing_ok=True)
        lane['reservation'] = path.stem


def available_workers(hosts, inspection, job, *, prune=False):
    configured = {host['ssh']: host for host in hosts}
    eligible = []
    for machine in inspection['machines']:
        host = configured.get(machine['host'])
        if not host:
            continue
        slots, state = (worker_capacity(machine, host.get('slots'), job) if machine['reachable']
                        else (0, 'unreachable'))
        if slots:
            pending = active_reservations(machine['host'], prune=prune) - set(machine.get('active_reservations', []))
            slots = max(0, slots - len(pending))
            if not slots:
                state = 'reserved_capacity'
        machine.update(available_slots=slots, capacity_state=state)
        if slots:
            eligible.append({**host, 'slots': slots, 'ssh_seconds': machine.get('ssh_seconds', 0),
                             'configured_slot_limit': host.get('slots')})
    return eligible


def check_availability(config=None, *, probe_remote=True, first_check=False, state_dir=None, observations=None, wait=True):
    """Observe only registered hosts and report changes since the previous check."""
    state_dir = state_dir or state_path()
    state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    identity = hashlib.sha256(str(config.resolve()).encode()).hexdigest() if config else 'default'
    suffix = '-remote' if probe_remote else '-local'
    state = state_dir / f'availability-{identity}{suffix}.json'
    with state.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
        configured = default_profile(config)
        profile = json.loads(configured.read_text()) if configured else {}
        if not isinstance(profile, dict):
            raise ValueError('The worker profile must be an object')
        digest = None if configured is None else hashlib.sha256(
            json.dumps(profile, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        local, hosts, *_ = read_profile(configured, True, profile=profile)
        state_source = hosts if probe_remote else []
        statuses = {host['ssh']: 'unchecked' for host in hosts}
        if state_source:
            if observations is None:
                observations = probe_hosts(local, state_source, include_local=False, connectivity_only=True)['machines']
            statuses.update((item['host'], 'available' if item['reachable'] else 'unavailable')
                            for item in observations if item['host'] in statuses)
        try:
            previous = json.loads(state.read_text())
            if not isinstance(previous, dict):
                previous = None
        except (FileNotFoundError, ValueError):
            previous = None
        if probe_remote and previous and previous.get('profile_digest') == digest:
            for name, status in statuses.items():
                if status == 'unchecked':
                    statuses[name] = previous.get('hosts', {}).get(name, status)
        snapshot = {'profile_digest': digest, 'hosts': statuses}
        if previous != snapshot:
            with tempfile.NamedTemporaryFile(mode='w', dir=state_dir, delete=False) as handle:
                pending = Path(handle.name)
                try:
                    json.dump(snapshot, handle)
                    handle.flush()
                    pending.replace(state)
                finally:
                    pending.unlink(missing_ok=True)
    first = not previous or first_check
    config_changed = previous is not None and previous.get('profile_digest') != digest
    status_changed = previous is not None and previous.get('hosts') != statuses
    available = sorted(name for name, status in statuses.items() if status == 'available')
    unavailable = sorted(name for name, status in statuses.items() if status == 'unavailable')
    unchecked = sorted(name for name, status in statuses.items() if status == 'unchecked')
    notice = None
    if first or config_changed or status_changed:
        if unchecked:
            notice = f'已登记但未获探测权限：{"、".join(unchecked)}。'
        elif not available:
            notice = '尚无可用云计算服务。'
        elif unavailable:
            notice = f'云算力可用主机为{"、".join(available)}，不可用主机为{"、".join(unavailable)}。'
        else:
            notice = f'云算力可用：{"、".join(available)}。'
        if config_changed:
            notice = '云算力配置已更新，' + notice
    return {'first_check': first, 'config_changed': config_changed, 'status_changed': status_changed,
            'available': available, 'unavailable': unavailable, 'unchecked': unchecked, 'notice': notice}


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


def failure_kind(error):
    if isinstance(error, subprocess.TimeoutExpired):
        return 'timeout'
    if isinstance(error, subprocess.CalledProcessError) and error.returncode == 255:
        details = error.stderr or ''
        if isinstance(details, bytes):
            details = details.decode(errors='replace')
        return 'timeout' if 'timed out' in details.casefold() else 'ssh_unavailable'
    return 'operation_failed'


class StagingFailure(Exception):
    def __init__(self, stage, error, kind=None):
        super().__init__(str(error))
        self.stage = stage
        self.kind = kind or failure_kind(error)


OPERATION_ERRORS = (OSError, ValueError, subprocess.SubprocessError, tarfile.TarError)
EXECUTION_ERRORS = OPERATION_ERRORS + (RuntimeError,)
STAGING_ERRORS = OPERATION_ERRORS + (StagingFailure,)


def kill_group(child):
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


NETWORK_SAMPLE = """
# CLOUD_COMPUTE_NETWORK_SAMPLE
import os, sys
size = int(sys.argv[1])
payload = os.urandom(size)
out = sys.stdout.buffer
out.write(b'R')
out.flush()
if len(sys.stdin.buffer.read(size)) != size:
    sys.exit(1)
out.write(b'U')
out.flush()
out.write(payload)
out.flush()
"""


def measure_network(host, deadline, stop, *, command=None):
    """Measure both directions within one SSH session, excluding connection setup."""
    size = NETWORK_SAMPLE_BYTES
    if command is None:
        command = shlex.join(['python3', '-c', NETWORK_SAMPLE, str(size)])
    argv = [*SSH, '--', host['ssh'], command]
    deadline = min(deadline, time.monotonic() + NETWORK_SAMPLE_TIMEOUT_SECONDS)
    payload = memoryview(os.urandom(size))

    def ready(fd, *, writing=False):
        while not stop.is_set() and (remaining := deadline - time.monotonic()) > 0:
            readable, writable, _ = select.select([] if writing else [fd], [fd] if writing else [], [],
                                                  min(.05, remaining))
            if readable or writable:
                return
        raise subprocess.TimeoutExpired(argv, NETWORK_SAMPLE_TIMEOUT_SECONDS)

    def read(fd, count):
        ready(fd)
        data = os.read(fd, count)
        if not data:
            raise ValueError('Incomplete SSH network sample')
        return data

    with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          start_new_session=True) as child:
        try:
            incoming, outgoing = child.stdout.fileno(), child.stdin.fileno()
            os.set_blocking(outgoing, False)
            if read(incoming, 1) != b'R':
                raise ValueError('Invalid SSH network sample')
            start = time.monotonic()
            while payload:
                ready(outgoing, writing=True)
                try:
                    payload = payload[os.write(outgoing, payload):]
                except BlockingIOError:
                    continue
            child.stdin.close()
            if read(incoming, 1) != b'U':
                raise ValueError('Invalid SSH upload acknowledgement')
            uploaded = time.monotonic()
            remaining = size
            while remaining:
                remaining -= len(read(incoming, remaining))
            downloaded = time.monotonic()
            # Let OpenSSH exit normally after a valid exchange. Killing an exiting
            # process group can fail and discard the completed measurements.
            while child.poll() is None:
                if stop.is_set() or (remaining := deadline - time.monotonic()) <= 0:
                    raise subprocess.TimeoutExpired(argv, NETWORK_SAMPLE_TIMEOUT_SECONDS)
                try:
                    child.wait(timeout=min(.05, remaining))
                except subprocess.TimeoutExpired:
                    continue
            if child.returncode:
                raise subprocess.CalledProcessError(child.returncode, argv)
            return {'up_mbps': size * 8 / (max(uploaded - start, 1e-6) * 1_000_000),
                    'down_mbps': size * 8 / (max(downloaded - uploaded, 1e-6) * 1_000_000)}
        finally:
            if child.poll() is None:
                kill_group(child)



def stream(argv, prefix, cwd=None, completion=None, timeout=None, cancel=None):
    if cancel is not None and cancel.is_set():
        return None
    with subprocess.Popen(argv, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, errors='replace', bufsize=1,
                          start_new_session=timeout is not None) as child:
        expired = Event()
        finished = Event()
        canceled = Event()

        def abort():
            expired.set()
            kill_group(child)

        def watch():
            while not finished.is_set():
                if child.poll() is not None:
                    # Descendants can keep stdout open after the command has already exited.
                    kill_group(child)
                    return
                if cancel.wait(.02):
                    if not finished.is_set():
                        canceled.set()
                        kill_group(child)
                    return

        timer = Timer(timeout, abort) if timeout is not None else None
        if timer:
            timer.start()
        watcher = Thread(target=watch) if cancel is not None else None
        if watcher:
            watcher.start()
        result = None
        try:
            for line in child.stdout:
                if completion and line.startswith(completion + ':'):
                    result = int(line.split(':', 1)[1])
                else:
                    log(f'[{prefix}] {line.rstrip()}')
            code = child.wait()
        finally:
            finished.set()
            if watcher:
                watcher.join()
                kill_group(child)
            if timer:
                timer.cancel()
                timer.join()
        if completion and result is None:
            if expired.is_set():
                raise subprocess.TimeoutExpired(argv[0], timeout)
            if code == 255:
                raise subprocess.CalledProcessError(code, argv[0])
            raise RuntimeError('Remote worker did not confirm its exit status')
        if cancel is not None:
            if expired.is_set() and code == -signal.SIGKILL:
                return 124
            if canceled.is_set() and code == -signal.SIGKILL:
                return None
        return result if completion else code


def prepare_remote(host, root, job, shards, mode, stack, retain, *, recheck=()):
    template = ('"$HOME/.cloud-compute.XXXXXXXX"' if not host.get('work_root') else
                shlex.quote(host['work_root'].rstrip('/') + '/.cloud-compute.XXXXXXXX'))
    command = f'mktemp -d {template}'
    connection = host
    if recheck:
        device = 'gpu' if GPU_TAGS.intersection(job['requires']) else 'cpu'
        capacity = shlex.join(['python3', '-c', Path(host_probe.__file__).read_text(), 'capacity-only', device])
        command = f'{capacity} && {command}'
        connection = {**host, 'operation_timeout': min(SSH_PROBE_TIMEOUT_SECONDS, host['operation_timeout'])}
    response = ssh(connection, command, capture_output=True, text=True, check=True)
    snapshot, _, workspace = response.stdout.strip().rpartition('\n')
    if not recheck and snapshot:
        raise ValueError(f'Unexpected temporary path from {host["ssh"]}')
    if not re.fullmatch(r'/(?:[^\r\n]*/)?\.cloud-compute\.[A-Za-z0-9]+', workspace):
        raise ValueError(f'Unexpected temporary path from {host["ssh"]}')

    def cleanup():
        if retain.is_set():
            log(f'[{host["ssh"]}] retained remote workspace {workspace}')
            return
        try:
            ssh({**host, 'operation_timeout': min(15, host['operation_timeout'])}, f'rm -rf -- {shlex.quote(workspace)}', check=True)
        except (OSError, subprocess.SubprocessError):
            log(f'[{host["ssh"]}] cleanup failed for {workspace}')

    stack.callback(cleanup)
    if recheck:
        machine = json.loads(snapshot)
        if not isinstance(machine, dict) or 'os' not in machine:
            raise ValueError(f'Invalid live capacity report from {host["ssh"]}')
        slots, _ = worker_capacity(machine, host['configured_slot_limit'], job)
        pending = active_reservations(host['ssh']) - set(machine.get('active_reservations', [])) - set(recheck)
        if slots - len(pending) < len(recheck):
            raise StagingFailure('setup', f'Available capacity changed on {host["ssh"]}', 'capacity_changed')
    directories = ['base', *(f'jobs/{shard["id"]}' for shard in shards)]
    ssh(host, remote_cd(workspace, shlex.join(['mkdir', '-p', *directories])), check=True)
    entries = [(file, f'base/{file}') for file in job['shared']]
    if mode == 'bulk':
        entries += [(file, f'jobs/{shard["id"]}/{file}') for shard in shards for file in shard['inputs']]
    try:
        upload(host, root, workspace, entries)
    except OPERATION_ERRORS as error:
        raise StagingFailure('upload', error) from error
    return workspace


def run_shard(host, root, shared, shard, mode, remote, local, results, reservation=None, *, cancel=None):
    name = shard['id']
    prefix = f'{host["ssh"]}/{name}'
    status = {'id': name, 'host': host['ssh'], 'exit_code': None}
    start = time.monotonic()
    stage = 'setup'
    try:
        log(f'[{prefix}] preparing')
        worker = ['python3', '-u', '-c', WORKER, str(shard['timeout_seconds']), json.dumps(shard['argv'])]
        target = results / name
        if remote:
            work = f'{remote}/jobs/{name}'
            if mode == 'rolling':
                stage = 'upload'
                upload(host, root, work, [(file, file) for file in shard['inputs']])
            stage = 'command'
            completion = uuid4().hex
            worker.extend([completion, reservation or '', host_probe.WORKER_MARKER])
            command = remote_cd(work, 'cp -R ../../base/. . && ' + shlex.join(['env', 'PYTHONUNBUFFERED=1', *worker]))
            command_start = time.monotonic()
            status['exit_code'] = stream([*SSH, '--', host['ssh'], command], prefix, completion=completion,
                                         timeout=shard['timeout_seconds'] + min(30, host['operation_timeout']))
            status['command_seconds'] = round(time.monotonic() - command_start, 3)
            if status['exit_code'] == 0 and shard['outputs']:
                stage = 'download'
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
            stage = 'command'
            command_start = time.monotonic()
            if cancel is None:
                status['exit_code'] = stream(['env', 'PYTHONUNBUFFERED=1', *worker], prefix, cwd=work)
            else:
                status['exit_code'] = stream(['env', 'PYTHONUNBUFFERED=1', *shard['argv']], prefix,
                                             cwd=work, timeout=shard['timeout_seconds'], cancel=cancel)
                if status['exit_code'] is None:
                    return {**status, 'state': 'canceled'}
            status['command_seconds'] = round(time.monotonic() - command_start, 3)
            if status['exit_code'] == 0:
                stage = 'collect'
                for file in shard['outputs']:
                    destination = target / file
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(regular(work, file), destination)
        if target.exists():
            status['outputs'] = str(target)
        status['state'] = 'succeeded' if status['exit_code'] == 0 else 'failed'
        if status['state'] == 'failed':
            status.update(stage='command', failure_kind='script_exit')
    except EXECUTION_ERRORS as error:
        shutil.rmtree(results / name, ignore_errors=True)
        state = 'failed'
        if remote:
            state = {'upload': 'not_started', 'command': 'unknown', 'download': 'result_unavailable'}[stage]
        status.update(state=state, stage=stage, failure_kind=failure_kind(error), error=str(error))
        if remote and state in ('unknown', 'result_unavailable'):
            status['remote_workspace'] = work
    status['elapsed_seconds'] = round(time.monotonic() - start, 3)
    log(f'[{prefix}] done {json.dumps(status, ensure_ascii=False)}')
    return status


class RollingDispatch:
    """Keep planned queues and let idle lanes steal profitable work from their tails."""

    def __init__(self, job, lanes, budget, estimated_cost):
        self.lock = Lock()
        self.hosts = [lane['host'] for lane in lanes]
        self.pending = [deque(lane['jobs']) for lane in lanes]
        self.concurrency = {host['ssh']: min(host['slots'], len(job['jobs'])) for host in self.hosts}
        now = time.monotonic()
        self.ready = [now if host['ssh'] == 'local' else
                      now + host['setup_seconds'] + transfer(host, job['shared_bytes'], 'up')
                      for host in self.hosts]
        self.queued = [sum(self.duration(host, shard) for shard in queue)
                       for host, queue in zip(self.hosts, self.pending)]
        self.headroom = None if budget is None else max(0, budget - estimated_cost)
        self.additional_cost = 0

    def duration(self, host, shard):
        return compute_seconds(host, shard) + overhead(host, shard, 'rolling', self.concurrency[host['ssh']])

    def extra_cost(self, donor, host, shard):
        if self.headroom is None or host['ssh'] in ('local', donor['ssh']):
            return 0
        return (self.duration(host, shard) * host['price_per_hour'] / 3600 +
                (shard['input_bytes'] * host['up_price_per_gb'] +
                 shard['output_bytes'] * host['down_price_per_gb']) / 1_000_000_000)

    def claim(self, index):
        with self.lock:
            now = time.monotonic()
            host = self.hosts[index]
            if self.pending[index]:
                shard = self.pending[index].popleft()
                self.queued[index] -= self.duration(host, shard)
            else:
                best = None
                for donor, queue in enumerate(self.pending):
                    if not queue:
                        continue
                    candidate = queue[-1]
                    source = self.hosts[donor]
                    duration = self.duration(host, candidate)
                    # Moving the tail leaves the donor's current job and earlier queue entries untouched.
                    gain = max(now, self.ready[donor]) + self.queued[donor] - (now + duration)
                    if gain <= 0 or (best and gain <= best[0]):
                        continue
                    cost = self.extra_cost(source, host, candidate)
                    if self.headroom is None or self.additional_cost + cost <= self.headroom:
                        best = (gain, donor, cost)
                if best is None:
                    return None
                _, donor, cost = best
                shard = self.pending[donor].pop()
                self.queued[donor] -= self.duration(self.hosts[donor], shard)
                self.additional_cost += cost
            self.ready[index] = now + self.duration(host, shard)
            return shard


def execute(root, job, selected, output, report, policy, sample_worker, reservations, *, config=None, first_check=False,
            planning=None):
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

    local, hosts, budget, saving, dynamic = policy
    dispatch_profile = default_profile(config)

    def still_enabled(name):
        return name == 'local' or dispatch_profile is None or name in active_worker_names(dispatch_profile)

    planning = planning or {}
    trial_aliases = planning.get('trial_aliases', ())
    probe_hosts_for_trial = [host for host in hosts if host['ssh'] in trial_aliases]
    cancel_trial, stop_probe, first_dispatched = Event(), Event(), Event()
    trial_lock = Lock()
    trial_started, trial_finished = {}, set()
    switch = {}

    def assess_trial():
        first_dispatched.wait()
        if stop_probe.is_set():
            return
        try:
            started = time.monotonic()
            observation = planning.get('observation')
            reused = observation_is_fresh(observation)
            inspection = (deepcopy(observation['inspection']) if reused else
                          probe_hosts(local, probe_hosts_for_trial, include_local=False, stop=stop_probe,
                                      timeout=planning.get('probe_timeout')))
            probe_time = time.monotonic() - started
            if stop_probe.is_set():
                return
            report.update(probe=inspection, remote_probe_seconds=round(probe_time, 3))
            if reused:
                report['remote_probe_reused'] = True
            try:
                notice = check_availability(config, first_check=first_check,
                                            observations=inspection['machines'], wait=False)['notice']
                if notice:
                    report['notice'] = notice
            except (OSError, ValueError, TypeError, KeyError):
                pass
            with trial_lock, admission(True, wait=False):
                if stop_probe.is_set():
                    return
                pending = [shard for shard in job['jobs'] if shard['id'] not in trial_finished]
                if not pending:
                    return
                batch = {**job, 'jobs': pending}
                now = time.monotonic()
                remaining = max(sum(max(0, shard['local_seconds'] - (now - trial_started.get(shard['id'], now)))
                                    for shard in lane['jobs'] if shard['id'] not in trial_finished)
                                for lane in selected['lanes'])
                available = [host for host in available_workers(probe_hosts_for_trial, inspection, batch, prune=True)
                             if still_enabled(host['ssh'])]
                alternative = plan(batch, selected['lanes'][0]['host'], available, budget, saving, dynamic)[0]
                if alternative['mode'] == 'local' or alternative['estimated_seconds'] >= remaining * (1 - saving):
                    return
                with ExitStack() as pending_reservations:
                    reserve(alternative, pending_reservations)
                    reservations.enter_context(pending_reservations.pop_all())
                switch.update(route=alternative, local_remaining_seconds=round(remaining, 3))
                cancel_trial.set()
        except (OSError, ValueError, TypeError, KeyError) as error:
            log(f'Background compute assessment ended: {type(error).__name__}')

    def execute_round(batch, route, *, trial=False):
        groups = {}
        for index, lane in enumerate(route['lanes']):
            groups.setdefault(lane['host']['ssh'], []).append((index, lane))
        rolling = route['dispatch'] == 'dynamic'
        dispatcher = RollingDispatch(batch, route['lanes'], budget, route['estimated_cost']) if rolling else None

        def run_group(entries):
            lanes = [lane for _, lane in entries]
            host = lanes[0]['host']
            name = host['ssh']
            withdrawn = {'host': name, 'stage': 'dispatch', 'failure_kind': 'worker_withdrawn',
                         'error': 'SSH worker was disabled or removed from the local profile'}
            if not still_enabled(name):
                return [], [withdrawn], []
            shards = [shard for lane in lanes for shard in lane['jobs']]
            unavailable = Event()
            removed = Event()
            retain = Event()
            with ExitStack() as stack:
                try:
                    if name == 'local':
                        local = Path(stack.enter_context(tempfile.TemporaryDirectory()))
                        remote = None
                    else:
                        local = None
                        log(f'[{name}] staging {len(shards)} job(s)')
                        options = {}
                        if report.get('remote_probe_reused') and not replans:
                            options['recheck'] = tuple(lane['reservation'] for lane in lanes)
                        remote = prepare_remote(host, root, batch, batch['jobs'] if rolling else shards,
                                                route['transfer'], stack, retain, **options)
                except STAGING_ERRORS as error:
                    stage = error.stage if isinstance(error, StagingFailure) else 'setup'
                    kind = error.kind if isinstance(error, StagingFailure) else failure_kind(error)
                    log(f'[{name}] {stage} failed: {error}')
                    failure = {'host': name, 'stage': stage, 'failure_kind': kind, 'error': str(error)}
                    return [], [failure], []

                def run_lane(entry):
                    index, lane = entry
                    statuses = []
                    fixed = iter(lane['jobs'])
                    while not unavailable.is_set():
                        if trial and cancel_trial.is_set():
                            break
                        shard = dispatcher.claim(index) if rolling else next(fixed, None)
                        if shard is None:
                            break
                        if not still_enabled(name):
                            removed.set()
                            unavailable.set()
                            break
                        options = {}
                        if trial:
                            with trial_lock:
                                trial_started[shard['id']] = time.monotonic()
                            first_dispatched.set()
                            options['cancel'] = cancel_trial
                        status = run_shard(host, root, batch['shared'], shard, route['transfer'],
                                           remote, local, results, lane.get('reservation'), **options)
                        if trial:
                            if status['state'] == 'canceled':
                                statuses.append(status)
                                break
                            with trial_lock:
                                trial_finished.add(shard['id'])
                        if 'remote_workspace' in status:
                            retain.set()
                        if remote and (status['state'] in ('unknown', 'not_started') or
                                       (status['state'] == 'result_unavailable' and
                                        status['failure_kind'] in ('timeout', 'ssh_unavailable'))):
                            unavailable.set()
                        if status['state'] != 'not_started':
                            save_status(status)
                        statuses.append(status)
                    return statuses

                with ThreadPoolExecutor(max_workers=len(lanes)) as pool:
                    statuses = [status for lane in pool.map(run_lane, entries) for status in lane]
                failures = [status for status in statuses if status['state'] == 'not_started' or
                            (unavailable.is_set() and status['state'] in ('unknown', 'result_unavailable'))]
                if removed.is_set():
                    failures.append(withdrawn)
                return [status for status in statuses if status['state'] not in ('not_started', 'canceled')], failures, [
                    status['id'] for status in statuses if status['state'] == 'canceled']

        with ThreadPoolExecutor(max_workers=len(groups)) as pool:
            rounds = [pool.submit(run_group, entries) for entries in groups.values()]
            outcomes = [future.result() for future in as_completed(rounds)]
        return outcomes, dispatcher.additional_cost if dispatcher else 0

    remaining_hosts = hosts
    statuses, replans = {}, []
    batch, route = job, selected
    if probe_hosts_for_trial:
        assessment = Thread(target=assess_trial)
        assessment.start()
        try:
            outcomes, _ = execute_round(batch, route, trial=True)
        finally:
            stop_probe.set()
            first_dispatched.set()
            assessment.join()
        for finished, _, _ in outcomes:
            statuses.update((status['id'], status) for status in finished)
        if switch and len(statuses) < len(job['jobs']):
            route = switch.pop('route')
            route['lanes'] = [{**lane, 'jobs': pending} for lane in route['lanes']
                              if (pending := [shard for shard in lane['jobs'] if shard['id'] not in statuses])]
            names = {lane['host']['ssh'] for lane in route['lanes']}
            route['mode'] = ('split' if len(names) > 1 else 'remote') if names - {'local'} else 'local'
            if route['mode'] == 'local':
                route.update(transfer='none', dispatch='fixed')
            batch = {**job, 'jobs': [shard for shard in job['jobs'] if shard['id'] not in statuses]}
            switch.update(selected=public(route), canceled=sorted(name for _, _, canceled in outcomes for name in canceled))
            log('Switch: ' + json.dumps(switch, ensure_ascii=False))
        else:
            switch = {}
            reservations.close()
    while len(statuses) < len(job['jobs']):
        failures = []
        try:
            outcomes, additional_cost = execute_round(batch, route)
            for finished, errors, _ in outcomes:
                statuses.update((status['id'], status) for status in finished)
                failures.extend(errors)
        finally:
            reservations.close()
        pending = [shard for shard in job['jobs'] if shard['id'] not in statuses]
        if not pending:
            break
        failed_hosts = {failure['host'] for failure in failures}
        remaining_hosts = [host for host in remaining_hosts if host['ssh'] not in failed_hosts
                           and still_enabled(host['ssh'])]
        if budget is not None:
            budget = max(0, budget - route['estimated_cost'] - additional_cost)
        batch = {**job, 'jobs': pending}
        retry = {'failures': failures, 'jobs': [shard['id'] for shard in pending]}
        replans.append(retry)
        try:
            if sample_worker:
                raise ValueError('Pinned sample requires the original SSH worker')
            if not failed_hosts or 'local' in failed_hosts:
                raise ValueError('No safe route for work that has not started')
            inspection = probe_hosts(local, remaining_hosts, include_local=False) if remaining_hosts else None
            with admission(bool(remaining_hosts)):
                available = available_workers(remaining_hosts, inspection, batch, prune=True) if inspection else []
                if inspection:
                    retry['probe'] = inspection
                route = plan(batch, local_for_job(local, batch)[0], available, budget, saving, dynamic)[0]
                reserve(route, reservations)
            retry['selected'] = public(route)
            log('Replan: ' + json.dumps(retry['selected'], ensure_ascii=False))
        except ValueError as error:
            retry['error'] = str(error)
            for shard in pending:
                status = {'id': shard['id'], 'host': None, 'exit_code': None,
                          'state': 'not_started', 'error': str(error)}
                statuses[shard['id']] = save_status(status)
            break

    finished = [statuses[key] for key in sorted(statuses)]
    summary = {'directory': str(results), 'elapsed_seconds': round(time.monotonic() - start, 3),
               'selected': public(selected), 'jobs': finished, 'replans': replans}
    summary['planning_seconds'] = report['planning_seconds']
    summary['total_seconds'] = round(summary['planning_seconds'] + summary['elapsed_seconds'], 3)
    if switch:
        summary['switch'] = switch
    for key in ('probe', 'notice', 'background_evaluation', 'remote_probe_seconds', 'remote_probe_reused'):
        if key in report:
            summary[key] = report[key]
    (results / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return int(any(item['state'] != 'succeeded' for item in finished))


def probe_candidates(job, local, hosts, budget, saving, dynamic, worker, local_route):
    required = set(job['requires'])
    eligible = [host for host in hosts if required <= set(host['tags']) and (worker is None or host['ssh'] == worker)]
    if not eligible or worker or local_route is None:
        return eligible, None
    if any(not shard['local_seconds'] for shard in job['jobs']):
        return [], None
    # Use registered transfer rates and capacity ceilings, before incurring a live probe.
    forecast = [{**host, 'slots': host.get('slots') or min(128, len(job['jobs']))} for host in eligible]
    best = plan(job, local, forecast, budget, saving, dynamic,
                probe_seconds=min(host['transfer_seconds'] for host in eligible))[0]
    if best['mode'] == 'local':
        return [], None
    baseline = local_route['estimated_seconds']
    benefit = baseline * (1 - saving) - best['estimated_seconds']
    # Limit the time lost on an offline worker, even when the optimistic cloud estimate is very fast.
    return eligible, min(benefit, baseline / 4)


def observation_is_fresh(observation):
    return observation is not None and 0 <= time.monotonic() - observation['measured_at'] <= PROBE_MAX_AGE_SECONDS


def build_plan(manifest, config=None, allow_cloud=False, sample_worker=None, job_ids=(), check_hosts=False, *,
               policy=None, reservations=None, first_check=False, start_local=False, planning=None, observation=None):
    started = time.monotonic()
    root, job = read_job(manifest)
    if job_ids:
        missing = set(job_ids) - {item['id'] for item in job['jobs']}
        if missing:
            raise ValueError(f'Unknown job IDs: {sorted(missing)}')
        job['jobs'] = [item for item in job['jobs'] if item['id'] in job_ids]
    policy = policy or read_profile(default_profile(config), allow_cloud)
    local, configured, budget, saving, dynamic = policy
    local, _, local_snapshot = local_for_job(local, job)
    local_route = (schedule(job, [local], 'rolling') if set(job['requires']) <= set(local['tags']) else None)
    hosts, probe_timeout = (probe_candidates(job, local, configured, budget, saving, dynamic, sample_worker, local_route)
                            if allow_cloud else ([], None))
    key = hashlib.sha256(json.dumps((job, policy, check_hosts, sample_worker, tuple(host['ssh'] for host in hosts)),
                                   sort_keys=True).encode()).hexdigest() if hosts and (planning is not None or observation) else None
    reuse = bool(key and observation_is_fresh(observation) and observation['key'] == key)
    background = bool(start_local and hosts and local_route and sample_worker is None and job.get('restart_safe'))
    if background and planning is not None:
        planning.update(trial_aliases=tuple(host['ssh'] for host in hosts), probe_timeout=probe_timeout)
    if background:
        hosts = []
    running = reservations is not None
    probe_start = time.monotonic()
    if reuse and not background:
        inspection = deepcopy(observation['inspection'])
    else:
        inspection = (probe_hosts(local, hosts, local_snapshot=None if check_hosts else local_snapshot,
                                  timeout=probe_timeout) if hosts or check_hosts else None)
    probe_seconds = (observation['seconds'] if reuse else time.monotonic() - probe_start) if hosts else 0
    if planning is not None:
        if reuse:
            planning['observation'] = observation
        elif hosts:
            planning['observation'] = {'key': key, 'measured_at': probe_start, 'seconds': probe_seconds,
                                       'inspection': deepcopy(inspection)}
    with admission(running and bool(hosts)):
        observations = inspection['machines'] if inspection else []
        if hosts:
            hosts = available_workers(hosts, inspection, job, prune=running)
        try:
            selected, candidates, baseline, estimated = plan(
                job, local, hosts, budget, saving, dynamic, worker=sample_worker, probe_seconds=probe_seconds)
        except ValueError as error:
            raise plan_error(error, inspection) from error
        if running:
            reserve(selected, reservations)
    baseline_seconds = baseline['estimated_seconds'] if baseline and estimated else None
    cloud_seconds = probe_seconds if selected['mode'] != 'local' else 0
    report = {'selected': public(selected), 'candidates': [public(item) for item in candidates],
              'estimates_complete': estimated, 'local_baseline_seconds': baseline_seconds,
              'remote_probe_seconds': round(probe_seconds, 3),
              'estimated_saving': (1 - (selected['estimated_seconds'] + cloud_seconds) / baseline_seconds
                                   if baseline_seconds else None)}
    if inspection:
        report['probe'] = inspection
    if reuse and not background:
        report['remote_probe_reused'] = True
    if hosts or (allow_cloud and not configured and (first_check or not local_route)) or (
            inspection and any(item['host'] != 'local' for item in observations)):
        # Reuse the full probe for availability notices, without a separate SSH check.
        try:
            availability = check_availability(config, first_check=first_check, observations=observations)
        except (OSError, ValueError, TypeError, KeyError):
            availability = {}
        if availability.get('notice'):
            report['notice'] = availability['notice']
    report['planning_seconds'] = round(time.monotonic() - started, 3)
    if background:
        report['background_evaluation'] = True
    return root, job, selected, report


def plan_error(error, inspection):
    unavailable = [f'{machine["host"]} ({machine["failure_kind"]})'
                   for machine in (inspection or {}).get('machines', [])
                   if machine['host'] != 'local' and not machine['reachable']]
    capped = [item['host'] for item in (inspection or {}).get('machines', [])
                   if item.get('capacity_state') == 'configured_limit']
    reserved = [item['host'] for item in (inspection or {}).get('machines', [])
                if item.get('capacity_state') == 'reserved_capacity']
    constrained = [item['host'] for item in (inspection or {}).get('machines', [])
                   if item.get('capacity_state') == 'resource_headroom']
    details = []
    if unavailable:
        details.append(f'Unavailable SSH workers: {", ".join(unavailable)}.')
    if capped:
        details.append(f'Concurrency limit reached: {", ".join(capped)}.')
    if reserved:
        details.append(f'Available capacity already reserved: {", ".join(reserved)}.')
    if constrained:
        details.append(f'Insufficient resource headroom: {", ".join(constrained)}.')
    return ValueError(' '.join([str(error), *details]))


def main():
    if sys.argv[1:2] == ['hosts']:
        if __package__:
            from .host_admin import main as hosts_main
        else:
            from host_admin import main as hosts_main
        try:
            return hosts_main(sys.argv[2:])
        except (ValueError, OSError, KeyError, TypeError) as error:
            log(f'cloud-compute-skill: {error}')
            return 2
    parser = argparse.ArgumentParser(prog='cloud-compute-skill', description=__doc__,
                                     epilog='Use hosts --help to discover and configure SSH workers.')
    parser.add_argument('mode', choices=('plan', 'run', 'probe', 'check'))
    parser.add_argument('manifest', type=Path, nargs='?')
    parser.add_argument('--config', type=Path, help='Worker profile in JSON')
    parser.add_argument('--sample-worker', help='Pin an explicitly approved sample to an SSH alias for calibration')
    parser.add_argument('--allow-cloud', action='store_true', help='Consider configured SSH workers for declared files')
    parser.add_argument('--check-hosts', action='store_true', help='Include a full local hardware probe in the report')
    parser.add_argument('--first-check', action='store_true', help='Show availability on the first task of this session')
    parser.add_argument('--remote', action='store_true', help='Include configured SSH hosts in probe mode')
    parser.add_argument('--job', action='append', default=[], help='Restrict execution to this job ID, repeatable')
    parser.add_argument('--output', type=Path, default=Path('.cloud-compute-results'))
    args = parser.parse_args()
    try:
        if args.mode == 'check':
            if args.manifest:
                parser.error('check does not take a manifest')
            print(json.dumps(check_availability(args.config, first_check=args.first_check), ensure_ascii=False))
            return 0
        if args.mode == 'probe':
            if args.manifest:
                parser.error('probe does not take a manifest')
            local, hosts, *_ = read_profile(default_profile(args.config), args.remote)
            print(json.dumps(probe_hosts(local, hosts), ensure_ascii=False, indent=2))
            return 0
        if not args.manifest:
            parser.error('plan and run require a manifest')
        started = time.monotonic()
        policy = read_profile(default_profile(args.config), args.allow_cloud)
        observation = None
        inherited_fd = os.environ.pop('CLOUD_COMPUTE_OBSERVATION_FD', None)
        if inherited_fd is not None:
            with os.fdopen(int(inherited_fd), encoding='utf-8') as handle:
                observation = json.load(handle)
        planning = {}
        with ExitStack() as reservations:
            root, job, selected, report = build_plan(
                args.manifest, args.config, args.allow_cloud, args.sample_worker, args.job, args.check_hosts,
                policy=policy, reservations=reservations if args.mode == 'run' else None, first_check=args.first_check,
                start_local=args.mode == 'run', planning=planning, observation=observation)
            if args.mode == 'run':
                log('Plan: ' + json.dumps(report['selected'], ensure_ascii=False))
                report['planning_seconds'] = round(time.monotonic() - started, 3)
                return execute(root, job, selected, args.output, report, policy, args.sample_worker, reservations,
                               config=args.config, first_check=args.first_check, planning=planning)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError, TypeError) as error:
        log(f'cloud-compute-skill: {error}')
        return 2


if __name__ == '__main__':
    sys.exit(main())
