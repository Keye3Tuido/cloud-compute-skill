#!/usr/bin/env python3
"""Plan and run independent, explicitly staged jobs on local or SSH workers."""

import argparse
from collections import Counter, deque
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
from threading import Condition, Event, Lock, Thread, Timer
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
PROBE_MAX_AGE_SECONDS = 5
LOCAL_RECHECK_FACTOR = 2  # Look at workers once running local shards take this many times longer than assumed.
STALE_PENDING_SECONDS = 60
LOCAL_REDECIDE_SECONDS = .5  # How often idle lanes and waiting workers look at the shared pool again.
AVAILABILITY_RECHECK_SECONDS = 30  # Longest wait before a worker that could not be used is probed again.
SPECULATE_MARGIN_SECONDS = 1  # A second copy of a running shard must finish at least this much sooner.
FASTEST_MAX_STATES = 4096
FASTEST_MAX_SHARDS = 32
NETWORK_SAMPLE_BYTES = 256 * 1024
NETWORK_SAMPLE_TIMEOUT_SECONDS = 4
NETWORK_HISTORY_SECONDS = 120
CALIBRATION_MAX_BYTES = 1024 * 1024
CALIBRATION_MAX_SECONDS = 10
def ssh_argv(host, command):
    return [*SSH, '--', host['ssh'], command]


THREAD_LIMIT_VARIABLES = ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS',
                          'VECLIB_MAXIMUM_THREADS', 'NUMEXPR_NUM_THREADS')
# Report, without using, interpreters that a non-interactive shell does not put on PATH.
ALTERNATE_PYTHONS = ('$HOME/miniconda3/bin/python3', '$HOME/anaconda3/bin/python3', '$HOME/miniforge3/bin/python3',
                     '/root/miniconda3/bin/python3', '/opt/conda/bin/python3', '/usr/local/miniconda3/bin/python3')
REQUIRE_PYTHON = ('command -v python3 >/dev/null || { for candidate in ' + ' '.join(f'"{path}"' for path in ALTERNATE_PYTHONS)
                  + '; do [ -x "$candidate" ] && printf "%s\\n" "$candidate"; done; exit 127; }')
GPU_TAGS = {'cuda', 'gpu', 'rocm'}
GPU_BACKENDS = {'cuda', 'metal'}
CUDA_ENV = ['CLOUD_COMPUTE_BACKEND=cuda', 'CLOUD_COMPUTE_CUDA_DEVICE=0']
CUDA_PATH = host_probe.CUDA_PATH
BACKEND_REPORT = '.cloud-compute-backend'
DOWNLOAD_PREFIX_MISMATCH = 73

# The worker times out the command even if the client loses its connection.
WORKER = '''
import json, os, signal, subprocess, sys, threading
with subprocess.Popen(json.loads(sys.argv[2]), stdin=subprocess.DEVNULL,
                      start_new_session=True) as child:
    if os.environ.pop('CLOUD_COMPUTE_CANCEL_ON_DISCONNECT', None):
        def watch_connection():
            os.read(0, 1)
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        threading.Thread(target=watch_connection, daemon=True).start()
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

RUN_STEPS = '''
import json, subprocess, sys
for index, command in enumerate(json.loads(sys.argv[1]), 1):
    try:
        status = subprocess.run(command, stdin=subprocess.DEVNULL).returncode
    except FileNotFoundError as error:
        print(f'Step {index}: {error}', file=sys.stderr, flush=True)
        sys.exit(127)
    except OSError as error:
        print(f'Step {index}: {error}', file=sys.stderr, flush=True)
        sys.exit(126)
    if status:
        print(f'Step {index} failed with exit status {status}', file=sys.stderr, flush=True)
        sys.exit(128 - status if status < 0 else status)
'''

CALIBRATION_WORKER = """
# CLOUD_COMPUTE_CALIBRATION
import subprocess, sys, time
started = time.monotonic()
subprocess.run([sys.executable, '-c', *sys.argv[1:]], check=True,
               stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
print(time.monotonic() - started)
"""

PACK_OUTPUT = '''
# CLOUD_COMPUTE_PACK_OUTPUT
import hashlib, json, pathlib, sys, tarfile

class Output:
    remaining = int(sys.argv[2])
    digest = hashlib.sha256()
    rejected = False

    def write(self, data):
        if self.rejected:
            return len(data)
        skip = min(self.remaining, len(data))
        if skip:
            self.digest.update(data[:skip])
            self.remaining -= skip
            if not self.remaining and self.digest.hexdigest() != sys.argv[3]:
                self.rejected = True
                print('Remote output changed during transfer', file=sys.stderr)
                sys.exit(int(sys.argv[4]))
        sys.stdout.buffer.write(data[skip:])
        return len(data)

output = Output()
with tarfile.open(fileobj=output, mode='w|') as archive:
    for name in json.loads(sys.argv[1]):
        path = pathlib.Path(name)
        if not path.is_file() or any(p.is_symlink() for p in [path, *path.parents]):
            sys.exit('Missing or unsafe output: ' + name)
        archive.add(path, arcname=name, recursive=False)
if output.remaining:
    print('Remote output is shorter than the confirmed prefix', file=sys.stderr)
    sys.exit(int(sys.argv[4]))
'''

RECEIVE_UPLOAD = '''
# CLOUD_COMPUTE_RESUMABLE_UPLOAD
import fcntl, hashlib, pathlib, shutil, subprocess, sys

name, action, length, digest, extract = sys.argv[1:]
archive = pathlib.Path(name + '.part')
done = pathlib.Path(name + '.done')
with open(name + '.lock', 'ab') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    if action == 'size':
        print(int(length) if done.exists() else (archive.stat().st_size if archive.exists() else 0))
    elif not done.exists():
        with archive.open('a+b') as data:
            if data.tell() != int(action):
                sys.exit('Upload prefix has an unexpected length')
            shutil.copyfileobj(sys.stdin.buffer, data, length=1024 * 1024)
            if data.tell() != int(length):
                sys.exit('Incomplete upload')
            data.seek(0)
            checksum = hashlib.sha256()
            for block in iter(lambda: data.read(1024 * 1024), b''):
                checksum.update(block)
            if checksum.hexdigest() != digest:
                sys.exit('Upload checksum mismatch')
            data.seek(0)
            subprocess.run(['sh', '-c', extract], stdin=data, check=True)
        done.touch()
        archive.unlink()
'''

REMOTE_SUPERVISOR = '''
import fcntl, json, pathlib, subprocess, sys

directory = pathlib.Path(sys.argv[1])
receipt = directory / 'exit'
started = directory / 'started'
with (directory / 'launch.lock').open('ab') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    if started.exists() or receipt.exists():
        sys.exit(0)
    with (directory / 'log').open('wb') as output:
        # Only the detached supervisor commits to running the command.
        started.touch()
        try:
            status = subprocess.call(json.loads(sys.argv[2]), stdin=subprocess.DEVNULL,
                                     stdout=output, stderr=output)
        except OSError as error:
            output.write((str(error) + '\\n').encode())
            status = 126
    temporary = receipt.with_suffix('.tmp')
    temporary.write_text(str(128 - status if status < 0 else status))
    temporary.replace(receipt)
'''

WATCH_REMOTE = '''
import json, pathlib, subprocess, sys, time

token, supervisor, argv = sys.argv[1:]
# Keep receipts out of the script's working directory and bind each launch to its token.
directory = pathlib.Path('..') / ('.run-' + token)
result = directory / 'exit'
log = directory / 'log'
directory.mkdir(mode=0o700, exist_ok=True)
if not (directory / 'started').exists() and not result.exists():
    command = ['sh', '-c', 'cp -R ../../base/. . && exec "$@"', 'sh', *json.loads(argv)]
    subprocess.Popen([sys.executable, '-c', supervisor, str(directory), json.dumps(command)],
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     start_new_session=True)

while not log.exists():
    time.sleep(.05)
with log.open('rb') as output:
    while True:
        finished = result.is_file()
        while True:
            block = output.read(64 * 1024)
            if not block:
                break
            sys.stdout.buffer.write(block)
        sys.stdout.buffer.flush()
        if finished:
            break
        time.sleep(.08)
print('\\n' + token + ':' + result.read_text(), flush=True)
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


def task_stages(shards):
    """Group declared independent steps and reject invalid dependency graphs."""
    remaining = {shard['id']: len(shard['depends_on']) for shard in shards}
    dependents = {name: [] for name in remaining}
    index = {shard['id']: order for order, shard in enumerate(shards)}
    for shard in shards:
        for parent in shard['depends_on']:
            dependents[parent].append(shard['id'])
    ready = [name for name, count in remaining.items() if not count]
    stages = []
    while ready:
        stages.append([shards[index[name]] for name in ready])
        next_ready = []
        for name in ready:
            for dependent in dependents[name]:
                remaining[dependent] -= 1
                if remaining[dependent] == 0:
                    next_ready.append(dependent)
        ready = sorted(next_ready, key=index.__getitem__)
    blocked = [name for name, count in remaining.items() if count]
    if blocked:
        raise ValueError(f'Dependency cycle involving: {", ".join(blocked)}')
    return stages


def task_structure(stages):
    finish = {}
    for stage in stages:
        for shard in stage:
            finish[shard['id']] = shard['local_seconds'] + max(
                (finish[name] for name in shard['depends_on']), default=0)
    return {'kind': 'dependent' if len(stages) > 1 else 'independent' if len(stages[0]) > 1 else 'single',
            'stages': [[shard['id'] for shard in stage] for stage in stages],
            'maximum_stage_width': max(map(len, stages)),
            'local_critical_path_seconds': (max(finish.values()) if
                all(shard['local_seconds'] > 0 for stage in stages for shard in stage) else None)}


def read_job(manifest):
    root = manifest.resolve().parent
    job = json.loads(manifest.read_text())
    # Older versions used this name for internal execution state. Never accept it from a manifest.
    job.pop('_probe_hosts', None)
    job.pop('_stages', None)
    shared = paths(job.get('shared', []), 'shared')
    job['shared'] = shared
    job['shared_bytes'] = file_bytes(root, shared)
    job['requires'] = strings(job.get('requires', []), 'requires')
    if job.get('backend') not in (None, 'auto'):
        raise ValueError('backend must be auto when supplied')
    gpu_backends = job.get('gpu_backends', ['cuda'])
    if (not isinstance(gpu_backends, list) or not set(gpu_backends) <= GPU_BACKENDS
            or len(set(gpu_backends)) != len(gpu_backends)):
        raise ValueError('gpu_backends must list cuda and/or metal')
    job['gpu_backends'] = gpu_backends
    if job.get('optimize', 'balanced') not in ('balanced', 'fastest'):
        raise ValueError('optimize must be balanced or fastest')
    if type(job.get('restart_safe', False)) is not bool:
        raise ValueError('restart_safe must be true or false')
    defaults = {'cpu_cores': 1, 'memory_mib': 1024, 'gpu_memory_mib': 4096, 'gpu_percent': 50}

    def demand(resources, label):
        if not isinstance(resources, dict) or resources.keys() - defaults.keys():
            raise ValueError(f'{label} must contain only cpu_cores, memory_mib, gpu_memory_mib or gpu_percent')
        return {key: number(value, f'{label}.{key}', 1) for key, value in resources.items()}

    declared = demand(job.get('resources', {}), 'resources')
    if isinstance(job.get('jobs'), list):
        # Capacity is planned per job. A shard's own demand counts as the job's when it is larger.
        for shard in job['jobs']:
            if isinstance(shard, dict) and 'resources' in shard:
                for key, value in demand(shard.pop('resources'), 'job resources').items():
                    declared[key] = max(declared.get(key, value), value)
    job['resources'] = {key: declared.get(key, default) for key, default in defaults.items()}
    if job['resources']['gpu_percent'] > 100:
        raise ValueError('resources.gpu_percent must be <= 100')
    seen = set()
    if not isinstance(job.get('jobs'), list) or not job['jobs']:
        raise ValueError('jobs must contain at least one job')
    for shard in job['jobs']:
        shard.pop('_input_sources', None)
        shard.pop('report_backend', None)
        if shard.get('backend') is not None and (job.get('backend') != 'auto' or
                shard['backend'] != 'cpu' or 'cuda' in job['requires']):
            raise ValueError('A job step may select backend=cpu only in an automatic backend manifest without requires=cuda')
        name = shard['id']
        if not isinstance(name, str) or not ID.fullmatch(name) or name in seen or name == 'summary.json':
            raise ValueError(f'Invalid or duplicate job id: {name}')
        seen.add(name)
        if 'steps' in shard:
            if 'argv' in shard or not isinstance(shard['steps'], list) or not shard['steps']:
                raise ValueError(f'steps requires a nonempty list of commands and replaces argv: {name}')
            for step in shard['steps']:
                if not strings(step, 'steps command') or not step[0]:
                    raise ValueError(f'steps contains an empty command: {name}')
        elif not strings(shard.get('argv'), 'argv') or not shard['argv'][0]:
            raise ValueError(f'argv is empty: {name}')
        shard['inputs'] = paths(shard.get('inputs', []), 'inputs')
        paths(shared + shard['inputs'], 'combined inputs')
        shard['input_bytes'] = file_bytes(root, shard['inputs'])
        shard['outputs'] = paths(shard.get('outputs', []), 'outputs')
        shard['depends_on'] = list(dict.fromkeys(strings(shard.get('depends_on', []), 'depends_on')))
        imported = shard.get('from_jobs', {})
        if not isinstance(imported, dict) or any(
                not isinstance(ref, list) or len(ref) != 2 or not all(isinstance(item, str) for item in ref)
                for ref in imported.values()):
            raise ValueError('from_jobs maps input paths to [job_id, output_path]')
        paths(shared + shard['inputs'] + list(imported), 'combined inputs')
        shard['from_jobs'] = imported
        if job.get('backend') == 'auto':
            paths([*shared, *shard['inputs'], *imported, BACKEND_REPORT], 'backend report inputs')
            shard['outputs'] = paths([*shard['outputs'], BACKEND_REPORT], 'backend report outputs')
            shard['report_backend'] = True
        shard['local_seconds'] = number(shard.get('local_seconds', 0), 'local_seconds')
        if 'cuda_local_seconds' in shard:
            shard['cuda_local_seconds'] = number(shard['cuda_local_seconds'], 'cuda_local_seconds', .000001)
        for field in ('worker_seconds', 'cuda_worker_seconds'):
            measured = shard.get(field, {})
            if not isinstance(measured, dict) or any(not ID.fullmatch(alias) or alias == 'local' for alias in measured):
                raise ValueError(f'{field} must map SSH aliases to estimated command seconds')
            shard[field] = {alias: number(seconds, f'{field}.{alias}', .000001)
                            for alias, seconds in measured.items()}
        shard['output_bytes'] = number(shard.get('output_mb', 0), 'output_mb') * 1_000_000
        if shard['outputs'] and 'output_mb' not in shard:
            # Small text results can use this default. Large artifacts need an estimate.
            shard['output_bytes'] = 1_000_000
        shard['timeout_seconds'] = number(shard.get('timeout_seconds', max(1800, 2 * shard['local_seconds'])), 'timeout_seconds', 1)
    by_id = {shard['id']: shard for shard in job['jobs']}
    for shard in job['jobs']:
        for parent, output in shard['from_jobs'].values():
            if parent not in by_id or output not in by_id[parent]['outputs'] or output == BACKEND_REPORT:
                raise ValueError(f'Undeclared producer output: {parent}/{output}')
            if parent not in shard['depends_on']:
                shard['depends_on'].append(parent)
        if set(shard['depends_on']) - by_id.keys():
            raise ValueError(f'Unknown dependency for: {shard["id"]}')
    task_stages(job['jobs'])
    if 'calibration' in job:
        sample = job['calibration']
        if not isinstance(sample, dict) or sample.keys() - {'argv', 'inputs', 'local_seconds', 'timeout_seconds'}:
            raise ValueError('calibration must contain only argv, inputs, local_seconds and timeout_seconds')
        if job.get('optimize') != 'fastest' or not job.get('restart_safe'):
            raise ValueError('calibration requires optimize=fastest and restart_safe=true')
        if not strings(sample.get('argv'), 'calibration.argv') or not sample['argv'][0]:
            raise ValueError('calibration.argv is empty')
        sample['inputs'] = paths(sample.get('inputs', []), 'calibration.inputs')
        paths(shared + sample['inputs'], 'calibration combined inputs')
        sample['bytes'] = job['shared_bytes'] + file_bytes(root, sample['inputs'])
        if sample['bytes'] > CALIBRATION_MAX_BYTES:
            raise ValueError('calibration input, including shared files, must fit in 1 MiB')
        sample['local_seconds'] = number(sample.get('local_seconds'), 'calibration.local_seconds', .000001)
        sample['timeout_seconds'] = number(sample.get('timeout_seconds'), 'calibration.timeout_seconds', 1)
        if sample['timeout_seconds'] > CALIBRATION_MAX_SECONDS:
            raise ValueError('calibration.timeout_seconds must be at most 10')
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
    recorded = recorded_speeds()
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
        measured = recorded.get(name, {})
        host['measured'] = {kind: number(measured[kind], kind, 0.000001)
                            for kind in SPEED_CLASSES if kind in measured}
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


SPEED_CLASSES = ('cpu', 'cuda')


def shard_class(shard):
    """Work class of one shard: explicitly CPU-only work is judged separately from GPU-capable work."""
    return 'cpu' if shard.get('backend') == 'cpu' else 'cuda'


def recorded_speeds():
    """Per-worker measured seconds per declared local second, by work class, from finished shards."""
    try:
        data = json.loads((state_path() / 'speeds.json').read_text())
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def record_speed(name, kind, ratio, *, alpha=.5):
    """Merge one real result into that worker's measured speed for `kind`, keeping the latest half."""
    if name == 'local' or not (0 < ratio < 1_000_000):
        return
    folder = state_path()
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (folder / 'speeds.lock').open('ab') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        data = recorded_speeds()
        entry = data.setdefault(name, {})
        previous = entry.get(kind)
        entry[kind] = round(ratio if previous is None else previous * (1 - alpha) + ratio * alpha, 6)
        entry['updated'] = round(time.time(), 3)
        pending = folder / 'speeds.tmp'
        pending.write_text(json.dumps(data, indent=2, sort_keys=True) + '\n', encoding='utf-8')
        pending.replace(folder / 'speeds.json')


def speed_measured(host, shard):
    """True when this host's speed for the shard's work class comes from a measurement, not a guess."""
    if host['ssh'] == 'local' or host['ssh'] in shard.get('worker_seconds', {}):
        return True
    return shard_class(shard) in (host.get('measured') or {})


def compute_seconds(host, job):
    """Seconds this host should need. A measured value always beats a declared one."""
    calibrated = job.get('worker_seconds', {}).get(host['ssh'])
    if calibrated is not None:
        return calibrated
    ratio = (host.get('measured') or {}).get(shard_class(job))
    if ratio is not None:
        return job['local_seconds'] * ratio
    return job['local_seconds'] / host['speedup']


def command_fits(host, shard):
    return compute_seconds(host, shard) < shard['timeout_seconds']


def overhead(host, shard, mode, concurrency):
    if host['ssh'] == 'local':
        return 0
    download = transfer(host, shard['output_bytes'], 'down', concurrency) if shard['outputs'] else 0
    upload = transfer(host, shard['input_bytes'], 'up', concurrency) if shard['inputs'] and mode == 'rolling' else 0
    return max(host['transfer_seconds'], host.get('ssh_seconds', 0)) + upload + download


def shard_transfers_fit(host, shard, mode, concurrency):
    if host['ssh'] == 'local':
        return True
    limit = host['operation_timeout']
    return (not shard['inputs'] or mode == 'bulk' or
            transfer(host, shard['input_bytes'], 'up', concurrency) < limit) and (
            not shard['outputs'] or transfer(host, shard['output_bytes'], 'down', concurrency) < limit)


def transfer_slot_limit(job, host, mode):
    ceiling = min(host['slots'], len(job['jobs']))
    if host['ssh'] == 'local' or ceiling <= 1:
        return ceiling
    # Shards impossible even in isolation may still run on a different host.
    eligible = [shard for shard in job['jobs'] if command_fits(host, shard)
                and shard_transfers_fit(host, shard, mode, 1)]
    largest = {'inputs': mode == 'rolling' and any(shard['inputs'] for shard in eligible),
               'outputs': any(shard['outputs'] for shard in eligible),
               'input_bytes': max((shard['input_bytes'] for shard in eligible if shard['inputs']), default=0),
               'output_bytes': max((shard['output_bytes'] for shard in eligible if shard['outputs']), default=0)}
    low, high = 1, ceiling
    while low < high:
        middle = (low + high + 1) // 2
        if shard_transfers_fit(host, largest, mode, middle):
            low = middle
        else:
            high = middle - 1
    return low


def transfer_layouts(job, hosts, modes):
    for mode in modes:
        yield hosts, mode
        limits = [transfer_slot_limit(job, host, mode) for host in hosts]
        # Keep full concurrency as a candidate, especially when shards differ in size.
        full = [min(host['slots'], len(job['jobs'])) for host in hosts]
        if limits != full:
            yield [{**host, 'slots': limit} for host, limit in zip(hosts, limits)], mode
        # Seed the bounded search with a full-bandwidth route as well as full concurrency.
        if any(shard['output_bytes'] or (mode == 'rolling' and shard['input_bytes']) for shard in job['jobs']):
            serial = [1 if host['ssh'] != 'local' else limit for host, limit in zip(hosts, full)]
            if serial != full and serial != limits:
                yield [{**host, 'slots': limit} for host, limit in zip(hosts, serial)], mode


def worker_startup(host, job):
    if host['ssh'] == 'local':
        return 0
    return host['setup_seconds'] + (transfer(host, job['shared_bytes'], 'up') if job['shared'] else 0)


def schedule_layout(job, hosts):
    lanes = [{'host': host, 'jobs': [], 'work': 0} for host in hosts
             for _ in range(min(host['slots'], len(job['jobs'])))]
    concurrency = {host['ssh']: min(host['slots'], len(job['jobs'])) for host in hosts}
    initial = {host['ssh']: worker_startup(host, job) for host in hosts}
    return lanes, concurrency, initial


def bulk_upload_overhead(host, job, input_bytes):
    """Increment over the shared upload already counted in the startup cost."""
    if not input_bytes:
        return 0
    shared = transfer(host, job['shared_bytes'], 'up') if job['shared'] else 0
    return transfer(host, job['shared_bytes'] + input_bytes, 'up') - shared


def schedule(job, hosts, mode):
    lanes, concurrency, initial = schedule_layout(job, hosts)
    staged = {host['ssh']: 0 for host in hosts}
    for shard in sorted(job['jobs'], key=lambda shard: -shard['local_seconds']):
        def finish(lane):
            host = lane['host']
            name = host['ssh']
            bulk = 0
            if name != 'local' and mode == 'bulk':
                bulk = bulk_upload_overhead(host, job, staged[name] + shard['input_bytes'])
            return initial[name] + bulk + lane['work'] + compute_seconds(host, shard) + overhead(host, shard, mode, concurrency[name])

        lane = min((lane for lane in lanes if command_fits(lane['host'], shard) and
                    shard_transfers_fit(lane['host'], shard, mode, concurrency[lane['host']['ssh']]) and
                    (shard_class(shard) != 'cpu' or speed_measured(lane['host'], shard))),
                   key=finish, default=None)
        if lane is None:
            return None
        shard_host = lane['host']
        lane['jobs'].append(shard)
        lane['work'] += compute_seconds(shard_host, shard) + overhead(shard_host, shard, mode, concurrency[shard_host['ssh']])
        staged[shard_host['ssh']] += shard['input_bytes']
    return summarize_schedule(job, hosts, mode, lanes, initial, staged)


def summarize_schedule(job, hosts, mode, lanes, initial, staged):
    lanes = [lane for lane in lanes if lane['jobs']]
    concurrency = Counter(lane['host']['ssh'] for lane in lanes)
    end = {}
    result_bytes = dict.fromkeys(initial, 0)
    for lane in lanes:
        host = lane['host']
        name = host['ssh']
        bulk = bulk_upload_overhead(host, job, staged[name]) if name != 'local' and mode == 'bulk' else 0
        work = sum(compute_seconds(host, shard) + overhead(host, shard, mode, concurrency[name])
                   for shard in lane['jobs'])
        end[name] = max(end.get(name, 0), initial[name] + bulk + work)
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

            within_timeouts &= (not (job['shared'] or (mode == 'bulk' and any(s['inputs'] for s in assigned)))
                                or transfer(host, upload_bytes, 'up') < limit) and all(
                                    shard_transfers_fit(host, shard, mode, concurrency[name]) for shard in assigned)
            if dispatch == 'dynamic':
                dynamic_safe &= all(shard_transfers_fit(host, shard, mode, concurrency[name]) for shard in job['jobs'])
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


def modeled_seconds(option, probe_seconds):
    return option['estimated_seconds'] + (probe_seconds if option['mode'] != 'local' else 0)


def fastest_schedule(job, hosts, modes, incumbent, within_budget, probe_seconds):
    """Bounded search of fixed assignments using the existing transfer and capacity model."""
    shards = sorted(job['jobs'], key=lambda shard: -shard['local_seconds'])
    best_seconds = modeled_seconds(incumbent, probe_seconds) if incumbent else math.inf
    lower_bound = math.inf
    all_modes_proven = True
    for mode in modes:
        lanes, concurrency, initial = schedule_layout(job, hosts)
        host_lanes = {}
        for lane in lanes:
            host_lanes.setdefault(lane['host']['ssh'], []).append(lane)
        states_left = FASTEST_MAX_STATES
        staged = dict.fromkeys(host_lanes, 0)
        # One transfer at a time gives a lower bound until the used lanes are known.
        choices = [[(host['ssh'], compute_seconds(host, shard) + overhead(host, shard, mode, 1))
                    for host in hosts if concurrency[host['ssh']] and command_fits(host, shard)
                    and shard_transfers_fit(host, shard, mode, 1)]
                   for shard in shards]
        if any(not options for options in choices):
            continue
        minimum_work = sum(min(duration for _, duration in options) for options in choices)
        startup = {name: initial[name] + (0 if name == 'local' else probe_seconds) for name in host_lanes}
        critical_path = max(min(startup[name] + duration for name, duration in options) for options in choices)
        bound = max(critical_path, minimum_work / len(lanes))
        lower_bound = min(lower_bound, bound)
        if bound >= best_seconds:
            continue
        if len(shards) > FASTEST_MAX_SHARDS:
            all_modes_proven = False
            continue

        def visit(depth):
            nonlocal incumbent, best_seconds, states_left
            if states_left == 0:
                return False
            states_left -= 1
            if depth == len(shards):
                route = summarize_schedule(job, hosts, mode, lanes, initial, staged)
                seconds = modeled_seconds(route, probe_seconds)
                if seconds < best_seconds and route['within_timeouts'] and within_budget(route):
                    # summarize_schedule refers to the working lanes. Snapshot only improvements.
                    incumbent = {**route, 'dispatch': 'fixed', 'lanes': [
                        {**lane, 'jobs': list(lane['jobs'])} for lane in route['lanes']]}
                    best_seconds = seconds
                return True
            shard = shards[depth]
            assignments = []
            for name, duration in choices[depth]:
                total_input = staged[name] + shard['input_bytes']
                setup = startup[name]
                if name != 'local' and mode == 'bulk':
                    setup += bulk_upload_overhead(host_lanes[name][0]['host'], job, total_input)
                equivalent_lanes = set()
                for lane in host_lanes[name]:
                    finish = setup + lane['work'] + duration
                    if finish >= best_seconds:
                        continue
                    # The same optimistic duration can hide different bandwidth needs.
                    jobs = lane['jobs']
                    signature = (bool(jobs), lane['work'])
                    if name != 'local':
                        signature += (sum(s['input_bytes'] for s in jobs) if mode == 'rolling' else 0,
                                      sum(s['output_bytes'] for s in jobs))
                    if signature in equivalent_lanes:
                        continue
                    equivalent_lanes.add(signature)
                    assignments.append((finish, name, duration, lane))
            for finish, name, duration, lane in sorted(assignments, key=lambda assignment: assignment[0]):
                if finish >= best_seconds:
                    break
                previous = lane['work']
                previous_input = staged[name]
                staged[name] += shard['input_bytes']
                lane['work'] += duration
                lane['jobs'].append(shard)
                complete = visit(depth + 1)
                lane['jobs'].pop()
                lane['work'] = previous
                staged[name] = previous_input
                if not complete:
                    return False
            return True

        if not visit(0):
            all_modes_proven = False
    if incumbent is None:
        return None
    proven = all_modes_proven or lower_bound >= best_seconds
    bound = best_seconds if proven else min(best_seconds, lower_bound)
    return {**incumbent, 'dispatch': 'fixed', 'optimality': {
        'lower_bound_seconds': round(bound, 6), 'gap_seconds': round(best_seconds - bound, 6),
        'model_optimal': proven,
    }}


class NoEligiblePlan(ValueError):
    pass


def plan(job, local, hosts, budget, saving, dynamic=False, worker=None, *, probe_seconds=0):
    required = set(job['requires'])
    local_supported = required <= set(local['tags'])
    baseline = schedule(job, [local], 'rolling') if local_supported else None
    eligible = [host for host in hosts if required <= set(host['tags'])]
    estimates_known = all(shard['local_seconds'] > 0 for shard in job['jobs'])
    fastest = job.get('optimize') == 'fastest' and worker is None
    if fastest:
        saving = 0
    transfers = ('rolling',) if dynamic and not fastest else ('bulk', 'rolling')

    def within_budget(option):
        cost = option['estimated_cost']
        return budget is None or (cost is not None and cost <= budget)

    def schedules(workers):
        return [route for layout, mode in transfer_layouts(job, workers, transfers)
                if (route := schedule(job, layout, mode)) is not None]

    if worker is not None:
        matching = [host for host in eligible if host['ssh'] == worker]
        if not matching or not estimates_known:
            raise ValueError('Sample needs an eligible SSH worker, cloud permission and runtime estimates.')
        candidates = schedules(matching)
        feasible = [option for option in candidates if option['within_timeouts'] and within_budget(option)]
        if not feasible:
            raise ValueError('Sample exceeds the estimated budget, command deadline or transfer timeout.')
        return min(feasible, key=lambda option: option['estimated_seconds']), candidates, baseline, estimates_known
    candidates = [baseline] if baseline else []
    if estimates_known:
        for host in eligible:
            candidates.extend(schedules([host]))
            if local_supported and len(job['jobs']) > 1:
                candidates.extend(schedules([local, host]))
        if len(eligible) > 1 and len(job['jobs']) > 1:
            candidates.extend(schedules(eligible))
            if local_supported:
                candidates.extend(schedules([local, *eligible]))
    candidates = [option for option in candidates if option is not None]
    feasible = [option for option in candidates if option['within_timeouts'] and within_budget(option) and
                (option['mode'] == 'local' or not baseline or
                 option['estimated_seconds'] + probe_seconds < baseline['estimated_seconds'] * (1 - saving))]
    selected = min(feasible, key=lambda option: (modeled_seconds(option, probe_seconds),
                                                math.inf if option['estimated_cost'] is None else option['estimated_cost'],
                                                option['dispatch'] != 'dynamic'), default=None)
    if fastest and estimates_known:
        considered = ([local] if local_supported else []) + eligible
        selected = fastest_schedule(job, considered, transfers, selected, within_budget, probe_seconds)
        if selected:
            candidates.append(selected)
    if selected is None:
        raise NoEligiblePlan('No eligible plan. Check tags, runtime estimates, cloud permission, command deadlines, transfer limits and budget.')
    return selected, candidates, baseline, estimates_known


def public(option):
    return {**option, 'estimated_seconds': option['estimated_seconds'] or None,
            'lanes': [{'host': lane['host']['ssh'], 'jobs': [job['id'] for job in lane['jobs']]}
                      for lane in option['lanes']]}


def ssh(host, command, *, cancel=None, **kwargs):
    kwargs.setdefault('stdin', subprocess.DEVNULL)
    argv = ssh_argv(host, command)
    timeout = host.get('operation_timeout', 300)
    if cancel is None:
        return subprocess.run(argv, timeout=timeout, **kwargs)
    check = kwargs.pop('check', False)
    if kwargs.pop('capture_output', False):
        kwargs.update(stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    check_cancel(cancel)
    deadline = time.monotonic() + timeout
    with subprocess.Popen(argv, start_new_session=True, **kwargs) as child:
        try:
            while (remaining := deadline - time.monotonic()) > 0:
                check_cancel(cancel)
                try:
                    stdout, stderr = child.communicate(timeout=min(.025, remaining))
                except subprocess.TimeoutExpired:
                    continue
                response = subprocess.CompletedProcess(argv, child.returncode, stdout, stderr)
                if check:
                    response.check_returncode()
                return response
            raise subprocess.TimeoutExpired(argv, timeout)
        finally:
            if child.returncode is None:
                kill_group(child)


def probe_ssh(host, command, timeout, stop, *, stdin=subprocess.DEVNULL):
    argv = ssh_argv(host, command)
    with subprocess.Popen(argv, stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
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
    argv = ssh_argv(host, command)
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


def network_affects_plan(job):
    return job.get('optimize') == 'fastest' and max(
        job['shared_bytes'] + sum(shard['input_bytes'] for shard in job['jobs']),
        sum(shard['output_bytes'] for shard in job['jobs'] if shard['outputs']),
    ) >= NETWORK_SAMPLE_BYTES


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
                timeout=None, network_job=None):
    command = (REQUIRE_PYTHON if connectivity_only else
               REQUIRE_PYTHON + '; ' + shlex.join(['python3', '-c', Path(host_probe.__file__).read_text()]))
    maximum = 6 if connectivity_only else SSH_PROBE_TIMEOUT_SECONDS
    deadline = time.monotonic() + (min(timeout, maximum) if timeout is not None else maximum)
    stop = stop or Event()

    def inspect(host):
        name = host['ssh']
        info = {'host': name, 'configured_slots': host.get('slots'), 'tags': host['tags']}
        try:
            if name == 'local':
                hardware = host_probe.collect() if local_snapshot is None else local_snapshot
                if 'cuda_devices' not in hardware:
                    hardware = {**hardware, 'cuda_devices': host_probe.cuda_probe(hardware.get('os'))[0]}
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
                if network_job and worker_capacity(hardware, host.get('slots'), network_job)[0]:
                    hardware['network'] = worker_network(host, deadline, stop)
            return {**info, 'reachable': True, **hardware}
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            if isinstance(error, subprocess.CalledProcessError) and error.returncode == 127:
                found = list(dict.fromkeys(line.strip() for line in (error.stdout or '').splitlines()
                                            if line.strip().startswith('/')))
                return {**info, 'reachable': False, 'failure_kind': 'environment_missing',
                        'environment_missing': ['python3'], **({'alternate_python': found} if found else {})}
            return {**info, 'reachable': False, 'error': type(error).__name__,
                    'failure_kind': failure_kind(error)}

    workers = [local, *hosts] if include_local else hosts
    with ThreadPoolExecutor(max_workers=max(1, min(16, len(workers)))) as pool:
        machines = list(pool.map(inspect, workers))
    return {'observed_at': datetime.now(timezone.utc).isoformat(), 'machines': machines}


def worker_capacity(machine, ceiling, job, *, local=False):
    """Return the number of additional jobs allowed by resources and the optional ceiling."""
    cuda = 'cuda' in job['requires']
    if cuda and not machine.get('cuda_devices'):
        return 0, 'cuda_unavailable'
    running = machine.get('running_jobs') or 0
    demand = job['resources']
    core_counts = [machine.get(key) for key in ('visible_cpus', 'cpu_quota')]
    cores = min((item for item in core_counts if item is not None), default=None)
    cpu_load = machine.get('cpu_utilization_percent')
    if cpu_load is None and local and ceiling is None and cores and machine.get('load_1m') is not None:
        # macOS reports no CPU utilization. Other sessions' work shows up in the load average.
        # An explicit local_slots setting is the user's choice and is not reduced.
        cpu_load = min(100, 100 * machine['load_1m'] / cores)
    cpu_load = cpu_load or 0
    ram_free = machine.get('memory_available_bytes')
    limits = []
    if cores is not None:
        # A default single-threaded job can also run on a fractional CPU quota.
        nominal = max(1, int(cores // demand['cpu_cores'])) if demand['cpu_cores'] == 1 else int(cores // demand['cpu_cores'])
        spare = math.ceil(cores * (1 - cpu_load / 100) / demand['cpu_cores'])
        limits.extend([max(0, nominal - running), spare])
    if cpu_load >= 90 and not local and not GPU_TAGS.intersection(job['requires']):
        # A GPU job mainly needs the device; the spare-core estimate above still bounds its host thread.
        limits.append(0)
    if ram_free is not None:
        limits.append(int(ram_free // (demand['memory_mib'] * 2**20)))
    if GPU_TAGS.intersection(job['requires']):
        # Schedule CUDA tasks against the device visible to their process as ordinal 0.
        gpus = [gpu for gpu in machine.get('gpus', []) if gpu.get('vram_mib')
                and (not cuda or gpu.get('cuda_device_0'))]
        if gpus:
            gpu = gpus[0]
            if cuda and gpu['vram_mib'] < demand['gpu_memory_mib']:
                return 0, 'cuda_memory_insufficient'
            share = demand['gpu_percent']
            nominal = min(int(100 // share), int(gpu['vram_mib'] // demand['gpu_memory_mib']))
            load = gpu.get('utilization_percent') or 0
            used = gpu.get('vram_used_mib') or 0
            # Tolerate five percentage points of background load in this short sample.
            limits.extend([max(0, nominal - running), 0 if load >= 90 else int((105 - load) // share),
                           int((gpu['vram_mib'] - used) // demand['gpu_memory_mib'])])
        else:
            limits.append(max(0, (1 if cuda else (ceiling or 1)) - running))
    if ceiling is not None and ceiling <= running:
        return 0, 'configured_limit'
    if not limits:
        limits.append(max(0, (ceiling or 1) - running))
    capacity = max(0, min(*limits, 128, (ceiling - running) if ceiling is not None else 128))
    return capacity, 'available' if capacity else 'resource_headroom'


def local_for_job(local, job):
    cuda = 'cuda' in job['requires']
    try:
        machine = host_probe.collect(capacity_only=True) if cuda else host_probe.local_capacity()
    except OSError:
        machine = {}
    capacity, reason = worker_capacity(machine, local['slots'], job, local=True)
    if cuda:
        tags = set(local['tags']) - {'cuda'}
        if reason not in ('cuda_unavailable', 'cuda_memory_insufficient'):
            tags.add('cuda')
        local = {**local, 'tags': sorted(tags)}
        if reason == 'cuda_memory_insufficient':
            machine = {**machine, 'capacity_state': reason}
    # Keep a usable local fallback when a temporary resource dip gives a zero estimate.
    return {**local, 'slots': max(1, capacity)}, capacity, machine


def state_path():
    return Path.home() / '.local' / 'state' / 'cloud-compute-skill'


def network_rate_path(host, direction):
    return state_path() / 'network' / f'{host["ssh"]}-{direction}.json'


def ssh_config_generation():
    config = Path.home() / '.ssh' / 'config'
    try:
        return config.stat().st_mtime_ns
    except FileNotFoundError:
        return 0


def observe_transfer(host, direction, size, elapsed):
    """Keep recent successful payload measurements even across runner processes."""
    if size < NETWORK_SAMPLE_BYTES or (direction == 'up' and host.get('compress')) or elapsed <= 0:
        return
    # SSH time is also charged separately by the planner. Limit the correction on short transfers.
    duration = elapsed - min(host.get('ssh_seconds', 0), elapsed / 2)
    try:
        sample = {'mbps': size * 8 / (duration * 1_000_000), 'bytes': size,
                  'observed_at': time.time(), 'ssh_generation': ssh_config_generation()}
        path = network_rate_path(host, direction)
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as data:
            temporary = data.name
            try:
                json.dump(sample, data)
                data.flush()
                os.replace(temporary, path)
            finally:
                Path(temporary).unlink(missing_ok=True)
    except OSError:
        pass  # Rate history is optional and must never turn a successful transfer into a failure.


def worker_network(host, deadline, stop):
    directions = ('up', 'down')
    rates = {f'{direction}_mbps': host[f'{direction}_mbps'] for direction in directions}
    history = {}
    for direction in directions:
        if direction == 'up' and host.get('compress'):
            continue
        try:
            sample = json.loads(network_rate_path(host, direction).read_text())
            age = time.time() - sample['observed_at']
            rate = number(sample['mbps'], 'recent network rate', .000001)
            if (0 <= age <= NETWORK_HISTORY_SECONDS and sample['bytes'] >= NETWORK_SAMPLE_BYTES and
                    sample['ssh_generation'] == ssh_config_generation()):
                history[direction] = rate
        except (OSError, KeyError, TypeError, ValueError):
            continue
    sources = dict.fromkeys(directions, 'configured')
    network = {}
    needed = ('down',) if host.get('compress') else directions
    if any(direction not in history for direction in needed):
        try:
            rates.update(measure_network(host, deadline, stop))
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            network['failure_kind'] = failure_kind(error)
        else:
            sources = dict.fromkeys(directions, 'measured')
            network['sample_bytes'] = NETWORK_SAMPLE_BYTES
    for direction, rate in history.items():
        rates[f'{direction}_mbps'] = rate
        sources[direction] = 'transfer'
    if host.get('compress'):
        network['planning_up_mbps'] = host['up_mbps']
    source = sources['down'] if len(set(sources.values())) == 1 else 'mixed'
    return {**network, **rates, 'source': source, 'direction_sources': sources}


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


@contextmanager
def try_admission():
    """Like admission(wait=False), but yields False while another process holds the lock."""
    root = reservation_path()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (root / 'admission.lock').open('ab') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        yield True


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
    if prune:
        # A process killed between creating and publishing a reservation leaves a `.pending` file.
        # It never counts as a claim; remove it once it is unlocked and clearly abandoned.
        for path in (reservation_path() / name).glob('*.pending'):
            try:
                if time.time() - path.stat().st_mtime < STALE_PENDING_SECONDS:
                    continue
                with path.open('rb') as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    path.unlink(missing_ok=True)
            except (FileNotFoundError, BlockingIOError):
                continue
    return active


def reserve(route, scope):
    for lane in route['lanes']:
        name = lane['host']['ssh']
        if name == 'local':
            continue
        path = reservation_path() / name / (uuid4().hex + '.lock')
        path.parent.mkdir(exist_ok=True, mode=0o700)
        # Lock under a name that pruning ignores, then publish it. A pruner can otherwise delete
        # the file in the moment between creating and locking it, and the claim is lost.
        pending = path.with_suffix('.pending')
        lock = scope.enter_context(pending.open('xb'))
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            os.rename(pending, path)
        except OSError:
            pending.unlink(missing_ok=True)
            raise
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
            network = machine.get('network', {})
            tags = sorted(set(host['tags']) | {'cuda'}) if machine.get('cuda_devices') else host['tags']
            eligible.append({**host, 'tags': tags, 'slots': slots, 'ssh_seconds': machine.get('ssh_seconds', 0),
                             'up_mbps': network.get('planning_up_mbps', network.get('up_mbps', host['up_mbps'])),
                             'down_mbps': network.get('down_mbps', host['down_mbps']),
                             'configured_slot_limit': host.get('slots')})
    return eligible


def cuda_hosts(observations):
    return sorted(item['host'] for item in observations if item['reachable'] and item.get('cuda_devices'))


def environment_issues(profile, observations):
    issues = {}
    records = profile.get('inactive_hosts')
    for host in records if isinstance(records, list) else ():
        if not isinstance(host, dict):
            continue
        name = host.get('ssh')
        if not isinstance(name, str) or name == 'local' or not ID.fullmatch(name):
            continue
        if (host.get('enabled') is not False and host.get('authorization') == 'authorized'
                and host.get('attention') == 'environment_needed'):
            missing = host.get('environment_missing', [])
            issues[name] = ([item for item in missing if isinstance(item, str) and ID.fullmatch(item)]
                            if isinstance(missing, list) else [])
    for host in observations or []:
        if host.get('failure_kind') == 'environment_missing':
            issues[host['host']] = host['environment_missing']
    return issues


def environment_details(profile, observations):
    """Describe workers excluded for environment problems, for the agent to decide on a repair."""
    found = {item['host']: item.get('alternate_python', []) for item in observations or []
             if item.get('failure_kind') == 'environment_missing'}
    details = []
    for name, missing in sorted(environment_issues(profile, observations).items()):
        issue = {'host': name, 'kind': 'environment_missing', 'missing': missing, 'excluded_from_scheduling': True}
        if found.get(name):
            issue['alternate_python'] = found[name]
            issue['diagnosis'] = 'python3 exists outside the PATH of non-interactive SSH sessions.'
        issue['suggested_action'] = ('Decide whether to repair this worker, for example by linking an interpreter '
                                     'into PATH with compute_host_prepare, then re-check it.')
        details.append(issue)
    return details


def environment_notice(issues):
    details = '、'.join(f'{name}（缺少 {"、".join(missing)}）' if missing else name
                       for name, missing in sorted(issues.items()))
    return f'云机环境未就绪，{details} 暂不可用于调度。'


def check_availability(config=None, *, probe_remote=True, first_check=False, state_dir=None, observations=None,
                       wait=True, report_cloud=True):
    """Observe only registered hosts and report changes since the previous check."""
    state_dir = state_dir or state_path()
    state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    identity = hashlib.sha256(str(config.resolve()).encode()).hexdigest() if config else 'default'
    suffix = '-remote' if probe_remote else '-local'
    state = state_dir / f'availability-{identity}{suffix}.json'
    with state.with_suffix('.lock').open('a') as lock:
        record_snapshot = True
        try:
            fcntl.flock(lock, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            # Configuration and an already completed probe can still supply a notice.
            record_snapshot = False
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
            if observations is None and record_snapshot:
                observations = probe_hosts(local, state_source, include_local=False, connectivity_only=True)['machines']
            statuses.update((item['host'], 'available' if item['reachable'] else 'unavailable')
                            for item in observations or [] if item['host'] in statuses)
        try:
            previous = json.loads(state.read_text())
            if not isinstance(previous, dict):
                previous = None
        except (FileNotFoundError, ValueError):
            previous = None
        current_statuses = statuses.copy()
        if probe_remote and previous and previous.get('profile_digest') == digest:
            for name, status in statuses.items():
                if status == 'unchecked':
                    statuses[name] = previous.get('hosts', {}).get(name, status)
        devices = previous.get('cuda_hosts', {}).copy() if previous and previous.get('profile_digest') == digest else {}
        observed_cuda = cuda_hosts(observations or [])
        for item in observations or []:
            if not item['reachable'] or 'cuda_devices' in item:
                devices[item['host']] = item['host'] in observed_cuda
        snapshot = {'profile_digest': digest, 'hosts': statuses, 'cuda_hosts': devices}
        if record_snapshot and previous != snapshot:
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
    available = sorted(name for name, status in current_statuses.items() if status == 'available')
    unavailable = sorted(name for name, status in current_statuses.items() if status == 'unavailable')
    unchecked = sorted(name for name, status in current_statuses.items() if status == 'unchecked')
    notice = None
    if report_cloud and (first or config_changed or status_changed):
        if unchecked and not (available or unavailable):
            notice = f'已登记云算力：{"、".join(unchecked)}，本次未探测。'
        elif unchecked:
            parts = []
            if available:
                parts.append(f'云算力可用：{"、".join(available)}')
            if unavailable:
                parts.append(f'不可用：{"、".join(unavailable)}')
            parts.append(f'未探测：{"、".join(unchecked)}')
            notice = '，'.join(parts) + '。'
        elif not available:
            notice = '尚无可用云计算服务。'
        elif unavailable:
            notice = f'云算力可用主机为{"、".join(available)}，不可用主机为{"、".join(unavailable)}。'
        else:
            notice = f'云算力可用：{"、".join(available)}。'
        if config_changed:
            notice = '云算力配置已更新，' + notice
    issues = environment_issues(profile, observations) if report_cloud else {}
    if issues:
        detail = environment_notice(issues)
        if available or unchecked:
            notice = (notice or '') + detail
        else:
            notice = ('云算力配置已更新，' if config_changed else '') + detail
    return {'first_check': first, 'config_changed': config_changed, 'status_changed': status_changed,
            'available': available, 'unavailable': unavailable, 'unchecked': unchecked,
            'cuda_hosts': observed_cuda, 'environment_issues': issues,
            'issues': environment_details(profile, observations) if issues else [], 'notice': notice}


def remote_cd(root, command):
    return f'cd {shlex.quote(root)} && {command}'


def file_digest(data):
    data.seek(0)
    checksum = hashlib.sha256()
    for block in iter(lambda: data.read(1024 * 1024), b''):
        checksum.update(block)
    return checksum.hexdigest()


def reconnect(operation, host, *, cancel=None):
    """Retry failed SSH exchanges within their existing operation deadline."""
    deadline = time.monotonic() + host['operation_timeout']
    for attempt, pause in enumerate((.2, .6, 1.5, 0)):
        check_cancel(cancel)
        remaining = max(.001, deadline - time.monotonic())
        try:
            return operation(attempt, {**host, 'operation_timeout': remaining})
        except subprocess.CalledProcessError as error:
            if error.returncode != 255 or not pause or time.monotonic() + pause >= deadline:
                raise
        if cancel is None:
            time.sleep(pause)
        else:
            cancel.wait(pause)


def upload(host, root, workspace, entries, *, cancel=None):
    if not entries:
        return
    compressed = host.get('compress', False)
    with tempfile.TemporaryFile() as data:
        archive_options = {'mode': 'w:gz', 'compresslevel': 1} if compressed else {'mode': 'w'}
        with tarfile.open(fileobj=data, **archive_options) as archive:
            for source, target in entries:
                path = regular(root, source)
                if cancel is None:
                    archive.add(path, arcname=target, recursive=False)
                else:
                    with path.open('rb') as payload:
                        archive.addfile(archive.gettarinfo(path, arcname=target), CancelReader(payload, cancel))
        size = data.tell()
        checksum = file_digest(data)
        token = '.cloud-compute-upload-' + uuid4().hex
        extract = 'tar -xzf -' if compressed else 'tar -xf -'

        def command(action):
            return remote_cd(workspace, shlex.join(['python3', '-c', RECEIVE_UPLOAD, token,
                                                   str(action), str(size), checksum, extract]))

        def send(attempt, connection):
            offset = 0
            if attempt:
                probe_started = time.monotonic()
                observation = ssh(connection, command('size'), capture_output=True, text=True, check=True, cancel=cancel)
                remaining = connection['operation_timeout'] - (time.monotonic() - probe_started)
                if remaining <= 0:
                    raise subprocess.TimeoutExpired('resume upload', host['operation_timeout'])
                connection = {**connection, 'operation_timeout': remaining}
                offset = int(observation.stdout)
                if not 0 <= offset <= size:
                    raise ValueError('Remote upload offset is outside the archive')
                if offset:
                    log(f'[{host["ssh"]}] Resuming upload at byte {offset}')
            data.seek(offset)
            ssh(connection, command(offset), stdin=data, check=True, cancel=cancel)
            return not attempt

        started = time.monotonic()
        if reconnect(send, host, cancel=cancel):
            observe_transfer(host, 'up', size, time.monotonic() - started)


def download(host, workspace, outputs, target, *, cancel=None, partial=None):
    with (partial.open('a+b') if partial else tempfile.TemporaryFile()) as data:
        def fetch(connection, offset, digest=''):
            pack = shlex.join(['python3', '-c', PACK_OUTPUT, json.dumps(outputs), str(offset), digest,
                               str(DOWNLOAD_PREFIX_MISMATCH)])
            ssh(connection, remote_cd(workspace, pack), stdout=data, check=True, cancel=cancel)

        def receive(attempt, connection):
            started = time.monotonic()
            offset = data.seek(0, os.SEEK_END)
            digest = file_digest(data) if offset else ''
            if offset:
                log(f'[{host["ssh"]}] Resuming download at byte {offset}')
            try:
                fetch(connection, offset, digest)
            except subprocess.CalledProcessError as error:
                if not offset or error.returncode != DOWNLOAD_PREFIX_MISMATCH:
                    raise
                data.truncate(0)
                data.seek(0)
                remaining = connection['operation_timeout'] - (time.monotonic() - started)
                if remaining <= 0:
                    raise subprocess.TimeoutExpired('restart download', host['operation_timeout']) from None
                log(f'[{host["ssh"]}] Restarting download from byte 0')
                fetch({**connection, 'operation_timeout': remaining}, 0)
                return False
            return not attempt and not offset

        started = time.monotonic()
        uninterrupted = reconnect(receive, host, cancel=cancel)
        elapsed = time.monotonic() - started
        size = data.seek(0, os.SEEK_END)
        data.seek(0)
        collect(data, outputs, target, cancel=cancel)
        if uninterrupted:
            observe_transfer(host, 'down', size, elapsed)


def recovery_files(results):
    return sorted((results / '.recovery').glob('*.json'))


def record_json(path, data):
    pending = path.with_suffix('.tmp')
    pending.write_text(json.dumps(data, ensure_ascii=False) + '\n')
    pending.replace(path)


def clear_recovery(note):
    note.with_suffix('.part').unlink(missing_ok=True)
    note.unlink(missing_ok=True)


@contextmanager
def run_directory_lock(results):
    with (results / '.run.lock').open('ab') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('The original run or a recovery is still active') from None
        yield


def workspace_template(host):
    if host.get('work_root'):
        return shlex.quote(host['work_root'].rstrip('/') + '/.cloud-compute.XXXXXXXX')
    return '"$HOME/.cloud-compute.XXXXXXXX"'


def measure_workload(host, root, job, timeout, stop):
    sample = job['calibration']
    command_timeout = min(sample['timeout_seconds'], timeout)
    environment = ['env', *CUDA_ENV] if 'cuda' in job['requires'] else []
    worker = shlex.join([*environment, 'python3', '-c', CALIBRATION_WORKER, WORKER, str(command_timeout),
                         json.dumps(sample['argv'])])
    command = ((CUDA_PATH if 'cuda' in job['requires'] else '') +
               f'workspace=$(mktemp -d {workspace_template(host)}) || exit 1; '
               "trap 'rm -rf -- \"$workspace\"' EXIT; cd \"$workspace\" && tar -xf - && " + worker)
    with tempfile.TemporaryFile() as data:
        with tarfile.open(fileobj=data, mode='w') as archive:
            for name in job['shared'] + sample['inputs']:
                archive.add(regular(root, name), arcname=name, recursive=False)
        data.seek(0)
        response = probe_ssh(host, command, timeout, stop, stdin=data)
    return number(float(response.stdout.strip()), 'sample command time', .000001)


def calibrate_workers(root, job, workers, inspection, budget, deadline, stop, *, still_enabled=None):
    """Charge a bounded sample allowance before trying each consenting worker."""
    pending = []
    results = {}
    sample = job['calibration']
    with ExitStack() as samples:
        with admission(True, wait=False):
            for host in available_workers(workers, inspection, job, prune=True):
                name = host['ssh']
                remaining = deadline - time.monotonic()
                max_time = min(host['operation_timeout'], sample['timeout_seconds'] +
                               transfer(host, sample['bytes'], 'up'), remaining)
                if stop.is_set() or max_time <= 0:
                    results[name] = {'state': 'skipped'}
                    continue
                if budget is not None:
                    price = host['price_per_hour']
                    # A disconnected sample can still run until its remote command deadline.
                    billed_time = max_time + min(sample['timeout_seconds'], max_time)
                    spend = (None if price is None else host['fixed_cost'] + billed_time * price / 3600 +
                             sample['bytes'] * host['up_price_per_gb'] / 1_000_000_000)
                    if spend is None or spend > budget:
                        results[name] = {'state': 'budget_limited'}
                        continue
                    budget -= spend
                reserve({'lanes': [{'host': host}]}, samples)
                pending.append((host, max_time))
        if pending:
            def calibrate(item):
                host, timeout = item
                try:
                    remaining = min(timeout, deadline - time.monotonic())
                    if stop.is_set() or remaining <= 0 or (still_enabled and not still_enabled(host['ssh'])):
                        return {'state': 'skipped'}
                    seconds = measure_workload(host, root, job, remaining, stop)
                    return {'state': 'measured', 'command_seconds': seconds}
                except OPERATION_ERRORS as error:
                    return {'state': 'canceled' if stop.is_set() else failure_kind(error)}

            with ThreadPoolExecutor(max_workers=min(16, len(pending))) as pool:
                results.update((host['ssh'], result) for (host, _), result in zip(pending, pool.map(calibrate, pending)))
    return results, budget


def collect(data, outputs, target, *, cancel=None):
    expected = set(outputs)
    with tarfile.open(fileobj=data, mode='r|') as archive:
        for member in archive:
            if member.name not in expected or not member.isfile():
                raise ValueError(f'Unexpected archive entry: {member.name}')
            expected.remove(member.name)
            file = target / member.name
            file.parent.mkdir(parents=True, exist_ok=True)
            with archive.extractfile(member) as source, file.open('xb') as destination:
                shutil.copyfileobj(CancelReader(source, cancel) if cancel is not None else source, destination)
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


class AttemptCanceled(Exception):
    pass


def check_cancel(cancel):
    if cancel is not None and cancel.is_set():
        raise AttemptCanceled


class CancelReader:
    def __init__(self, source, cancel):
        self.source = source
        self.cancel = cancel

    def read(self, size):
        check_cancel(self.cancel)
        return self.source.read(size)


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


def stream(argv, prefix, cwd=None, completion=None, timeout=None, cancel=None):
    if cancel is not None and cancel.is_set():
        return None
    stdin = subprocess.PIPE if completion and cancel is not None else subprocess.DEVNULL
    with subprocess.Popen(argv, cwd=cwd, stdin=stdin, stdout=subprocess.PIPE,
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
                        if child.stdin is not None:
                            child.stdin.close()
                            try:
                                child.wait(timeout=.1)
                            except subprocess.TimeoutExpired:
                                pass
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
        if canceled.is_set() and not expired.is_set():
            return None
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


def prepare_remote(host, root, job, shards, mode, stack, retain, *, recheck=(), cancel=None):
    template = workspace_template(host)
    directories = ['base', *(f'jobs/{shard["id"]}' for shard in shards)]
    mkdir = shlex.join(['mkdir', '-p', *directories])
    command = (f'workspace=$(mktemp -d {template}) && '
               f"if (cd \"$workspace\" && {mkdir}); then printf '%s\\n' \"$workspace\"; "
               'else rm -rf -- "$workspace"; exit 1; fi')
    connection = host
    if recheck:
        device = 'gpu' if GPU_TAGS.intersection(job['requires']) else 'cpu'
        capacity = shlex.join(['python3', '-c', Path(host_probe.__file__).read_text(), 'capacity-only', device])
        command = f'{capacity} && {command}'
        connection = {**host, 'operation_timeout': min(SSH_PROBE_TIMEOUT_SECONDS, host['operation_timeout'])}
    response = ssh(connection, command, capture_output=True, text=True, check=True, cancel=cancel)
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
            command = f'rm -rf -- {shlex.quote(workspace)}'
            timeout = min(15, host['operation_timeout'])
            if cancel is None:
                ssh({**host, 'operation_timeout': timeout}, command, check=True)
            else:
                # Speculative results are already transferred. Cleanup must not delay delivery.
                child = subprocess.Popen([sys.executable, '-c', 'import subprocess, sys; '
                                          'subprocess.run(sys.argv[2:], timeout=float(sys.argv[1]))',
                                          str(timeout), *ssh_argv(host, command)],
                                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                         stderr=subprocess.DEVNULL, start_new_session=True)
                Thread(target=child.wait, daemon=True).start()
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
    entries = [(file, f'base/{file}') for file in job['shared']]
    if mode == 'bulk':
        entries += [(source, f'jobs/{shard["id"]}/{name}')
                    for shard in shards for source, name in shard_inputs(shard)]
    try:
        upload(host, root, workspace, entries, cancel=cancel)
    except OPERATION_ERRORS as error:
        raise StagingFailure('upload', error) from error
    return workspace


def shard_inputs(shard):
    sources = shard.get('_input_sources', {})
    return [(sources.get(name, name), name) for name in shard['inputs']]


def run_shard(host, root, shared, shard, mode, remote, local, results, reservation=None, *,
              cancel=None, cuda=False, cpu_threads=1, gpu_backend=None):
    name = shard['id']
    prefix = f'{host["ssh"]}/{name}'
    status = {'id': name, 'host': host['ssh'], 'exit_code': None}
    # Libraries such as BLAS otherwise start one thread per core in every parallel shard.
    threads = [f'{variable}={cpu_threads}' for variable in THREAD_LIMIT_VARIABLES]
    environment = ['env', 'PYTHONUNBUFFERED=1', f'CLOUD_COMPUTE_CPU_THREADS={cpu_threads}', *threads,
                   *([f'CLOUD_COMPUTE_BACKEND={gpu_backend}'] if gpu_backend else
                     CUDA_ENV if cuda else ['CLOUD_COMPUTE_BACKEND=cpu'])]
    expected_backend = gpu_backend or ('cuda' if cuda else 'cpu')
    if shard.get('report_backend'):
        environment.append(f'CLOUD_COMPUTE_BACKEND_REPORT={BACKEND_REPORT}')
    if cuda or gpu_backend:
        status['backend_requested'] = expected_backend
    start = time.monotonic()
    stage = 'setup'
    note = None
    try:
        check_cancel(cancel)
        log(f'[{prefix}] preparing')
        python = 'python3' if remote else sys.executable
        argv = ([python, '-u', '-c', RUN_STEPS, json.dumps(shard['steps'])]
                if 'steps' in shard else shard['argv'])
        worker = [python, '-u', '-c', WORKER, str(shard['timeout_seconds']), json.dumps(argv)]
        target = results / name
        if remote:
            work = f'{remote}/jobs/{name}'
            toolkit = CUDA_PATH if expected_backend == 'cuda' else ''
            if mode == 'rolling':
                stage = 'upload'
                upload(host, root, work, shard_inputs(shard), cancel=cancel)
            stage = 'command'
            completion = uuid4().hex
            worker.extend([completion if cancel is not None else '', reservation or '', host_probe.WORKER_MARKER])
            command_timeout = shard['timeout_seconds'] + min(30, host['operation_timeout'])
            command_start = time.monotonic()
            if cancel is not None:
                environment.append('CLOUD_COMPUTE_CANCEL_ON_DISCONNECT=1')
                command = toolkit + remote_cd(work, 'cp -R ../../base/. . && ' + shlex.join([*environment, *worker]))
                status['exit_code'] = stream(ssh_argv(host, command), prefix, completion=completion,
                                             timeout=command_timeout, cancel=cancel)
            else:
                note = results / '.recovery' / f'{name}.json'
                note.parent.mkdir(mode=0o700, exist_ok=True)
                record_json(note, {'host': host['ssh'], 'workspace': work, 'token': completion,
                                   'outputs': shard['outputs'], 'requested_backend':
                                   ('cuda' if cuda else 'cpu') if shard.get('report_backend') else None})
                command = toolkit + remote_cd(work, 'exec ' + shlex.join(['python3', '-u', '-c', WATCH_REMOTE,
                    completion, REMOTE_SUPERVISOR, json.dumps([*environment, *worker])]))

                def watch(attempt, connection):
                    if attempt:
                        log(f'[{prefix}] Reconnecting to the same remote execution')
                    return stream(ssh_argv(host, command), prefix, completion=completion,
                                  timeout=connection['operation_timeout'])

                status['exit_code'] = reconnect(watch, {**host, 'operation_timeout': command_timeout})
            if status['exit_code'] is None:
                raise AttemptCanceled
            status['command_seconds'] = round(time.monotonic() - command_start, 3)
            if status['exit_code'] == 0 and shard['outputs']:
                stage = 'download'
                download(host, work, shard['outputs'], target, cancel=cancel,
                         partial=note.with_suffix('.part') if note else None)
        else:
            work = local / name
            work.mkdir()
            for source, name_at_worker in [(file, file) for file in shared] + shard_inputs(shard):
                destination = work / name_at_worker
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(regular(root, source), destination)
            stage = 'command'
            command_start = time.monotonic()
            if cancel is None:
                status['exit_code'] = stream([*environment, *worker], prefix, cwd=work)
            else:
                status['exit_code'] = stream([*environment, *argv], prefix,
                                             cwd=work, timeout=shard['timeout_seconds'], cancel=cancel)
                if status['exit_code'] is None:
                    raise AttemptCanceled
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
        elif shard.get('report_backend'):
            with (target / BACKEND_REPORT).open('rb') as handle:
                backend = handle.read(16).strip()
            if backend != expected_backend.encode():
                status.update(state='failed', stage='collect', failure_kind='backend_mismatch')
            else:
                status['backend_reported'] = backend.decode('ascii')
    except AttemptCanceled:
        shutil.rmtree(results / name, ignore_errors=True)
        return {**status, 'state': 'canceled'}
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


class WorkPool:
    """Shared queue for a restart-safe run.

    A group is one machine and backend: local CPU, local Metal or one SSH worker. Its lanes are
    (group, index) pairs, one per slot. Every lane claims unstarted shards, longest first, unless the
    measured groups would clear the remaining queue before this lane could finish the shard. A group
    whose speed is not yet measured holds one shard at a time, so a slow or broken worker cannot take
    many, and its estimate never makes another group hold back. When nothing is unstarted, an idle
    lane starts another copy of a running shard if it would finish it clearly sooner. The first copy
    to finish wins and the caller cancels the rest. A failed copy excludes its group from that shard.
    """

    def __init__(self, shards):
        self.condition = Condition()
        self.unstarted = [shard['id'] for shard in sorted(shards, key=lambda item: -item['local_seconds'])]
        self.copies = {shard['id']: {} for shard in shards}  # Shard -> lane -> (started, expected seconds).
        self.done, self.failed = set(), set()
        self.excluded = {shard['id']: set() for shard in shards}
        self.groups = {}
        self.closed = False

    def register(self, group, slots, duration, measured):
        """`duration(id)` is the group's expected seconds for a shard, or None when it cannot run it."""
        with self.condition:
            self.groups[group] = {'slots': slots, 'duration': duration, 'measured': measured, 'active': True}
            self.condition.notify_all()

    def mark_measured(self, group):
        with self.condition:
            self.groups[group]['measured'] = True
            self.condition.notify_all()

    def finished(self):
        with self.condition:
            return self._finished()

    def measured(self, group):
        with self.condition:
            return self.groups[group]['measured']

    def retire(self, group):
        with self.condition:
            self.groups[group]['active'] = False
            self._close_failed()
            self.condition.notify_all()

    def _runnable(self, group, name):
        info = self.groups.get(group)
        return bool(info and info['active'] and group not in self.excluded[name]
                    and info['duration'](name) is not None)

    def _close_failed(self):
        """Shards no active group can run any more are finished, successful or not."""
        for name, copies in self.copies.items():
            if copies or name in self.done or name in self.failed:
                continue
            if not any(self._runnable(group, name) for group in self.groups):
                self.failed.add(name)
                if name in self.unstarted:
                    self.unstarted.remove(name)

    def fail(self, group, message=None):
        """A group that cannot stage work hands every shard it holds back to the queue."""
        with self.condition:
            self.groups[group]['active'] = False
            for name, copies in self.copies.items():
                for lane in [lane for lane in copies if lane[0] == group]:
                    copies.pop(lane)
                self.excluded[name].add(group)
                if not copies and name not in self.done and name not in self.failed \
                        and name not in self.unstarted:
                    self.unstarted.insert(0, name)
            self._close_failed()
            self.condition.notify_all()

    def close(self):
        with self.condition:
            self.closed = True
            self.condition.notify_all()

    def _finished(self):
        return self.closed or all(name in self.done or (name in self.failed and not copies)
                                  for name, copies in self.copies.items())

    @staticmethod
    def predicted_finish(started, expected, now):
        elapsed = now - started
        # A copy already past its expected time is assumed to need at least as long again.
        return started + (expected if elapsed <= expected else 2 * elapsed)

    def _others_clear_first(self, group, name, expected, queued):
        """True when measured groups with a free lane would clear the rest of the queue before this lane could."""
        rate = 0
        for other, info in self.groups.items():
            if other == group or not info['active'] or not info['measured'] or other in self.excluded[name]:
                continue
            busy = sum(1 for copies in self.copies.values() for lane in copies if lane[0] == other)
            if busy >= info['slots']:
                continue  # Every lane there is busy; it cannot take this shard either.
            seconds = info['duration'](name)
            if seconds:
                rate += (info['slots'] - busy) / seconds
        return rate > 0 and queued / rate < expected

    def claim(self, lane):
        """Return (shard id or None, whether this lane should stop, whether the copy is a backup)."""
        group = lane[0]
        with self.condition:
            if self._finished():
                return None, True, False
            info = self.groups.get(group)
            if info is None or not info['active']:
                return None, True, False
            holding = any(holder[0] == group for copies in self.copies.values() for holder in copies)
            if not info['measured'] and holding:
                return None, False, False
            duration = info['duration']
            now = time.monotonic()
            runnable = [(name, duration(name)) for name in self.unstarted if group not in self.excluded[name]]
            runnable = [(name, seconds) for name, seconds in runnable if seconds is not None]
            for name, seconds in runnable:
                # A shard no one is running must start somewhere, even when faster lanes would clear it soon.
                if not self.copies[name] or not self._others_clear_first(group, name, seconds, len(runnable)):
                    self.unstarted.remove(name)
                    self.copies[name][lane] = (now, seconds)
                    return name, False, False
            best = None
            for name, copies in self.copies.items():
                # One copy per group: copies on one machine would compete for it.
                if (not copies or name in self.done or name in self.failed or group in self.excluded[name]
                        or any(holder[0] == group for holder in copies)):
                    continue
                seconds = duration(name)
                if seconds is None:
                    continue
                current = min(self.predicted_finish(started, value, now) for started, value in copies.values())
                gain = current - (now + seconds)
                if gain > SPECULATE_MARGIN_SECONDS and (best is None or gain > best[0]):
                    best = (gain, name, seconds)
            if best is None:
                return None, False, False
            _, name, seconds = best
            self.copies[name][lane] = (now, seconds)
            return name, False, True

    def finish(self, lane, name, state, *, final=False):
        with self.condition:
            self.copies[name].pop(lane, None)
            if state == 'succeeded':
                self.done.add(name)
            elif state != 'canceled':  # A canceled copy lost to a winner.
                self.excluded[name].add(lane[0])
                if final or (not self.copies[name] and name not in self.done and name not in self.failed
                             and name not in self.unstarted):
                    if not self.copies[name]:
                        self.unstarted.insert(0, name)
            self._close_failed()
            self.condition.notify_all()

    def wait(self, seconds):
        with self.condition:
            self.condition.wait(seconds)


class RollingDispatch:
    """Keep planned queues and let idle lanes steal profitable work from their tails."""

    def __init__(self, job, lanes, budget, estimated_cost):
        self.lock = Lock()
        self.hosts = [lane['host'] for lane in lanes]
        self.pending = [deque(lane['jobs']) for lane in lanes]
        self.concurrency = Counter(host['ssh'] for host in self.hosts)
        self.measured = {}  # Host alias -> observed/predicted compute time, from finished shards.
        now = time.monotonic()
        self.ready = [now + worker_startup(host, job) for host in self.hosts]
        self.queued = [sum(self.duration(host, shard) for shard in queue)
                       for host, queue in zip(self.hosts, self.pending)]
        self.headroom = None if budget is None else max(0, budget - estimated_cost)
        self.additional_cost = 0

    def duration(self, host, shard):
        rate = self.measured.get(host['ssh'], 1)
        return compute_seconds(host, shard) * rate + overhead(host, shard, 'rolling', self.concurrency[host['ssh']])

    def observe(self, index, shard, status):
        """Replace registered speed with what this host actually achieved, then re-cost its queues."""
        seconds = status.get('command_seconds')
        host = self.hosts[index]
        predicted = compute_seconds(host, shard)
        if status.get('state') != 'succeeded' or not seconds or predicted <= 0:
            return
        with self.lock:
            name = host['ssh']
            previous = self.measured.get(name)
            ratio = seconds / predicted
            self.measured[name] = ratio if previous is None else (previous + ratio) / 2
            for position, (lane_host, queue) in enumerate(zip(self.hosts, self.pending)):
                if lane_host['ssh'] == name:
                    self.queued[position] = sum(self.duration(lane_host, item) for item in queue)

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
    output.mkdir(exist_ok=True, parents=True)
    results = Path(tempfile.mkdtemp(prefix='run-', dir=output)).resolve()
    log(f'Results: {results}')
    with run_directory_lock(results):
        record_json(results / '.task-structure.json', report['task_structure'])
        summary = execute_shards(root, job, selected, results, report, policy, sample_worker, reservations,
                                 config=config, first_check=first_check, planning=planning)
        summary.pop('remaining_estimated_budget')
        return write_summary(results, summary)


def execute_shards(root, job, selected, results, report, policy, sample_worker, reservations, *, config=None,
                   first_check=False, planning=None):
    start = time.monotonic()
    progress = results / '.status'
    progress.mkdir(exist_ok=True)

    def save_status(status):
        target = progress / (status['id'] + '.json')
        record_json(target, status)
        if status['host'] != 'local' and status['state'] in ('succeeded', 'failed'):
            # Keep the small receipt until the whole run's report is published.
            (results / '.recovery' / target.with_suffix('.part').name).unlink(missing_ok=True)
        return status

    local, hosts, budget, saving, dynamic = policy
    dispatch_profile = default_profile(config)

    def still_enabled(name):
        return name == 'local' or dispatch_profile is None or name in active_worker_names(dispatch_profile)
    if job.get('optimize') == 'fastest':
        saving = 0
    planning = planning or {}

    def publish_notice(notice):
        report['notice'] = notice
        pending = results / '.notice.tmp'
        pending.write_text(notice, encoding='utf-8')
        pending.replace(results / '.notice')

    if 'notice' in report:
        publish_notice(report['notice'])

    trial_aliases = planning.get('trial_aliases', ())
    cpu_fallback = planning.get('cpu_fallback')
    probe_hosts_for_trial = [host for host in hosts if host['ssh'] in trial_aliases]
    stop_probe = Event()
    trial_lock = Lock()
    trial_winners, trial_done, local_failures = {}, {}, {}
    remote_failures, canceled, group_shards = [], set(), Counter()
    unreachable = set()  # Workers whose connection dropped during this run; probed again later.
    # A declared Metal path races the local CPU lanes on the same machine. It needs no transfer, so it
    # starts at once; whichever copy of a shard finishes first is kept and the other is canceled.
    metal_race = bool(job.get('backend') == 'auto' and 'metal' in job.get('gpu_backends', ())
                      and job.get('restart_safe') and sample_worker is None and selected['mode'] == 'local'
                      and host_probe.metal_available()
                      and any(shard.get('backend') != 'cpu' for shard in job['jobs']))
    by_id = {shard['id']: shard for shard in job['jobs']}
    trial_done.update((shard['id'], Event()) for shard in job['jobs'])
    switch, pool, metrics, inspection = {}, None, {'overrun': 1.0, 'remote': False}, None
    sample_aliases = set(planning.get('calibrate_workers', ()))
    declared = {shard['id']: shard['local_seconds'] for shard in job['jobs']}

    def calibrated_for(host, shards):
        name = host['ssh']
        return name not in sample_aliases or all(name in shard['worker_seconds'] for shard in shards)
    cpu_threads = max(1, int(job['resources']['cpu_cores']))

    startup_floor = min(((host.get('setup_seconds') or 0) + (host.get('transfer_seconds') or 0)
                         for host in probe_hosts_for_trial), default=0)

    def local_running():
        """Elapsed and declared time of the local copies still running."""
        found = []
        with pool.condition:
            now = time.monotonic()
            for name, copies in pool.copies.items():
                declared = by_id[name]['local_seconds']
                for (group, _), (began, _) in copies.items():
                    if group == 'local' and declared:
                        found.append((now - began, declared))
        return found

    def local_overrun():
        """Largest ratio of observed to declared local time, at least 1."""
        return max([1.0] + [elapsed / declared for elapsed, declared in local_running()])

    def worth_rechecking(factor):
        """A local shard ran past its declared time by `factor`, and the work still ahead is worth a worker's start."""
        running = local_running()
        if not running or local_overrun() < factor:
            return False
        elapsed = max(item for item, _ in running)
        if elapsed < startup_floor:
            return False
        # Work left locally, measured at the observed overrun. A last short shard is not worth a probe.
        pending = sum(by_id[name]['local_seconds'] for name in by_id if name not in trial_winners)
        return local_overrun() * pending - elapsed >= startup_floor

    def save_result(status, staging):
        """Publish a finished copy; return whether it won its shard."""
        name = status['id']
        with trial_lock:
            if name in trial_winners:
                return False
            if 'outputs' in status:
                target = results / name
                Path(status['outputs']).replace(target)
                status['outputs'] = str(target)
            trial_winners[name] = save_status(status)
            trial_done[name].set()
            return True

    def record_failure(status):
        with trial_lock:
            if status['host'] == 'local':
                local_failures[status['id']] = status
            else:
                remote_failures.append(status)

    def learn(group, host, status, shard, template):
        """Turn one real result into this group's measured speed, so later copies are estimated, not guessed."""
        with trial_lock:
            if pool.measured(group):
                return
            seconds, declared = status.get('command_seconds'), shard['local_seconds']
            if not seconds or declared <= 0:
                return
            name, ratio = host['ssh'], seconds / declared
            if template is not None:
                measurement = report.setdefault('cuda_measurement', {'hosts': [], 'seconds_per_local_second': {}})
                measurement['seconds_per_local_second'][name] = round(ratio, 4)
                if name not in measurement['hosts']:
                    measurement['hosts'].append(name)
                for item in template['jobs']:
                    item['worker_seconds'] = {**item['worker_seconds'],
                                              name: ratio * item['local_seconds']}
            for item in job['jobs']:
                item['worker_seconds'] = {**item['worker_seconds'],
                                          name: ratio * item['local_seconds']}
            pool.mark_measured(group)

    def pool_lanes(group, host, slots, backend=None, cuda=False):
        """Run every slot of one group against the shared queue until the queue has nothing left for it."""
        template = (planning.get('cuda_measure') or {}).get('job') if cuda else None
        held, local_root, retain = {}, None, Event()
        connection = {'remote': None, 'ready': False, 'failed': False}
        connect_lock = Lock()

        def workspace():
            """Reserve and stage this worker only once a lane really has a shard for it."""
            with connect_lock:
                if connection['ready'] or connection['failed']:
                    return connection['remote']
                route = {'lanes': [{'host': host} for _ in range(slots)]}
                while True:
                    with try_admission() as admitted:
                        if admitted:
                            reserve(route, race_stack)
                            break
                    if stop_probe.wait(LOCAL_REDECIDE_SECONDS):
                        connection['failed'] = True
                        pool.retire(group)
                        return None
                held.update((index, lane['reservation']) for index, lane in enumerate(route['lanes']))
                try:
                    connection['remote'] = prepare_remote(host, root, job, job['jobs'], 'rolling', stack,
                                                         retain, cancel=stop_probe)
                except AttemptCanceled:
                    connection['failed'] = True
                    pool.retire(group)
                    return None
                except STAGING_ERRORS as error:
                    stage = error.stage if isinstance(error, StagingFailure) else 'setup'
                    kind = error.kind if isinstance(error, StagingFailure) else failure_kind(error)
                    log(f'[{host["ssh"]}] {stage} failed: {error}')
                    remote_failures.append({'host': host['ssh'], 'stage': stage,
                                            'failure_kind': kind, 'error': str(error)})
                    if kind in ('ssh_unavailable', 'timeout'):
                        unreachable.add(host['ssh'])
                        publish_notice(f'云算力主机 {host["ssh"]} 在运行中断开（{kind}），'
                                       '其余分片改由其他通道执行。')
                    connection['failed'] = True
                    pool.fail(group, str(error))
                    return None
                connection['ready'] = True
                return connection['remote']

        def run_lane(index):
            while not stop_probe.is_set():
                name, stop, _ = pool.claim((group, index))
                if stop:
                    return
                if name is None:
                    # Nothing this lane may take right now: wait for a finish, a new group or a
                    # group whose speed estimate changed, then look again.
                    pool.wait(LOCAL_REDECIDE_SECONDS)
                    continue
                shard = by_id[name]
                remote = connection['remote'] if host['ssh'] == 'local' else workspace()
                if host['ssh'] != 'local' and remote is None:
                    pool.finish((group, index), name, 'failed')
                    return
                try:
                    status = run_shard(host, root, job['shared'], shard, 'rolling', remote, local_root, staging,
                                       held.get(index), cuda=cuda and shard.get('backend') != 'cpu',
                                       cpu_threads=cpu_threads, gpu_backend=backend, cancel=trial_done[name])
                except EXECUTION_ERRORS as error:
                    pool.finish((group, index), name, 'failed')
                    log(f'[{host["ssh"]}/{name}] ended: {type(error).__name__}')
                    return
                if status['state'] == 'succeeded':
                    if save_result(status, staging):
                        group_shards[group] += 1
                    if backend == 'metal':
                        pool.mark_measured(group)
                    elif not pool.measured(group):
                        learn(group, host, status, shard, template if cuda else None)
                    if status.get('command_seconds') and shard['local_seconds'] > 0:
                        if status['host'] == 'local':
                            metrics['overrun'] = max(metrics['overrun'],
                                                     status['command_seconds'] / shard['local_seconds'])
                        else:
                            record_speed(status['host'], shard_class(shard),
                                         status['command_seconds'] / shard['local_seconds'])
                elif status['state'] == 'canceled':
                    canceled.add(name)
                else:
                    record_failure(status)
                    if backend:
                        log(f'[{host["ssh"]}/{name}] {backend} attempt failed; retiring that group')
                        pool.retire(group)
                pool.finish((group, index), name, status['state'])
                shutil.rmtree(staging / name, ignore_errors=True)
                if 'remote_workspace' in status:
                    retain.set()

        with ExitStack() as stack:
            staging = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='.attempt-', dir=results)))
            if host['ssh'] == 'local':
                local_root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            with ThreadPoolExecutor(max_workers=slots) as workers:
                list(workers.map(run_lane, range(slots)))

    def supervise():
        """Find workers, measure the ones this run has not used, and keep their slots in the pool."""
        nonlocal budget, inspection
        if planning.get('defer_probe'):
            # The forecast keeps the job local. Look at workers once a local shard overruns.
            while not worth_rechecking(LOCAL_RECHECK_FACTOR):
                if stop_probe.wait(.1):
                    return
        started = time.monotonic()
        observation = planning.get('observation')
        reused = observation_is_fresh(observation) and set(trial_aliases) <= {
            item['host'] for item in observation['inspection']['machines']}
        inspection = (deepcopy(observation['inspection']) if reused else
                      probe_hosts(local, probe_hosts_for_trial, stop=stop_probe,
                                  local_snapshot=planning.get('local_snapshot'),
                                  timeout=(SSH_PROBE_TIMEOUT_SECONDS if planning.get('defer_probe')
                                           else planning.get('probe_timeout')),
                                  network_job=job if network_affects_plan(job) else None))
        if stop_probe.is_set():
            return
        report.update(probe=inspection, remote_probe_seconds=round(time.monotonic() - started, 3),
                      cuda_hosts=cuda_hosts(inspection['machines']))
        if reused:
            report['remote_probe_reused'] = True
        try:
            availability = check_availability(config, first_check=first_check,
                                              observations=inspection['machines'], wait=False)
            if notice := availability['notice']:
                if (availability['environment_issues'] and not availability['available']
                        and not availability['unchecked']):
                    notice += ' 本次走本机。'
                publish_notice(notice)
        except (OSError, ValueError, TypeError, KeyError):
            pass
        machines = {machine['host']: machine for machine in inspection['machines']}

        def merge_machines(found):
            for machine in found:
                machines[machine['host']] = machine
            ordered, seen = [], set()
            for machine in inspection['machines'] + found:
                name = machine['host']
                if name not in seen:
                    seen.add(name)
                    ordered.append(machines[name])
            inspection['machines'][:] = ordered

        def availability_interval():
            """Look at unusable workers a few times over the work that is left, between 2 and 30 seconds."""
            pending = sum(by_id[name]['local_seconds'] for name in by_id if name not in trial_winners)
            return max(2.0, min(AVAILABILITY_RECHECK_SECONDS, pending / 4))

        def refresh_workers():
            """Probe workers that could not be used; one that comes back joins the pool on its own."""
            stale = [host for host in probe_hosts_for_trial
                     if host['ssh'] in unreachable or not (machines.get(host['ssh']) or {}).get('reachable')]
            occupied = [host for host in probe_hosts_for_trial
                        if (machines.get(host['ssh']) or {}).get('reachable')
                        and not machines[host['ssh']].get('available_slots')]
            if not stale and not occupied:
                return None
            changed = False
            try:
                if stale:
                    found = probe_hosts(local, stale, include_local=False, connectivity_only=True,
                                        stop=stop_probe, timeout=SSH_PROBE_TIMEOUT_SECONDS)['machines']
                    merge_machines(found)
                    for machine in found:
                        if machine['reachable']:
                            unreachable.discard(machine['host'])
                    changed = any(machine['reachable'] for machine in found)
                    back = [host for host in stale if machines[host['ssh']].get('reachable')]
                    if back:
                        # A worker that just came back needs its capacity, not only its connection.
                        merge_machines(probe_hosts(local, back, include_local=False, stop=stop_probe,
                                                   timeout=SSH_PROBE_TIMEOUT_SECONDS)['machines'])
                if occupied:
                    found = probe_hosts(local, occupied, include_local=False, stop=stop_probe,
                                        timeout=SSH_PROBE_TIMEOUT_SECONDS)['machines']
                    merge_machines(found)
                    changed = changed or any(machine.get('available_slots') for machine in found)
            except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
                return None
            if not changed:
                return None
            try:
                return check_availability(config, observations=inspection['machines'], wait=False)['notice']
            except (OSError, ValueError, TypeError, KeyError):
                return None
        if sample_aliases:
            sample_hosts = [host for host in probe_hosts_for_trial if host['ssh'] in sample_aliases]
            samples, budget = calibrate_workers(root, job, sample_hosts, inspection, budget,
                                                started + planning['probe_timeout'], stop_probe,
                                                still_enabled=still_enabled)
            report['calibration'] = {'workers': samples}
            for shard in job['jobs']:
                for alias, sample in samples.items():
                    if sample['state'] == 'measured':
                        seconds = (shard['local_seconds'] * sample['command_seconds']
                                   / job['calibration']['local_seconds'])
                        if math.isfinite(seconds) and seconds > 0:
                            shard['worker_seconds'].setdefault(alias, seconds)
        template = (planning.get('cuda_measure') or {}).get('job')
        device = {True: {shard['id']: shard for shard in template['jobs']} if template else {},
                  False: by_id}

        def duration_for(host, gpu):
            view = device[gpu]

            def duration(name):
                shard = view.get(name)
                if shard is None:
                    return None
                if shard_class(shard) == 'cpu' and not speed_measured(host, shard):
                    return None  # A guessed CPU speed never takes CPU-only work from a measured lane.
                return compute_seconds(host, shard) + overhead(host, shard, 'rolling', max(1, host['slots']))
            return duration

        registered = set()
        next_availability = time.monotonic() + availability_interval()
        while not stop_probe.is_set() and not pool.finished():
            pending = [by_id[name] for name in by_id if name not in trial_winners]
            if not pending:
                return
            if time.monotonic() >= next_availability:
                if notice := refresh_workers():
                    publish_notice(notice)
                next_availability = time.monotonic() + availability_interval()
            probe_job = template or {**job, 'jobs': pending}
            try:
                available = available_workers(probe_hosts_for_trial, inspection, probe_job, prune=True)
            except (OSError, ValueError, TypeError, KeyError):
                return
            for name in list(registered):
                if not pool.groups.get(name, {}).get('active', True):
                    registered.discard(name)  # A dropped worker that comes back may join again.
            for host in available:
                name = host['ssh']
                if name in registered or not still_enabled(name):
                    continue
                gpu = bool(template is not None and 'cuda' in host['tags'])
                view = device[gpu]
                slots = max(1, host['slots'])
                measured = all(name in shard.get('worker_seconds', {}) for shard in view.values())
                pool.register(name, slots, duration_for(host, gpu), measured)
                registered.add(name)
                metrics['remote'] = True
                log(f'[{name}] pool lane: {slots} slot(s), {"measured" if measured else "unmeasured"}')
                Thread(target=pool_lanes, args=(name, host, slots, None, gpu), daemon=True).start()
            metrics['overrun'] = max(metrics['overrun'], local_overrun())
            stop_probe.wait(LOCAL_REDECIDE_SECONDS)

    def execute_round(batch, route):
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
                staging = results
                try:
                    if name == 'local':
                        local = Path(stack.enter_context(tempfile.TemporaryDirectory()))
                        remote = None
                    else:
                        local = None
                        log(f'[{name}] staging {len(shards)} job(s)')
                        options = {'recheck': tuple(lane['reservation'] for lane in lanes)} if (
                            report.get('remote_probe_reused') and not replans) else {}
                        remote = prepare_remote(host, root, batch, batch['jobs'] if rolling else shards,
                                                route['transfer'], stack, retain, **options)
                except AttemptCanceled:
                    return [], [], []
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
                        if not still_enabled(name):
                            removed.set()
                            unavailable.set()
                            break
                        shard = dispatcher.claim(index) if rolling else next(fixed, None)
                        if shard is None:
                            break
                        status = run_shard(host, root, batch['shared'], shard, route['transfer'],
                                           remote, local, staging, lane.get('reservation'),
                                           cuda='cuda' in batch['requires'] and shard.get('backend') != 'cpu',
                                           cpu_threads=cpu_threads,
                                           gpu_backend=lane.get('backend'))
                        if lane.get('backend') and status['state'] not in ('succeeded', 'canceled'):
                            log(f'[{name}/{shard["id"]}] {lane["backend"]} attempt failed; stopping that lane')
                            break
                        if rolling:
                            dispatcher.observe(index, shard, status)
                        if (status['state'] == 'succeeded' and status['host'] != 'local'
                                and status.get('command_seconds') and shard['local_seconds'] > 0):
                            record_speed(status['host'], shard_class(shard),
                                         status['command_seconds'] / shard['local_seconds'])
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

                with ThreadPoolExecutor(max_workers=len(lanes)) as workers:
                    statuses = [status for lane in workers.map(run_lane, entries) for status in lane]
                failures = [status for status in statuses if status['state'] == 'not_started' or
                            (unavailable.is_set() and status['state'] in ('unknown', 'result_unavailable'))]
                if removed.is_set():
                    failures.append(withdrawn)
                return [status for status in statuses if status['state'] not in ('not_started', 'canceled')], failures, [
                    status['id'] for status in statuses if status['state'] == 'canceled']

        with ThreadPoolExecutor(max_workers=len(groups)) as workers:
            rounds = [workers.submit(run_group, entries) for entries in groups.values()]
            outcomes = [future.result() for future in as_completed(rounds)]
        return outcomes, dispatcher.additional_cost if dispatcher else 0

    remaining_hosts = hosts
    statuses, replans = {}, []
    batch, route = job, selected
    if probe_hosts_for_trial or metal_race:
        pool = WorkPool(job['jobs'])
        # Run as many local lanes as the plan reported, so the estimate and the queue agree.
        planned = sum(1 for lane in selected['lanes'] if lane['host']['ssh'] == 'local')
        slots = max(1, planned or local.get('slots') or 1)

        def local_duration(name):
            shard = by_id[name]
            # Metal on the same machine is far faster than the CPU path, so CPU lanes take only the
            # shards Metal cannot run while that group is active. If Metal fails, they take over.
            if metal_race and shard.get('backend') != 'cpu' and pool.groups.get('metal', {}).get('active'):
                return None
            return shard['local_seconds']

        def metal_duration(name):
            return None if by_id[name].get('backend') == 'cpu' else by_id[name]['local_seconds']

        pool.register('local', slots, local_duration, True)
        if metal_race:
            pool.register('metal', 1, metal_duration, False)
            Thread(target=pool_lanes, args=('metal', {**local, 'slots': 1}, 1, 'metal'), daemon=True).start()
        with ExitStack() as race_stack:
            supervisor = Thread(target=supervise, daemon=True)
            supervisor.start()
            try:
                pool_lanes('local', {**local, 'slots': slots}, slots)
            finally:
                stop_probe.set()
                for event in trial_done.values():
                    event.set()
                supervisor.join()
        statuses.update(trial_winners)
        statuses.update((name, save_status(status)) for name, status in local_failures.items()
                        if name not in statuses)
        reason = remote_failures[-1]['error'] if remote_failures else 'No lane delivered this shard'
        for shard in job['jobs']:
            if shard['id'] not in statuses:
                statuses[shard['id']] = save_status({'id': shard['id'], 'host': None, 'exit_code': None,
                                                     'state': 'not_started', 'error': reason})
        cuda = any(status.get('backend_reported') == 'cuda' for status in trial_winners.values())
        switch.update(backend='cuda' if cuda else 'cpu', reason='shared work queue',
                      winners=sorted(name for name, status in trial_winners.items() if status['host'] != 'local'),
                      canceled=sorted(canceled), finished=dict(sorted(group_shards.items())))
        if metrics['overrun'] > 1 and metrics['remote']:
            switch['local_overrun'] = round(metrics['overrun'], 3)
        if remote_failures:
            switch['failures'] = remote_failures
        log('Pool: ' + json.dumps(switch, ensure_ascii=False))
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
        if budget is not None:
            budget = max(0, budget - route['estimated_cost'] - additional_cost)
        pending = [shard for shard in job['jobs'] if shard['id'] not in statuses]
        if not pending:
            break
        failed_hosts = {failure['host'] for failure in failures}
        remaining_hosts = [host for host in remaining_hosts if
                           host['ssh'] not in failed_hosts and still_enabled(host['ssh'])
                           and calibrated_for(host, pending)]
        batch = {**job, 'jobs': pending}
        retry = {'failures': failures, 'jobs': [shard['id'] for shard in pending]}
        replans.append(retry)
        try:
            if sample_worker:
                raise ValueError('Pinned sample requires the original SSH worker')
            if not failed_hosts or 'local' in failed_hosts:
                raise ValueError('No safe route for work that has not started')
            inspection = (probe_hosts(local, remaining_hosts, include_local=False,
                                      network_job=batch if network_affects_plan(batch) else None)
                          if remaining_hosts else None)
            with admission(bool(remaining_hosts)):
                available = available_workers(remaining_hosts, inspection, batch, prune=True) if inspection else []
                if inspection:
                    retry['probe'] = inspection
                try:
                    route = plan(batch, local_for_job(local, batch)[0], available, budget, saving, dynamic)[0]
                except NoEligiblePlan:
                    if cpu_fallback is None:
                        raise
                    # Keep staged inputs and restore the original CPU timings for pending shards.
                    cpu_shards = {shard['id']: shard for shard in cpu_fallback['jobs']}
                    batch = {**batch, 'requires': cpu_fallback['requires'], 'jobs': [
                        {**shard, **{key: cpu_shards[shard['id']][key]
                                     for key in ('local_seconds', 'worker_seconds')}}
                        for shard in pending]}
                    route = plan(batch, local_for_job(local, batch)[0], [], budget, saving, dynamic)[0]
                    retry['backend'] = 'cpu'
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

    if probe_hosts_for_trial and first_check and 'notice' not in report:
        try:
            notice = check_availability(config, probe_remote=False, first_check=True, wait=False)['notice']
            if notice:
                publish_notice(notice)
        except (OSError, ValueError, TypeError, KeyError):
            pass
    finished = [statuses[key] for key in sorted(statuses)]
    summary = {'directory': str(results), 'elapsed_seconds': round(time.monotonic() - start, 3),
               'selected': public(selected), 'jobs': finished, 'replans': replans}
    summary['planning_seconds'] = report['planning_seconds']
    if 'estimated_delivery_seconds' in report:
        summary['estimated_delivery_seconds'] = report['estimated_delivery_seconds']
    summary['total_seconds'] = round(summary['planning_seconds'] + summary['elapsed_seconds'], 3)
    if switch:
        summary['switch'] = switch
    for key in ('probe', 'notice', 'background_evaluation', 'remote_probe_seconds', 'remote_probe_reused',
                'calibration', 'uncalibrated_workers', 'task_structure', 'cuda_hosts', 'backend',
                'cuda_local_reference_provisional', 'backend_comparison', 'cuda_measurement'):
        if key in report:
            summary[key] = report[key]
    gpu_reported = {item.get('backend_reported') for item in finished} & GPU_BACKENDS
    if summary.get('backend') == 'cpu' and gpu_reported:
        summary['backend'] = 'mixed'
    if metal_race:
        summary['local_gpu'] = {'backend': 'metal',
                                'won': sorted(item['id'] for item in finished if item.get('backend_reported') == 'metal')}
    summary['remaining_estimated_budget'] = budget
    return summary


def stage_inputs(root, stage_root, job, parent_status):
    def link(source, destination):
        destination.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(source, destination)
        except OSError:
            shutil.copy2(source, destination)

    static = set(job['shared']) | {name for shard in job['jobs'] for name in shard['inputs']}
    if job.get('calibration'):
        static.update(job['calibration']['inputs'])
    for name in sorted(static):
        link(regular(root, name), stage_root / name)
    generated = Path(tempfile.mkdtemp(prefix='.generated-', dir=stage_root))
    for shard in job['jobs']:
        sources = {}
        for index, (name, (parent, output)) in enumerate(shard['from_jobs'].items()):
            source = regular(Path(parent_status[parent]['outputs']), output)
            destination = generated / shard['id'] / str(index)
            link(source, destination)
            sources[name] = str(destination.relative_to(stage_root))
            shard['input_bytes'] += source.stat().st_size + 512
        shard['inputs'] = [*shard['inputs'], *sources]
        shard['_input_sources'] = sources


def execute_graph(root, job, selected, output, report, policy, reservations, *, config=None,
                  allow_cloud=False, first_check=False, planning=None):
    output.mkdir(exist_ok=True, parents=True)
    results = Path(tempfile.mkdtemp(prefix='run-', dir=output)).resolve()
    with run_directory_lock(results):
        record_json(results / '.task-structure.json', report['task_structure'])
        return execute_stages(root, job, selected, results, report, policy, reservations, config=config,
                              allow_cloud=allow_cloud, first_check=first_check, planning=planning)


def execute_stages(root, job, selected, results, report, policy, reservations, *, config, allow_cloud, first_check, planning):
    started = time.monotonic()
    progress = results / '.status'
    progress.mkdir()
    completed, reports = {}, []
    initial_report = report
    local, hosts, budget, saving, dynamic = policy
    config = default_profile(config)

    def skip(shard, reason):
        status = {'id': shard['id'], 'host': None, 'exit_code': None, 'state': 'not_started', 'error': reason}
        completed[shard['id']] = status
        pending = progress / (shard['id'] + '.tmp')
        pending.write_text(json.dumps(status) + '\n')
        pending.replace(progress / (shard['id'] + '.json'))

    for index, stage in enumerate(job['_stages']):
        stage_started = time.monotonic()
        runnable = []
        for shard in stage:
            blocked = [parent for parent in shard['depends_on'] if completed[parent]['state'] != 'succeeded']
            if blocked:
                skip(shard, 'Failed dependencies: ' + ', '.join(blocked))
            else:
                runnable.append(shard)
        if not runnable:
            continue
        batch = {**job, 'jobs': deepcopy(runnable)}
        enabled = active_worker_names(config) if index and config is not None else None
        current_hosts = hosts if enabled is None else [host for host in hosts if host['ssh'] in enabled]
        current_policy = (local, current_hosts, budget, saving, dynamic)
        with ExitStack() as stack:
            batch_root = root
            if any(shard['from_jobs'] for shard in runnable):
                batch_root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='inputs-', dir=results)))
                stage_inputs(root, batch_root, batch, completed)
            current_reservations = reservations
            if index:
                planning = {}
                current_reservations = stack.enter_context(ExitStack())
                try:
                    selected, report, batch = plan_stage(batch, config, allow_cloud, None, False, current_policy,
                        current_reservations, False, True, planning)
                except NoEligiblePlan as error:
                    for shard in runnable:
                        skip(shard, str(error))
                    continue
            else:
                # The initial plan already holds references to the validated first-stage shards.
                batch['jobs'] = runnable
                if report['backend'] in ('cuda', 'mixed') and 'cuda' not in batch['requires']:
                    batch['requires'] = [*batch['requires'], 'cuda']
            result = execute_shards(batch_root, batch, selected, results, report, current_policy, None,
                                    current_reservations, config=config, first_check=first_check and index == 0,
                                    planning=planning)
        completed.update((item['id'], item) for item in result['jobs'])
        stage_report = {key: result[key] for key in ('jobs', 'selected', 'backend', 'elapsed_seconds',
            'planning_seconds', 'estimated_delivery_seconds', 'probe', 'cuda_hosts', 'switch', 'replans',
            'cuda_local_reference_provisional', 'backend_comparison') if key in result}
        stage_report['input_bytes'] = batch['shared_bytes'] + sum(shard['input_bytes'] for shard in batch['jobs'])
        stage_report['wall_seconds'] = round(time.monotonic() - stage_started, 3)
        reports.append(stage_report)
        budget = result['remaining_estimated_budget']
    elapsed = round(time.monotonic() - started, 3)
    summary = {'directory': str(results), 'elapsed_seconds': elapsed,
        'total_seconds': round(elapsed + initial_report['planning_seconds'], 3),
        'planning_seconds': initial_report['planning_seconds'], 'task_structure': initial_report['task_structure'],
        'selected': initial_report['selected'], 'initial_stage_only': True, 'stages': reports,
        'jobs': [completed[name] for name in sorted(completed)],
        'cuda_hosts': sorted({name for stage in reports for name in stage['cuda_hosts']})}
    if 'notice' in report:
        summary['notice'] = report['notice']
    elif 'notice' in initial_report:
        summary['notice'] = initial_report['notice']
    return write_summary(results, summary)


def summary_exit_code(summary):
    return int(summary.get('interrupted_execution', False) or
               any(item['state'] != 'succeeded' for item in summary['jobs']))


def write_summary(results, summary):
    target = results / 'summary.json'
    pending = target.with_suffix('.tmp')
    pending.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    pending.replace(target)
    for item in summary['jobs']:
        if item['state'] in ('succeeded', 'failed'):
            clear_recovery(results / '.recovery' / (item['id'] + '.json'))
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return summary_exit_code(summary)


def recover_shards(results, config):
    """Retrieve existing remote results without ever submitting a shard command."""
    configured = default_profile(config)
    _, hosts, *_ = read_profile(configured, True)
    available = {host['ssh']: host for host in hosts}
    summary_path = results / 'summary.json'
    summary = (json.loads(summary_path.read_text()) if summary_path.is_file() else
               {'directory': str(results), 'interrupted_execution': True})
    progress = results / '.status'
    statuses = {path.stem: json.loads(path.read_text()) for path in progress.glob('*.json')}
    notes = recovery_files(results)
    if not notes:
        raise ValueError('No recoverable cloud shards in this run')
    for note in notes:
        name = note.stem
        if statuses.get(name, {}).get('state') in ('succeeded', 'failed'):
            continue
        status = dict(statuses.get(name, {'id': name, 'exit_code': None, 'state': 'unknown'}))
        statuses[name] = status
        try:
            record = json.loads(note.read_text())
            status['host'] = record['host']
            work, token = record['workspace'], record['token']
            if (not ID.fullmatch(name) or not re.fullmatch(r'[a-f0-9]{32}', token) or
                    not re.fullmatch(r'/(?:[^\r\n]*/)?\.cloud-compute\.[A-Za-z0-9]+/jobs/' + re.escape(name), work)):
                raise ValueError('Invalid remote recovery receipt')
            status['remote_workspace'] = work
            host = available.get(record['host'])
            if host is None or record['host'] not in active_worker_names(configured):
                raise ValueError('The original worker is no longer enabled in the local profile')
            receipt = f'../.run-{token}/exit'
            command = remote_cd(work, f'if [ -f {receipt} ]; then cat {receipt}; fi')
            response = ssh(host, command, capture_output=True, text=True, check=True).stdout.strip()
            if not response:
                raise ValueError('No exit receipt yet. Check again after the remote command finishes.')
            code = int(response)
            status.update(exit_code=code, state='failed' if code else 'result_unavailable')
            if not code:
                outputs = paths(record['outputs'], 'recovery outputs')
                target = results / name
                if outputs:
                    with tempfile.TemporaryDirectory(dir=results, prefix='.recover-') as staging:
                        collected = Path(staging) / name
                        download(host, work, outputs, collected, partial=note.with_suffix('.part'))
                        if expected := record['requested_backend']:
                            with (collected / BACKEND_REPORT).open('rb') as handle:
                                if handle.read(16).strip() != expected.encode('ascii'):
                                    raise ValueError('Recovered backend report does not match the requested backend')
                            status['backend_reported'] = expected
                        shutil.rmtree(target, ignore_errors=True)
                        collected.replace(target)
                    status['outputs'] = str(target)
                status['state'] = 'succeeded'
            for key in ('error', 'failure_kind', 'stage'):
                status.pop(key, None)
            if code:
                status.update(stage='command', failure_kind='script_exit')
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError, tarfile.TarError) as error:
            status['recovery_error'] = str(error)
        else:
            status['recovered'] = True
            status.pop('recovery_error', None)
        record_json(progress / note.name, status)
    summary['jobs'] = [statuses[name] for name in sorted(statuses)]
    for stage in summary.get('stages', []):
        stage['jobs'] = [statuses[item['id']] for item in stage['jobs']]
    if summary.get('interrupted_execution'):
        recorded = results / '.task-structure.json'
        if recorded.is_file():
            structure = json.loads(recorded.read_text())
            summary['task_structure'] = structure
            expected = {name for stage in structure['stages'] for name in stage}
            missing = sorted(expected - statuses.keys())
            if missing:
                summary['unrecorded_shards'] = missing
            else:
                summary.pop('unrecorded_shards', None)
                summary.pop('interrupted_execution')
    return write_summary(results, summary)


def probe_candidates(job, local, hosts, budget, saving, dynamic, worker, local_route, *, background=False,
                     deferral=None):
    required = set(job['requires'])
    eligible = [host for host in hosts if required <= set(host['tags']) and (worker is None or host['ssh'] == worker)]
    if not eligible or worker or local_route is None:
        return eligible, None
    selected, timeout = forecast_candidates(job, local, eligible, budget, saving, dynamic, local_route)
    if not selected and background:
        # The local run starts at once either way. Keep the workers for a deferred background check,
        # so a local run that overruns its declared time can still move to them.
        if deferral is not None:
            deferral['defer'] = True
        return eligible, SSH_PROBE_TIMEOUT_SECONDS
    return selected, timeout


def forecast_candidates(job, local, eligible, budget, saving, dynamic, local_route):
    if any(not shard['local_seconds'] for shard in job['jobs']):
        return [], None
    if job.get('optimize') == 'fastest':
        saving = 0
        if network_affects_plan(job):
            baseline = local_route['estimated_seconds']
            # Transfer rates can change. Exclude workers only when compute and setup already lose.
            eligible = [host for host in eligible if any(
                command_fits(host, shard) and host['setup_seconds'] + compute_seconds(host, shard) < baseline
                for shard in job['jobs'])]
            return eligible, baseline / 4
        if len(job['jobs']) > 1:
            # A greedy forecast can miss a split. Only skip a worker if even its fastest
            # eligible shard alone cannot beat the local route under the configured rates.
            baseline = local_route['estimated_seconds']
            eligible = [host for host in eligible if any(
                command_fits(host, shard) and
                worker_startup(host, job) +
                compute_seconds(host, shard) + overhead(host, shard, 'bulk', 1) < baseline
                for shard in job['jobs'])]
            return eligible, baseline / 4
    # Use registered transfer rates and capacity ceilings, before incurring a live probe.
    forecast = [{**host, 'slots': host.get('slots') or min(128, len(job['jobs']))} for host in eligible]
    if len(job['jobs']) == 1:
        # A single shard cannot use multiple workers. Do not spend the probe budget on slower ones.
        forecast = [host for host in forecast if plan(
            job, local, [host], budget, saving, dynamic, probe_seconds=host['transfer_seconds'])[0]['mode'] != 'local']
        if not forecast:
            return [], None
        aliases = {host['ssh'] for host in forecast}
        eligible = [host for host in eligible if host['ssh'] in aliases]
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
    root, job = read_job(manifest)
    if job_ids:
        missing = set(job_ids) - {item['id'] for item in job['jobs']}
        if missing:
            raise ValueError(f'Unknown job IDs: {sorted(missing)}')
        wanted = set(job_ids)
        for stage in reversed(task_stages(job['jobs'])):
            for shard in stage:
                if shard['id'] in wanted:
                    wanted.update(shard['depends_on'])
        job['jobs'] = [item for item in job['jobs'] if item['id'] in wanted]
    stages = task_stages(job['jobs'])
    if len(stages) > 1 and sample_worker is not None:
        raise ValueError('A pinned sample must be independent')
    policy = policy or read_profile(default_profile(config), allow_cloud)
    first = {**job, 'jobs': stages[0]}
    selected, report, chosen_job = plan_stage(first, config, allow_cloud, sample_worker, check_hosts,
        policy, reservations, first_check, start_local, planning, observation)
    report['task_structure'] = task_structure(stages)
    if len(stages) > 1:
        report['initial_stage_only'] = True
        report['initial_stage_estimated_delivery_seconds'] = report.pop('estimated_delivery_seconds', None)
        job['_stages'] = [chosen_job['jobs'], *stages[1:]]
    else:
        job = chosen_job
    return root, job, selected, report


def plan_stage(job, config, allow_cloud, sample_worker, check_hosts, policy, reservations,
               first_check, start_local, planning, observation=None):
    def choose(batch, start, cpu_job=None, *, hold=reservations):
        return plan_independent(batch, config, allow_cloud, sample_worker, check_hosts, policy,
                                hold, first_check, start, planning, observation, cpu_job=cpu_job)

    automatic_cuda = [shard for shard in job['jobs'] if shard.get('backend') != 'cpu']
    if (job.get('backend') == 'auto' and 'cuda' in job['gpu_backends'] and 'cuda' not in job['requires']
            and sample_worker is None and automatic_cuda):
        # See which authorized workers can run this known CUDA-capable script. A probe
        # for CPU timings must not screen out a machine's CUDA implementation.
        shards = [{**shard, 'local_seconds': shard.get('cuda_local_seconds', shard['local_seconds']),
                   'worker_seconds': shard['cuda_worker_seconds']} if shard.get('backend') != 'cpu' else shard
                  for shard in job['jobs']]
        candidate = {**job, 'jobs': shards, 'requires': [*job['requires'], 'cuda']}
        candidate.pop('calibration', None)  # Its declared CPU reference is for the CPU route.
        try:
            # Reserve only the route that is used. A comparison route that loses would otherwise keep
            # this run's own claim on the workers and hide their capacity from the background check.
            selected, report = choose(candidate, False, cpu_job=job, hold=None)
        except NoEligiblePlan:
            pass
        else:
            if not all('cuda_local_seconds' in shard for shard in automatic_cuda):
                report['cuda_local_reference_provisional'] = True
            if report['backend'] != 'cpu':
                if planning is not None:
                    planning['cpu_fallback'] = job
                if reservations is not None:
                    with admission(True):
                        reserve(selected, reservations)
                return selected, report, candidate
            unmeasured = [name for name in report['cuda_hosts'] if name != 'local' and not all(
                name in shard['cuda_worker_seconds'] for shard in automatic_cuda)]
            measure = bool(start_local and job.get('restart_safe') and planning is not None and unmeasured)
            if measure or (selected['mode'] == 'local' and start_local and job.get('restart_safe')
                           and job.get('calibration')):
                # Launch the local job at once. Calibration and CUDA measurement run beside it, and
                # pending work moves only when the measured route beats what is left locally.
                if measure:
                    planning['cuda_measure'] = {'job': candidate, 'hosts': tuple(unmeasured)}
                selected, cpu_report = choose(job, start_local)
                for key in ('notice', 'probe', 'backend_comparison', 'cuda_local_reference_provisional'):
                    if key in report:
                        cpu_report.setdefault(key, report[key])
                cpu_report['cuda_hosts'] = sorted(set(cpu_report['cuda_hosts']) | set(report['cuda_hosts']))
                for key in ('planning_seconds', 'estimated_delivery_seconds'):
                    if key in cpu_report:
                        cpu_report[key] = round(cpu_report[key] + report['planning_seconds'], 3)
                report = cpu_report
            elif reservations is not None:
                with admission(True):
                    reserve(selected, reservations)
            return selected, report, job
    selected, report = choose(job, start_local)
    return selected, report, job


def plan_independent(job, config, allow_cloud, sample_worker, check_hosts, policy, reservations,
                     first_check, start_local, planning, observation=None, *, cpu_job=None):
    started = time.monotonic()
    local_profile, configured, budget, saving, dynamic = policy
    local, _, local_snapshot = local_for_job(local_profile, job)
    cpu_local = None
    cpu_baseline = None
    if cpu_job is not None and set(cpu_job['requires']) <= set(local_profile['tags']):
        cpu_local, _, _ = local_for_job(local_profile, cpu_job)
        if all(shard['local_seconds'] > 0 for shard in cpu_job['jobs']):
            cpu_baseline = schedule(cpu_job, [cpu_local], 'rolling')
    if 'cuda' in job['requires']:
        # Evaluate configured hosts provisionally, then require a live driver observation.
        configured = [{**host, 'tags': sorted(set(host['tags']) | {'cuda'})} for host in configured]
    local_route = (schedule(job, [local], 'rolling') if set(job['requires']) <= set(local['tags']) else None)
    background_possible = bool(start_local and local_route and sample_worker is None and job.get('restart_safe'))
    deferral = {}
    hosts, probe_timeout = (probe_candidates(job, local, configured, budget, saving, dynamic, sample_worker,
                                             local_route, background=background_possible, deferral=deferral)
                            if allow_cloud else ([], None))
    deferred = deferral.get('defer', False) and not (planning or {}).get('cuda_measure')
    if hosts and cpu_baseline and cpu_baseline['within_timeouts'] and not deferred:
        # A deferred probe runs only after the local estimate proved too low, so it keeps the full timeout.
        cpu_probe_budget = cpu_baseline['estimated_seconds'] / 4
        probe_timeout = cpu_probe_budget if probe_timeout is None else min(probe_timeout, cpu_probe_budget)
    uncalibrated = []
    if allow_cloud and job.get('optimize') == 'fastest' and local_route and sample_worker is None:
        baseline = local_route['estimated_seconds']
        uncalibrated = [host for host in configured if
                        set(job['requires']) <= set(host['tags']) and
                        host['setup_seconds'] + host['transfer_seconds'] < baseline and
                        any(host['ssh'] not in shard['worker_seconds'] for shard in job['jobs'])]
        sample = job.get('calibration')
        if sample and uncalibrated and start_local and planning is not None and all(
                shard['local_seconds'] > 0 for shard in job['jobs']):
            # Keep the local head start. Skip samples whose measured local cost and startup
            # leave no time to evaluate or switch before the local route finishes.
            candidates = [host for host in uncalibrated if
                          sample['local_seconds'] + host['setup_seconds'] + host['transfer_seconds'] < baseline / 4]
            if candidates:
                by_alias = {host['ssh']: host for host in hosts + candidates}
                hosts, probe_timeout = list(by_alias.values()), min(baseline / 4, SSH_PROBE_TIMEOUT_SECONDS)
                planning['calibrate_workers'] = tuple(host['ssh'] for host in candidates)
                deferred = False  # Calibration needs the workers early.
    key = hashlib.sha256(json.dumps((job, policy, check_hosts, sample_worker, tuple(host['ssh'] for host in hosts)),
                                   sort_keys=True).encode()).hexdigest() if hosts and (planning is not None or observation) else None
    reuse = bool(key and observation_is_fresh(observation) and observation['key'] == key)
    background = bool(start_local and hosts and local_route and sample_worker is None and job.get('restart_safe'))
    if background and planning is not None:
        planning.update(trial_aliases=tuple(host['ssh'] for host in hosts), probe_timeout=probe_timeout,
                        local_snapshot=local_snapshot, defer_probe=deferred)
    if background:
        hosts = []
    running = reservations is not None
    probe_start = time.monotonic()
    if reuse and not background:
        inspection = deepcopy(observation['inspection'])
    else:
        inspection = (probe_hosts(local, hosts, local_snapshot=None if check_hosts else local_snapshot,
                                  timeout=probe_timeout,
                                  network_job=job if network_affects_plan(job) else None)
                      if hosts or check_hosts else None)
    probe_seconds = (observation['seconds'] if reuse else time.monotonic() - probe_start) if hosts else 0
    if planning is not None:
        if reuse:
            planning['observation'] = observation
        elif hosts:
            planning['observation'] = {'key': key, 'measured_at': probe_start, 'seconds': probe_seconds,
                                       'inspection': deepcopy(inspection)}
    cuda_comparison = None
    with admission(running and bool(hosts)):
        observations = inspection['machines'] if inspection else []
        probed_hosts = hosts
        if hosts:
            hosts = available_workers(hosts, inspection, job, prune=running)
        try:
            selected, candidates, baseline, estimated = plan(
                job, local, hosts, budget, saving, dynamic, worker=sample_worker, probe_seconds=probe_seconds)
        except NoEligiblePlan as error:
            if cpu_local is None:
                raise plan_error(error, inspection, local_snapshot.get('capacity_state'), config, allow_cloud) from error
            selected = None
        if cpu_local is not None:
            cpu_hosts = available_workers(probed_hosts, deepcopy(inspection), cpu_job, prune=running) if probed_hosts else []
            try:
                cpu_plan = plan(cpu_job, cpu_local, cpu_hosts, budget, saving, dynamic, probe_seconds=probe_seconds)
            except NoEligiblePlan as error:
                if selected is None:
                    raise plan_error(error, inspection, local_snapshot.get('capacity_state'), config, allow_cloud) from error
            else:
                cpu_route, _, _, cpu_estimated = cpu_plan
                cuda_comparison = {'cpu_seconds': modeled_seconds(cpu_route, probe_seconds) if cpu_estimated else None,
                                   'cuda_seconds': modeled_seconds(selected, probe_seconds) if selected else None}
                if selected is None or (cpu_estimated and cuda_comparison['cpu_seconds'] < cuda_comparison['cuda_seconds']):
                    selected, candidates, baseline, estimated = cpu_plan
                    job = cpu_job
        if background and 'optimality' in selected:
            selected = {key: value for key, value in selected.items() if key != 'optimality'}
        if running:
            reserve(selected, reservations)
    baseline_seconds = baseline['estimated_seconds'] if baseline and estimated else None
    cloud_seconds = probe_seconds if selected['mode'] != 'local' else 0
    report = {'selected': public(selected), 'candidates': [public(item) for item in candidates],
              'estimates_complete': estimated, 'local_baseline_seconds': baseline_seconds,
              'remote_probe_seconds': round(probe_seconds, 3),
              'estimated_saving': (1 - (selected['estimated_seconds'] + cloud_seconds) / baseline_seconds
                                   if baseline_seconds else None)}
    if cuda_comparison is not None:
        report['backend_comparison'] = cuda_comparison
    if uncalibrated:
        report['uncalibrated_workers'] = [host['ssh'] for host in uncalibrated]
    if inspection:
        report['probe'] = inspection
    if reuse and not background:
        report['remote_probe_reused'] = True
    live = bool(hosts or (inspection and any(item['host'] != 'local' for item in observations)))
    if allow_cloud or (not background and (inspection or local_snapshot.get('cuda_devices'))):
        # Record configuration changes without SSH when the forecast already rules out cloud.
        if not any(item['host'] == 'local' for item in observations) and 'cuda_devices' in local_snapshot:
            observations = [*observations, {'host': 'local', 'reachable': True, **local_snapshot}]
        try:
            availability = check_availability(config, probe_remote=live, first_check=first_check,
                                              observations=observations, wait=False, report_cloud=allow_cloud)
        except (OSError, ValueError, TypeError, KeyError):
            availability = {}
        if availability.get('environment_issues'):
            report['notice'] = availability['notice']
            report['issues'] = availability['issues']
            if selected['mode'] == 'local' and not background:
                report['notice'] += ' 本次走本机。'
        elif not background and availability.get('notice') and (live or first_check or availability['config_changed']
                                                                 or availability['cuda_hosts']):
            report['notice'] = availability['notice']
    observed = (inspection or {}).get('machines', [])
    if not any(item['host'] == 'local' for item in observed):
        observed = [*observed, {'host': 'local', 'reachable': True, **local_snapshot}]
    report['cuda_hosts'] = cuda_hosts(observed)
    report['backend'] = 'cpu'
    if 'cuda' in job['requires']:
        report['backend'] = 'mixed' if any(shard.get('backend') == 'cpu' for shard in job['jobs']) else 'cuda'
    report['planning_seconds'] = round(time.monotonic() - started, 3)
    if job.get('optimize') == 'fastest' and estimated:
        # Include the probe once, even when submit and the worker reuse the same observation.
        before_runner = probe_seconds if reuse and not background else 0
        report['estimated_delivery_seconds'] = round(
            before_runner + report['planning_seconds'] + selected['estimated_seconds'], 3)
    if background:
        report['background_evaluation'] = True
    return selected, report


def plan_error(error, inspection, local_state=None, config=None, allow_cloud=False):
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
    if allow_cloud:
        profile = {}
        try:
            if configured := default_profile(config):
                profile = json.loads(configured.read_text())
        except (OSError, ValueError):
            pass
        issues = environment_issues(profile if isinstance(profile, dict) else {}, (inspection or {}).get('machines'))
        if issues:
            details.append(environment_notice(issues))
    if unavailable:
        details.append(f'Unavailable SSH workers: {", ".join(unavailable)}.')
    if capped:
        details.append(f'Concurrency limit reached: {", ".join(capped)}.')
    if reserved:
        details.append(f'Available capacity already reserved: {", ".join(reserved)}.')
    if constrained:
        details.append(f'Insufficient resource headroom: {", ".join(constrained)}.')
    no_cuda = [item['host'] for item in (inspection or {}).get('machines', [])
               if item.get('capacity_state') == 'cuda_unavailable']
    if no_cuda:
        details.append(f'CUDA unavailable: {", ".join(no_cuda)}.')
    if local_state == 'cuda_memory_insufficient':
        details.append('Local CUDA device has insufficient total VRAM.')
    undersized = [item['host'] for item in (inspection or {}).get('machines', [])
                  if item['host'] != 'local' and item.get('capacity_state') == 'cuda_memory_insufficient']
    if undersized:
        details.append(f'Insufficient total CUDA VRAM: {", ".join(undersized)}.')
    return type(error)(' '.join([str(error), *details]))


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
    parser.add_argument('mode', choices=('plan', 'run', 'probe', 'check', 'recover'))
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
        if args.mode == 'recover':
            if not args.manifest or not args.allow_cloud:
                parser.error('recover requires a run directory and --allow-cloud')
            results = args.manifest.resolve(strict=True)
            with run_directory_lock(results):
                return recover_shards(results, args.config)
        if args.mode == 'check':
            if args.manifest:
                parser.error('check does not take a manifest')
            print(json.dumps(check_availability(args.config, first_check=args.first_check), ensure_ascii=False))
            return 0
        if args.mode == 'probe':
            if args.manifest:
                parser.error('probe does not take a manifest')
            local, hosts, *_ = read_profile(default_profile(args.config), args.remote)
            result = probe_hosts(local, hosts)
            result['cuda_hosts'] = cuda_hosts(result['machines'])
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0
        if not args.manifest:
            parser.error('plan and run require a manifest')
        started = time.monotonic()
        config = default_profile(args.config)
        policy = read_profile(config, args.allow_cloud)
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
                if '_stages' in job:
                    return execute_graph(root, job, selected, args.output, report, policy, reservations,
                        config=config, allow_cloud=args.allow_cloud, first_check=args.first_check, planning=planning)
                return execute(root, job, selected, args.output, report, policy, args.sample_worker, reservations,
                               config=config, first_check=args.first_check, planning=planning)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    except (ValueError, OSError, KeyError, TypeError) as error:
        log(f'cloud-compute-skill: {error}')
        return 2


if __name__ == '__main__':
    sys.exit(main())
