"""Collect current host capacity without starting workloads."""

import json
import os
from pathlib import Path
import platform
import subprocess


def command(*argv):
    try:
        return subprocess.run(argv, capture_output=True, text=True, check=True, timeout=5).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ''


def read(path):
    try:
        return path.read_text().strip()
    except OSError:
        return ''


def positive_integer(value):
    return int(value) if value.isdigit() and int(value) > 0 else None


def linux_limits():
    cgroups = Path('/sys/fs/cgroup')
    membership = read(Path('/proc/self/cgroup')).splitlines()
    relative = next((line[3:].lstrip('/') for line in membership if line.startswith('0::')), '')
    group = cgroups / relative
    quota = []
    memory = []
    for scope in (group, *group.parents):
        if scope != cgroups and cgroups not in scope.parents:
            break
        limit = read(scope / 'cpu.max').split()
        if len(limit) == 2 and all(positive_integer(item) for item in limit):
            quota.append(int(limit[0]) / int(limit[1]))
        limit = positive_integer(read(scope / 'memory.max'))
        if limit and limit < 2**60:
            memory.append(limit)
    for line in membership:
        fields = line.split(':', 2)
        if len(fields) != 3:
            continue
        _, controllers, relative = fields
        for controller in controllers.split(','):
            for mount in (cgroups / controller, cgroups / controllers):
                scope = mount / relative.lstrip('/')
                if controller == 'cpu':
                    limit = positive_integer(read(scope / 'cpu.cfs_quota_us') or read(mount / 'cpu.cfs_quota_us'))
                    period = positive_integer(read(scope / 'cpu.cfs_period_us') or read(mount / 'cpu.cfs_period_us'))
                    if limit and period:
                        quota.append(limit / period)
                if controller == 'memory':
                    limit = positive_integer(read(scope / 'memory.limit_in_bytes') or read(mount / 'memory.limit_in_bytes'))
                    if limit and limit < 2**60:
                        memory.append(limit)
    return min(quota, default=None), min(memory, default=None)


def collect():
    system = platform.system()
    logical = os.cpu_count()
    visible = len(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else logical
    cpu = platform.processor() or platform.machine()
    memory = None
    quota = memory_limit = None
    gpu = []
    if system == 'Linux':
        info = read(Path('/proc/cpuinfo')).splitlines()
        cpu = next((line.partition(':')[2].strip() for line in info if line.startswith('model name')), cpu)
        for line in read(Path('/proc/meminfo')).splitlines():
            if line.startswith('MemTotal:'):
                memory = int(line.split()[1]) * 1024
                break
        quota, memory_limit = linux_limits()
    if system == 'Darwin':
        cpu = command('sysctl', '-n', 'machdep.cpu.brand_string') or cpu
        memory = positive_integer(command('sysctl', '-n', 'hw.memsize'))
        displays = command('system_profiler', 'SPDisplaysDataType', '-json')
        try:
            for item in json.loads(displays).get('SPDisplaysDataType', []):
                gpu.append({'name': item.get('sppci_model') or item.get('_name'),
                            'cores': item.get('sppci_cores')})
        except ValueError:
            pass
    output = command('nvidia-smi', '--query-gpu=name,memory.total,utilization.gpu', '--format=csv,noheader,nounits')
    for line in output.splitlines():
        items = [part.strip() for part in line.split(',')]
        if len(items) == 3:
            name, vram, load = items
            gpu.append({'name': name, 'vram_mib': positive_integer(vram),
                        'utilization_percent': int(load) if load.isdigit() else None})
    return {'os': system, 'arch': platform.machine(), 'cpu': cpu, 'logical_cpus': logical,
            'visible_cpus': visible, 'cpu_quota': quota,
            'memory_bytes': memory, 'memory_limit_bytes': memory_limit, 'gpus': gpu,
            'load_1m': os.getloadavg()[0] if hasattr(os, 'getloadavg') else None}


if __name__ == '__main__':
    print(json.dumps(collect()))
