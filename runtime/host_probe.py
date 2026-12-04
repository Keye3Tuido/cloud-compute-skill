"""Collect current host capacity without starting workloads."""

import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time


WORKER_MARKER = "cloud-compute-skill-worker"
# Non-interactive SSH shells often omit the CUDA toolkit; add the first installed one so nvcc resolves.
CUDA_PATH = ('command -v nvcc >/dev/null 2>&1 || for cuda_bin in /usr/local/cuda/bin /usr/local/cuda-*/bin '
             '/opt/cuda/bin; do if [ -x "$cuda_bin/nvcc" ]; then PATH="$PATH:$cuda_bin"; '
             'CUDA_HOME="${cuda_bin%/bin}"; export PATH CUDA_HOME; break; fi; done; ')
CUDA_PROBE = '''
import ctypes

try:
    driver = ctypes.CDLL('libcuda.so.1')
except OSError:
    print(0)
else:
    count = ctypes.c_int()
    if driver.cuInit(0) != 0 or driver.cuDeviceGetCount(ctypes.byref(count)) != 0:
        print(0)
    else:
        device = ctypes.c_int()
        bus = ctypes.create_string_buffer(32)
        if count.value > 0 and driver.cuDeviceGet(ctypes.byref(device), 0) == 0:
            driver.cuDeviceGetPCIBusId(bus, len(bus), device)
        print(count.value, bus.value.decode('ascii'))
'''


def command(*argv, fallback="", timeout=5):
    try:
        return subprocess.run(argv, capture_output=True, text=True, check=True, timeout=timeout).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return fallback


def cuda_probe(system):
    if system != 'Linux':
        return 0, None
    result = command(sys.executable, '-c', CUDA_PROBE, fallback=None, timeout=2)
    if result is None:
        return None, None
    count, _, bus = result.partition(' ')
    return (int(count) if count.isdigit() else None), bus or None


def pci_address(value):
    domain, _, address = value.lower().partition(':')
    return domain.lstrip('0'), address


def read(path):
    try:
        return path.read_text().strip()
    except OSError:
        return ''


def positive_integer(value):
    return int(value) if value.isdigit() and int(value) > 0 else None


def linux_limits():
    """Find the effective limits and the CPU quota's accounting scope."""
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
            quota.append((int(limit[0]) / int(limit[1]), scope / 'cpu.stat'))
        limit = positive_integer(read(scope / 'memory.max'))
        if limit and limit < 2**60:
            memory.append((limit, scope / 'memory.current'))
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
                        for accounting in (scope, mount, cgroups / 'cpuacct' / relative.lstrip('/'),
                                           cgroups / 'cpuacct'):
                            usage = accounting / 'cpuacct.usage'
                            if usage.is_file():
                                quota.append((limit / period, usage))
                                break
                        else:
                            quota.append((limit / period, None))
                if controller == 'memory':
                    limit = positive_integer(read(scope / 'memory.limit_in_bytes') or read(mount / 'memory.limit_in_bytes'))
                    if limit and limit < 2**60:
                        parent = scope if (scope / 'memory.limit_in_bytes').is_file() else mount
                        memory.append((limit, parent / 'memory.usage_in_bytes'))
    cpu = min(quota, default=(None, None), key=lambda item: item[0])
    return cpu, memory


def linux_cpu_sample(usage_file, affinity):
    if usage_file:
        usage = read(usage_file)
        if usage_file.name == 'cpuacct.usage' and usage.isdigit():
            return time.monotonic(), int(usage) / 1e9
        for row in usage.splitlines():
            key, _, value = row.partition(' ')
            if key == 'usage_usec' and value.isdigit():
                return time.monotonic(), int(value) / 1e6
    elif affinity:
        total = busy = 0
        for row in read(Path('/proc/stat')).splitlines():
            fields = row.split()
            if not fields or fields[0] not in affinity or len(fields) < 9:
                continue
            ticks = [int(value) for value in fields[1:9]]
            total += sum(ticks)
            busy += sum(ticks) - ticks[3] - ticks[4]  # idle and I/O wait
        return total, busy
    return None


def running_workers():
    marker = WORKER_MARKER.encode()
    jobs = 0
    reservations = []
    for path in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            argv = path.read_bytes().rstrip(b'\0').split(b'\0')
        except OSError:
            continue
        if len(argv) in (8, 9) and argv[1:3] == [b'-u', b'-c'] and argv[-1] == marker:
            jobs += 1
            if len(argv) == 9:
                reservations.append(argv[-2].decode('ascii', errors='replace'))
    return jobs, reservations


def linux_memory(memory_limits):
    values = dict(line.split(':', 1) for line in read(Path('/proc/meminfo')).splitlines() if ':' in line)
    total = positive_integer(values.get('MemTotal', '').strip().partition(' ')[0])
    available = positive_integer(values.get('MemAvailable', '').strip().partition(' ')[0])
    total = total * 1024 if total is not None else None
    available = available * 1024 if available is not None else None
    for limit, usage_path in memory_limits:
        used = read(usage_path)
        if used.isdigit():
            free = max(0, limit - int(used))
            available = free if available is None else min(available, free)
    return total, available


def metal_available():
    """Apple silicon Macs always have a Metal GPU; scripts select it with CLOUD_COMPUTE_BACKEND=metal."""
    return platform.system() == 'Darwin' and platform.machine() == 'arm64'


def local_capacity():
    """Estimate local CPU and memory capacity without the full device inspection."""
    cores = getattr(os, 'process_cpu_count', os.cpu_count)()
    quota = memory = None
    system = platform.system()
    if system == 'Linux':
        if hasattr(os, 'sched_getaffinity'):
            cores = len(os.sched_getaffinity(0))
        (quota, _), limits = linux_limits()
        _, memory = linux_memory(limits)
    elif system == 'Darwin':
        cores = positive_integer(command('sysctl', '-n', 'hw.physicalcpu')) or cores
        header, _, stats = command('vm_stat').partition('\n')
        page_size = positive_integer(header.partition('page size of ')[2].split(' ', 1)[0])
        if page_size is not None:
            pages = dict(line.split(':', 1) for line in stats.splitlines() if ':' in line)
            if 'Pages free' in pages:
                memory = page_size * sum(positive_integer(pages.get(label, '').strip().rstrip('.')) or 0
                                         for label in ('Pages free', 'Pages inactive', 'Pages speculative'))
    return {'os': system, 'arch': platform.machine(), 'visible_cpus': cores, 'cpu_quota': quota,
            'memory_available_bytes': memory,
            'load_1m': os.getloadavg()[0] if hasattr(os, 'getloadavg') else None}


def collect(*, capacity_only=False, check_gpu=True):
    system = platform.system()
    logical = os.cpu_count()
    affinity = os.sched_getaffinity(0) if hasattr(os, 'sched_getaffinity') else None
    visible = len(affinity) if affinity is not None else logical
    cpu = platform.processor() or platform.machine()
    memory = memory_available = memory_limit = cpu_usage = quota = running_jobs = None
    gpu_processes = None
    reservations = []
    gpu = []
    if system == 'Linux':
        (quota, usage_file), memory_limits = linux_limits()
        if quota is not None and visible is not None and quota >= visible:
            usage_file = None
        cpu_labels = {f'cpu{index}' for index in affinity} if affinity else {'cpu'}
        first = linux_cpu_sample(usage_file, cpu_labels)
        started = time.monotonic()
        if not capacity_only:
            info = read(Path('/proc/cpuinfo')).splitlines()
            cpu = next((line.partition(':')[2].strip() for line in info if line.startswith('model name')), cpu)
        memory, memory_available = linux_memory(memory_limits)
        memory_limit = min((limit for limit, _ in memory_limits), default=None)
        running_jobs, reservations = running_workers()
        time.sleep(max(0, 0.10 - (time.monotonic() - started)))
        last = linux_cpu_sample(usage_file, cpu_labels)
        if first and last and last[0] > first[0]:
            capacity = (last[0] - first[0]) * (quota if usage_file else 1)
            cpu_usage = round(max(0, min(100, 100 * (last[1] - first[1]) / capacity)), 1)
    if system == 'Darwin' and capacity_only:
        snapshot = local_capacity()
        visible = snapshot['visible_cpus']
        memory_available = snapshot['memory_available_bytes']
    if system == 'Darwin' and not capacity_only:
        cpu = command('sysctl', '-n', 'machdep.cpu.brand_string') or cpu
        memory = positive_integer(command('sysctl', '-n', 'hw.memsize'))
        displays = command('system_profiler', 'SPDisplaysDataType', '-json')
        try:
            for item in json.loads(displays).get('SPDisplaysDataType', []):
                gpu.append({'name': item.get('sppci_model') or item.get('_name'),
                            'cores': item.get('sppci_cores')})
        except ValueError:
            pass
    cuda_devices, cuda_bus = cuda_probe(system) if check_gpu else (0, None)
    output = (command('nvidia-smi', '--query-gpu=name,memory.total,memory.used,utilization.gpu,pci.bus_id',
                      '--format=csv,noheader,nounits') if check_gpu else '')
    for line in output.splitlines():
        items = [part.strip() for part in line.split(',')]
        if len(items) == 5:
            name, vram, used, load, bus = items
            gpu.append({'name': name, 'vram_mib': positive_integer(vram),
                        'vram_used_mib': int(used) if used.isdigit() else None,
                        'utilization_percent': int(load) if load.isdigit() else None,
                        'cuda_device_0': bool(cuda_bus and pci_address(cuda_bus) == pci_address(bus))})
    if output and not capacity_only:
        pids = command('nvidia-smi', '--query-compute-apps=pid', '--format=csv,noheader,nounits',
                       fallback=None)
        if pids is not None:
            gpu_processes = len({row.strip() for row in pids.splitlines() if row.strip().isdigit()})
    if system == 'Linux' and check_gpu:
        for device in Path('/sys/class/drm').glob('card[0-9]*/device'):
            busy = read(device / 'gpu_busy_percent')
            total = positive_integer(read(device / 'mem_info_vram_total'))
            used = read(device / 'mem_info_vram_used')
            if total:
                gpu.append({'name': read(device / 'product_name') or device.parent.name,
                            'vram_mib': total >> 20,
                            'vram_used_mib': int(used) >> 20 if used.isdigit() else None,
                            'utilization_percent': int(busy) if busy.isdigit() else None})
    return {**({'cuda_devices': cuda_devices} if check_gpu and cuda_devices is not None else {}),
            'metal_devices': 1 if metal_available() else 0,
            'os': system, 'arch': platform.machine(), 'cpu': cpu, 'logical_cpus': logical,
            'visible_cpus': visible, 'cpu_quota': quota, 'cpu_utilization_percent': cpu_usage,
            'memory_bytes': memory, 'memory_limit_bytes': memory_limit,
            'memory_available_bytes': memory_available, 'gpus': gpu,
            'running_jobs': running_jobs, 'active_reservations': reservations,
            'gpu_compute_processes': gpu_processes,
            'load_1m': os.getloadavg()[0] if hasattr(os, 'getloadavg') else None}


if __name__ == '__main__':
    started = time.monotonic()
    capacity_only = len(sys.argv) > 1 and sys.argv[1] == 'capacity-only'
    hardware = collect(capacity_only=capacity_only, check_gpu=not capacity_only or sys.argv[2:] == ['gpu'])
    hardware['collection_seconds'] = time.monotonic() - started
    print(json.dumps(hardware))
