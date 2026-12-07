#!/usr/bin/env python3
"""End-to-end example for a new sharded job.

Copy this file into your workspace under the name you want (for example
`job.py`), replace the payload in CPU_SOURCE / CUDA_SOURCE and REFERENCE, then:

    python3 job.py manifest --cpu-seconds 0.20 --cuda-seconds 0.01
    python3 cloud_compute.py run job.json --allow-cloud
    python3 job.py collect .cloud-compute-results/run-XXXX

The file is a template, not a library: it shows the contract a job has to
follow so the scheduler can dispatch it.

Contract used here
------------------
CLOUD_COMPUTE_BACKEND          implementation to use: cpu, cuda or metal
CLOUD_COMPUTE_BACKEND_REPORT   file to write the backend that actually ran
CLOUD_COMPUTE_CPU_THREADS      thread cap for the CPU implementation
CLOUD_COMPUTE_CUDA_DEVICE      visible CUDA device for the CUDA implementation

The scheduler reads the per-shard record it writes itself at
`<run>/.status/<id>.json`: id, host, exit_code, backend_requested,
command_seconds, outputs, state, backend_reported, elapsed_seconds.
It only takes declared outputs from `<run>/<id>/`.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time

WORKER = Path(__file__).name          # listed as a shared file in the manifest
SHARDS = 4
STEP = 2_000_000                      # integers per shard
MASK = (1 << 64) - 1

CPU_SOURCE = r"""
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

int main(int argc, char **argv) {
    if (argc < 3) return 2;
    const unsigned long long start = std::strtoull(argv[1], nullptr, 10);
    const unsigned long long stop = std::strtoull(argv[2], nullptr, 10);
    const int threads = argc > 3 ? std::atoi(argv[3]) : 1;
    std::vector<std::thread> pool;
    std::vector<unsigned long long> parts(threads, 0);
    for (int index = 0; index < threads; ++index) {
        pool.emplace_back([&, index] {
            const unsigned long long first = start + (stop - start) * index / threads;
            const unsigned long long last = start + (stop - start) * (index + 1) / threads;
            unsigned long long sum = 0;
            for (unsigned long long value = first; value < last; ++value) sum += value * value;
            parts[index] = sum;
        });
    }
    unsigned long long total = 0;
    for (auto &thread : pool) thread.join();
    for (auto part : parts) total += part;
    std::printf("%llu\n", total);
    return 0;
}
"""

CUDA_SOURCE = r"""
#include <cstdio>
#include <cstdlib>
#include <cuda_runtime.h>

__global__ void squares(unsigned long long start, unsigned long long stop,
                        unsigned long long *total) {
    unsigned long long sum = 0;
    for (unsigned long long value = start + blockIdx.x * blockDim.x + threadIdx.x;
         value < stop; value += (unsigned long long)blockDim.x * gridDim.x)
        sum += value * value;
    atomicAdd(total, sum);
}

int main(int argc, char **argv) {
    if (argc < 3) return 2;
    const unsigned long long start = std::strtoull(argv[1], nullptr, 10);
    const unsigned long long stop = std::strtoull(argv[2], nullptr, 10);
    const int device = argc > 3 ? std::atoi(argv[3]) : 0;
    if (cudaSetDevice(device) != cudaSuccess) return 3;
    unsigned long long *total = nullptr;
    if (cudaMalloc(&total, sizeof *total) != cudaSuccess) return 3;
    if (cudaMemset(total, 0, sizeof *total) != cudaSuccess) return 3;
    squares<<<256, 256>>>(start, stop, total);
    unsigned long long host = 0;
    if (cudaMemcpy(&host, total, sizeof host, cudaMemcpyDeviceToHost) != cudaSuccess) return 3;
    cudaFree(total);
    std::printf("%llu\n", host);
    return 0;
}
"""


def reference(start, stop):
    """Replace with the Python form of the payload; used to validate every backend."""
    return sum(value * value for value in range(start, stop)) & MASK


def cpu_threads():
    configured = os.environ.get('CLOUD_COMPUTE_CPU_THREADS')
    if configured:
        return max(1, int(configured))
    return getattr(os, 'process_cpu_count', os.cpu_count)() or 1


def build(backend, directory):
    """Compile the payload once per process. Returns (binary, extra arguments)."""
    directory = Path(directory).resolve()
    if backend == 'cpu':
        source = directory / 'worker.cpp'
        source.write_text(CPU_SOURCE)
        compiler = os.environ.get('CXX', 'c++')
        subprocess.run([compiler, '-O3', '-std=c++17', '-pthread', source, '-o', directory / 'worker'],
                       check=True)
        return directory / 'worker', [str(cpu_threads())]
    if backend == 'cuda':
        source = directory / 'worker.cu'
        source.write_text(CUDA_SOURCE)
        subprocess.run(['nvcc', '-O3', '-std=c++17', source, '-o', directory / 'worker'], check=True)
        return directory / 'worker', [os.environ.get('CLOUD_COMPUTE_CUDA_DEVICE', '0')]
    raise SystemExit(f'Unsupported backend: {backend}')


def run(worker, start, stop):
    binary, extra = worker
    return int(subprocess.check_output([binary, str(start), str(stop), *extra], text=True).strip())


def verify(worker):
    """Every backend has to agree with the Python form on the same input first."""
    for start, stop in ((0, 5000), (STEP - 7001, STEP - 2000)):
        actual, expected = run(worker, start, stop), reference(start, stop)
        if actual != expected:
            raise SystemExit(f'Payload check failed at {start}: {actual} != {expected}')


def measurement(start):
    return {'wall_seconds': round(time.monotonic() - start, 6), 'host': socket.gethostname()}


def report_backend(backend):
    path = os.environ.get('CLOUD_COMPUTE_BACKEND_REPORT')
    if path:
        Path(path).write_text(backend + '\n')


def shard(start, stop, output):
    """One manifest entry: run in a temp dir, write only the declared output."""
    backend = os.environ.get('CLOUD_COMPUTE_BACKEND', 'cpu')
    started, total = time.monotonic(), 0
    with tempfile.TemporaryDirectory(dir='.') as directory:
        worker = build(backend, directory)
        verify(worker)
        total = run(worker, start, stop)
    Path(output).write_text(json.dumps({'start': start, 'stop': stop, 'sum': total,
                                        'backend': backend, **measurement(started)}) + '\n')
    report_backend(backend)


def calibrate():
    """Timed by the scheduler; stdout is ignored. Keep it under 10 seconds."""
    backend = os.environ.get('CLOUD_COMPUTE_BACKEND', 'cpu')
    with tempfile.TemporaryDirectory(dir='.') as directory:
        worker = build(backend, directory)
        verify(worker)
        run(worker, 0, STEP)


def ranges():
    return [(index * STEP, (index + 1) * STEP) for index in range(SHARDS)]


def manifest(cpu_seconds, cuda_seconds, sample_seconds):
    jobs = [{'id': f'shard-{index}',
             'argv': ['python3', WORKER, 'shard', str(start), str(stop), 'sum.json'],
             'outputs': ['sum.json'], 'output_mb': 0.0001, 'timeout_seconds': 300,
             'local_seconds': cpu_seconds, 'cuda_local_seconds': cuda_seconds,
             'resources': {'cpu_cores': 2, 'memory_mib': 256, 'gpu_memory_mib': 256, 'gpu_percent': 100}}
            for index, (start, stop) in enumerate(ranges())]
    Path('job.json').write_text(json.dumps({
        'shared': [WORKER], 'restart_safe': True, 'backend': 'auto', 'optimize': 'fastest',
        'gpu_backends': ['cuda'], 'budget': None,
        'calibration': {'argv': ['python3', WORKER, 'calibrate'],
                        'local_seconds': sample_seconds, 'timeout_seconds': 10},
        'jobs': jobs,
    }, indent=2) + '\n')


def collect(directory, jobs=None):
    """Merge the per-shard records and the scheduler's own status files."""
    directory = Path(directory)
    parts = []
    for index in range(SHARDS):
        name = f'shard-{index}'
        status = json.loads((directory / '.status' / f'{name}.json').read_text())
        if status['state'] != 'succeeded':
            raise SystemExit(f'{name} did not succeed: {status["state"]}')
        part = json.loads((directory / name / 'sum.json').read_text())
        if status.get('backend_reported') != part['backend']:
            raise SystemExit(f'{name} reported {status.get("backend_reported")}, ran {part["backend"]}')
        if (part['start'], part['stop']) != ranges()[index]:
            raise SystemExit(f'{name} covered the wrong range')
        parts.append({**part, 'host': status['host']})
    hosts = {}
    for part in parts:
        hosts[(part['host'], part['backend'])] = hosts.get((part['host'], part['backend']), 0) + 1
    total = sum(part['sum'] for part in parts) & MASK
    Path('results.json').write_text(json.dumps({
        'total': total,
        'shards': len(parts),
        'workers': [{'host': host, 'backend': backend, 'shards': count}
                    for (host, backend), count in sorted(hosts.items())],
    }, indent=2) + '\n')
    print(json.dumps({'total': total, 'workers': len(hosts)}))


def local():
    """Run every shard in this process, without dispatch, as a first check."""
    backend = os.environ.get('CLOUD_COMPUTE_BACKEND', 'cpu')
    started = time.monotonic()
    with tempfile.TemporaryDirectory(dir='.') as directory, ThreadPoolExecutor(1) as pool:
        worker = build(backend, directory)
        verify(worker)
        chain = pool.submit(lambda: [run(worker, start, stop) for start, stop in ranges()])
        total = sum(chain.result()) & MASK
    print(json.dumps({'total': total, 'backend': backend,
                      'wall_seconds': round(time.monotonic() - started, 3)}))
    report_backend(backend)


def main():
    parser = argparse.ArgumentParser(description='Sharded sum-of-squares example')
    commands = parser.add_subparsers(dest='command', required=True)
    entry = commands.add_parser('shard')
    entry.add_argument('start', type=int)
    entry.add_argument('stop', type=int)
    entry.add_argument('output', type=Path)
    commands.add_parser('calibrate')
    commands.add_parser('local')
    build_parser = commands.add_parser('manifest')
    build_parser.add_argument('--cpu-seconds', type=float, default=0.2)
    build_parser.add_argument('--cuda-seconds', type=float, default=0.01)
    build_parser.add_argument('--sample-seconds', type=float)
    collect_parser = commands.add_parser('collect')
    collect_parser.add_argument('directory', type=Path)
    args = parser.parse_args()
    if args.command == 'shard':
        if not 0 <= args.start < args.stop:
            parser.error('Expected 0 <= start < stop')
        shard(args.start, args.stop, args.output)
    elif args.command == 'calibrate':
        calibrate()
    elif args.command == 'local':
        local()
    elif args.command == 'manifest':
        manifest(args.cpu_seconds, args.cuda_seconds,
                 args.sample_seconds if args.sample_seconds is not None else args.cpu_seconds)
    else:
        collect(args.directory)


if __name__ == '__main__':
    main()
