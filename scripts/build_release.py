#!/usr/bin/env python3
"""Build a reproducible .skill archive with the flat layout used by installed updaters."""

import argparse
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


ROOT = Path(__file__).resolve().parents[1]
NAME = 'cloud-compute-skill'
FILES = (
    'AGENTS.global.md', 'AGENTS.md', 'LICENSE', 'README.md', 'SKILL.md', 'VERSION',
    'install_skill.py', 'update_skill.py', 'requirements-mcp.txt', 'mcp_relay.py', 'service_control.py',
    'runtime/cloud_compute.py', 'runtime/host_admin.py', 'runtime/host_probe.py', 'runtime/mcp_server.py',
    'runtime/host_dashboard.py', 'runtime/host_dashboard.html', 'runtime/host_dashboard.css', 'runtime/host_dashboard.js',
    'examples/mcp.example.json', 'examples/profile.example.json', 'examples/setup.example.json',
    'examples/job.example.py',
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path, help='Path to the .skill archive to create')
    args = parser.parse_args()
    entries = [(Path(name).name, (ROOT / name).read_bytes()) for name in FILES]
    with ZipFile(args.output, 'w') as archive:
        for name, data in sorted(entries):
            entry = ZipInfo(f'{NAME}/{name}')
            entry.create_system = 3
            entry.external_attr = 0o100644 << 16
            archive.writestr(entry, data, compress_type=ZIP_DEFLATED)
    print(args.output)


if __name__ == '__main__':
    main()
