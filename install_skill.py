#!/usr/bin/env python3
"""Link the shared skill into a user-selected skills directory."""

import argparse
import fcntl
import os
import re
import stat
import tempfile
from pathlib import Path



START = '<!-- cloud-compute-skill:start -->'
END = '<!-- cloud-compute-skill:end -->'
SHARED = Path.home() / '.agents'


def install_rules(source, target):
    target = target.expanduser().resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    block = (source / 'AGENTS.global.md').read_text(encoding='utf-8').strip()
    with target.with_suffix('.cloud-compute.lock').open('ab') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        current = target.read_text(encoding='utf-8') if target.exists() else ''
        starts, ends = current.count(START), current.count(END)
        if starts != ends or starts > 1 or starts and current.index(START) > current.index(END):
            raise ValueError(f'Invalid Cloud Compute markers in {target}')
        if starts:
            updated = re.sub(re.escape(START) + r'.*?' + re.escape(END), lambda _: block, current,
                             count=1, flags=re.S)
        else:
            separator = '' if not current or current.endswith('\n\n') else ('\n' if current.endswith('\n') else '\n\n')
            updated = current + separator + block + '\n'
        if updated == current:
            return
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=target.parent, delete=False) as file:
            pending = Path(file.name)
            file.write(updated)
        try:
            if target.exists():
                os.chmod(pending, stat.S_IMODE(target.stat().st_mode))
            pending.replace(target)
        finally:
            pending.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--skills-dir', type=Path, default=SHARED / 'skills')
    parser.add_argument('--agents-file', type=Path, help='Host global instruction file to integrate')
    parser.add_argument('--rules-only', action='store_true', help='Integrate rules without changing the installed skill')
    args = parser.parse_args()
    name = 'cloud-compute-skill'
    source = Path(__file__).resolve().parent
    if not (source / 'SKILL.md').is_file():
        parser.error(f'Skill files not found in {source}')
    if args.rules_only:
        install_rules(source, args.agents_file or SHARED / 'AGENTS.md')
        return
    target = args.skills_dir.expanduser() / name
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        target.symlink_to(source, target_is_directory=True)
    except FileExistsError:
        if not target.is_symlink() or target.resolve() != source:
            parser.error(f'Installation path already exists: {target}')
    if args.agents_file or target.parent.resolve() == (SHARED / 'skills').resolve():
        install_rules(source, args.agents_file or SHARED / 'AGENTS.md')
    print(target)


if __name__ == '__main__':
    main()
