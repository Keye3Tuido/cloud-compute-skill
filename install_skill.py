#!/usr/bin/env python3
"""Link the shared skill into a user-selected skills directory."""

import argparse
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--skills-dir', type=Path, default=Path.home() / '.agents' / 'skills')
    args = parser.parse_args()
    name = 'cloud-compute-skill'
    source = Path(__file__).resolve().parent
    if not (source / 'SKILL.md').is_file():
        parser.error(f'Skill files not found in {source}')
    target = args.skills_dir.expanduser() / name
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        target.symlink_to(source, target_is_directory=True)
    except FileExistsError:
        if not target.is_symlink() or target.resolve() != source:
            parser.error(f'Installation path already exists: {target}')
    print(target)


if __name__ == '__main__':
    main()
