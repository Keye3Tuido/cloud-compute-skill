#!/usr/bin/env python3
"""Check for and install a verified GitHub release of the shared skill."""

import argparse
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zipfile import BadZipFile, ZipFile


NAME = 'cloud-compute-skill'
REPOSITORY = f'Keye3Tuido/{NAME}'
API_URL = f'https://api.github.com/repos/{REPOSITORY}/releases/latest'
DOWNLOAD_BASE = f'https://github.com/{REPOSITORY}/releases/download'
ASSET = f'{NAME}.skill'
VERSION = re.compile(r'(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\Z')
REQUIRED = {'VERSION', 'SKILL.md', 'update_skill.py', 'install_skill.py', 'cloud_compute.py',
            'host_admin.py', 'host_probe.py', 'mcp_server.py', 'requirements-mcp.txt'}
MAX_DOWNLOAD = 20 * 1024 * 1024
MAX_EXPANDED = 32 * 1024 * 1024


class ReleaseRedirects(HTTPRedirectHandler):
    def __init__(self, allowed_hosts):
        self.allowed_hosts = allowed_hosts

    def redirect_request(self, request, fp, code, msg, headers, newurl):
        target = urlsplit(newurl)
        if target.scheme != 'https' or target.netloc not in self.allowed_hosts:
            raise ValueError('Unexpected GitHub redirect')
        return super().redirect_request(request, fp, code, msg, headers, newurl)


def read_url(url, limit, allowed_hosts, accept):
    opener = build_opener(ReleaseRedirects(allowed_hosts))
    request = Request(url, headers={'Accept': accept, 'User-Agent': NAME})
    with opener.open(request, timeout=12) as response:
        data = response.read(limit + 1)
    if len(data) > limit:
        raise ValueError('GitHub response exceeds the size limit')
    return data


def fetch_release():
    return json.loads(read_url(API_URL, 1024 * 1024, {'api.github.com'}, 'application/vnd.github+json'))


def download(url, expected_size):
    return read_url(url, expected_size, {'github.com', 'release-assets.githubusercontent.com',
                                         'objects.githubusercontent.com'}, 'application/octet-stream')


def numeric_version(value):
    if not isinstance(value, str) or not VERSION.fullmatch(value):
        raise ValueError('Invalid stable version')
    return tuple(int(part) for part in value.split('.'))


def current_install(link):
    if not link.is_symlink():
        raise ValueError(f'Expected a shared skill link at {link}. Run install_skill.py first.')
    source = link.resolve(strict=True)
    if not (source / 'SKILL.md').is_file():
        raise ValueError(f'Missing SKILL.md at {source}')
    version_path = source / 'VERSION'
    if version_path.is_file():
        return source, version_path.read_text().strip()
    if all((source / name).is_file() for name in REQUIRED - {'VERSION', 'update_skill.py'}):
        return source, '0.1.0'
    raise ValueError(f'Cannot identify the installed version at {source}')


def release_version(release):
    if not isinstance(release, dict) or release.get('draft') is not False or release.get('prerelease') is not False:
        raise ValueError('Expected a stable GitHub release')
    tag = release.get('tag_name')
    if not isinstance(tag, str) or not tag.startswith('v'):
        raise ValueError('Unexpected release tag')
    return tag[1:]


def release_asset(release, version):
    matches = [asset for asset in release.get('assets', []) if asset.get('name') == ASSET]
    if len(matches) != 1:
        raise ValueError('Expected exactly one skill release asset')
    asset = matches[0]
    url = asset.get('browser_download_url')
    size = asset.get('size')
    digest = asset.get('digest')
    if (url != f'{DOWNLOAD_BASE}/v{version}/{ASSET}' or asset.get('state') != 'uploaded'
            or type(size) is not int or not 0 < size <= MAX_DOWNLOAD
            or not isinstance(digest, str) or not re.fullmatch('sha256:[0-9a-f]{64}', digest)):
        raise ValueError('Invalid download URL, size or SHA-256 in release metadata')
    return url, size, digest


def unpack(data, path, version):
    with ZipFile(io.BytesIO(data)) as archive:
        members = archive.infolist()
        if len(members) > 128 or sum(member.file_size for member in members) > MAX_EXPANDED:
            raise ValueError('Release archive exceeds the extraction limits')
        seen = set()
        for member in members:
            mode = stat.S_IFMT(member.external_attr >> 16)
            if member.filename == f'{NAME}/' and member.is_dir() and mode in (0, stat.S_IFDIR):
                continue
            prefix, _, name = member.filename.partition('/')
            if (prefix != NAME or not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]*', name)
                    or name.casefold() in seen or mode not in (0, stat.S_IFREG)):
                raise ValueError(f'Unexpected release archive entry: {member.filename}')
            seen.add(name.casefold())
            (path / name).write_bytes(archive.read(member))
    if not all((path / name).is_file() for name in REQUIRED):
        raise ValueError('Release archive is missing required files')
    if (path / 'VERSION').read_text().strip() != version:
        raise ValueError('Packaged version does not match the release tag')


def check(link):
    source, installed = current_install(link)
    release = fetch_release()
    latest = release_version(release)
    available = numeric_version(latest) > numeric_version(installed)
    asset = release_asset(release, latest) if available else None
    return source, asset, {'installed_version': installed, 'latest_version': latest,
                           'update_available': available, 'updated': False}


def update(skills_dir, apply):
    link = Path(skills_dir).expanduser() / NAME
    if not apply:
        return check(link)[2]
    with link.with_name(f'.{NAME}.update.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        source, asset, result = check(link)
        if not result['update_available']:
            return result
        url, expected_size, digest = asset
        data = download(url, expected_size)
        if len(data) != expected_size or 'sha256:' + hashlib.sha256(data).hexdigest() != digest:
            raise ValueError('Downloaded package does not match the declared size and SHA-256')
        store = link.parent.parent / f'.{NAME}-releases'
        store.mkdir(mode=0o700, exist_ok=True)
        version = result['latest_version']
        with tempfile.TemporaryDirectory(dir=store) as temporary:
            staging = Path(temporary) / NAME
            staging.mkdir()
            unpack(data, staging, version)
            if (source / '.venv').is_dir():
                (staging / '.venv').symlink_to((source / '.venv').resolve(), target_is_directory=True)
            with tempfile.TemporaryDirectory(dir=link.parent) as link_stage:
                destination = store / f'v{version}-{Path(temporary).name}'
                staging.rename(destination)
                replacement = Path(link_stage) / NAME
                replacement.symlink_to(destination.resolve(), target_is_directory=True)
                if link.resolve(strict=True) != source:
                    raise ValueError('Shared skill link changed during the update')
                os.replace(replacement, link)
        return {**result, 'installed_version': version, 'update_available': False, 'updated': True,
                'previous_path': str(source), 'installed_path': str(destination.resolve())}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('check', 'apply'))
    parser.add_argument('--skills-dir', type=Path, default=Path.home() / '.agents' / 'skills')
    args = parser.parse_args()
    try:
        print(json.dumps(update(args.skills_dir, apply=args.action == 'apply'), ensure_ascii=False))
    except (OSError, ValueError, BadZipFile, URLError, RuntimeError, TypeError, AttributeError) as error:
        print(f'{NAME}: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
