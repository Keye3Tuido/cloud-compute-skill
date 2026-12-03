import hashlib
import io
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile, ZipInfo

import update_skill as updater


class UpdateSkillTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.skills = self.root / 'skills'
        self.skills.mkdir()
        self.link = self.skills / updater.NAME
        self.old = self.root / 'old-install'
        self.old.mkdir()
        (self.old / 'SKILL.md').write_text('---\nname: cloud-compute-skill\n---\n')
        for name in set(updater.REQUIRED) - {'SKILL.md', 'VERSION', 'update_skill.py'}:
            (self.old / name).write_text('old')
        (self.old / 'custom.json').write_text('keep')
        self.link.symlink_to(self.old)
        (self.old / '.venv').mkdir()

    def package(self, version='0.2.0', extra=None):
        data = io.BytesIO()
        with ZipFile(data, 'w') as archive:
            for name in updater.REQUIRED:
                text = {'VERSION': version, 'SKILL.md': '---\nname: cloud-compute-skill\n---\n'}.get(name, 'file')
                archive.writestr(f'{updater.NAME}/{name}', text)
            if extra:
                archive.writestr(extra, 'invalid')
        return data.getvalue()

    def release(self, data, version='0.2.0'):
        return {'tag_name': 'v' + version, 'draft': False, 'prerelease': False, 'assets': [{
            'name': f'{updater.NAME}.skill', 'state': 'uploaded', 'size': len(data),
            'digest': 'sha256:' + hashlib.sha256(data).hexdigest(),
            'browser_download_url': f'{updater.DOWNLOAD_BASE}/v{version}/{updater.NAME}.skill',
        }]}

    def test_check_apply_and_repeat_from_legacy_link(self):
        data = self.package()
        with (patch('update_skill.fetch_release', return_value=self.release(data)),
              patch('update_skill.download', return_value=data) as download):
            checked = updater.update(self.skills, apply=False)
            self.assertEqual(checked['installed_version'], '0.1.0')
            self.assertTrue(checked['update_available'])
            download.assert_not_called()
            self.assertEqual(self.link.resolve(), self.old)
            updated = updater.update(self.skills, apply=True)
            self.assertTrue(updated['updated'])
            self.assertEqual(Path(updated['previous_path']), self.old)
            self.assertEqual((self.link / 'VERSION').read_text(), '0.2.0')
            self.assertEqual((self.old / 'custom.json').read_text(), 'keep')
            self.assertEqual((self.link / '.venv').resolve(), self.old / '.venv')
            self.assertFalse(updater.update(self.skills, apply=True)['updated'])
            download.assert_called_once()

    def test_reject_bad_digest_download_and_archive(self):
        good = self.package()
        symlink = ZipInfo(f'{updater.NAME}/linked')
        symlink.create_system = 3
        symlink.external_attr = (stat.S_IFLNK | 0o777) << 16
        traversal = self.package(extra=f'{updater.NAME}/../other.py')
        linked = self.package(extra=symlink)
        mismatched_version = self.package(version='0.3.0')
        for info, data in [(self.release(good), good + b'altered'), (self.release(traversal), traversal),
                           (self.release(linked), linked), (self.release(mismatched_version), mismatched_version)]:
            with (self.subTest(), patch('update_skill.fetch_release', return_value=info),
                  patch('update_skill.download', return_value=data)):
                with self.assertRaises(ValueError):
                    updater.update(self.skills, apply=True)
                self.assertEqual(self.link.resolve(), self.old)

    def test_reject_wrong_asset_origin(self):
        release = self.release(self.package())
        release['assets'][0]['browser_download_url'] = 'https://example.org/download'
        with (patch('update_skill.fetch_release', return_value=release),
              patch('update_skill.download') as download):
            with self.assertRaises(ValueError):
                updater.update(self.skills, apply=True)
            download.assert_not_called()

    def test_never_repoints_a_regular_directory_or_downgrades(self):
        (self.old / 'VERSION').write_text('1.0.0')
        with (patch('update_skill.fetch_release', return_value=self.release(self.package())),
              patch('update_skill.download') as download):
            self.assertFalse(updater.update(self.skills, apply=True)['updated'])
            self.link.unlink()
            self.link.mkdir()
            with self.assertRaises(ValueError):
                updater.update(self.skills, apply=True)
            download.assert_not_called()
