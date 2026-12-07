import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from agent_task_platform.isolation.layout import metadata
from agent_task_platform.isolation.protocol import IsolationError


class DeploymentMetadataTests(unittest.TestCase):
    def test_symlink_rejected(self):
        with TemporaryDirectory() as root:
            p = Path(root) / 'link'
            p.symlink_to('/dev/null')
            with self.assertRaises(IsolationError):
                metadata(p)

    def test_hardlink_rejected(self):
        with TemporaryDirectory() as root:
            p = Path(root) / 'file'
            p.write_text('public synthetic data')
            os.link(p, Path(root) / 'alias')
            with self.assertRaises(IsolationError):
                metadata(p)

    def test_content_and_mode_changes_are_detectable(self):
        with TemporaryDirectory() as root:
            p = Path(root) / 'file'
            p.write_text('public data')
            before = metadata(p, digest=True)
            p.write_text('changed public data')
            self.assertNotEqual(before, metadata(p, digest=True))
            p.chmod(0o600)
            self.assertEqual(metadata(p)['mode'], 0o600)
