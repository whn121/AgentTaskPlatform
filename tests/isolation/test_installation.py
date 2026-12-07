"""Synthetic, nonprivileged deployment tests. Never writes fixed OS roots."""
import ast
from contextlib import ExitStack
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from agent_task_platform.isolation import layout
from agent_task_platform.isolation.protocol import IsolationError

SCRIPT = Path(__file__).resolve().parents[2] / 'scripts/install_isolation.py'
spec = importlib.util.spec_from_file_location('install_isolation', SCRIPT)
installer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(installer)


class InstallationTests(unittest.TestCase):
    def sandbox(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        stack = ExitStack()
        self.addCleanup(stack.close)
        for name, value in dict(SOURCE=root / 'source', BASE=root / 'opt',
                                STATE_ROOT=root / 'var', RUN_ROOT=root / 'run',
                                CODE=root / 'opt/code', PUBLIC=root / 'opt/public',
                                PRIVATE=root / 'opt/private', STATE=root / 'opt/install-state.json').items():
            stack.enter_context(patch.object(installer, name, value))
        # Only ownership syscalls are simulated. Creation, permissions, exclusive
        # file writes, no-follow reads and atomic state publication are real.
        stack.enter_context(patch.object(installer.os, 'chown'))
        stack.enter_context(patch.object(installer.os, 'fchown'))
        # Simulate root's ability to populate 0555 directories, while retaining
        # real file modes and all no-follow/exclusive filesystem operations.
        chmod = os.chmod
        stack.enter_context(patch.object(installer.os, 'chmod', side_effect=lambda p, mode:
                                        chmod(p, mode | 0o200 if Path(p).is_dir() else mode)))
        return root, stack

    def source(self):
        files = [*installer.CODE_FILES,
                 *('tests/fixtures/investigation/case_001/public/' + p for p in installer.PUBLIC_FILES),
                 'tests/fixtures/investigation/case_001/private/answer.json',
                 'agent_task_platform/isolation/scorer.py', 'agent_task_platform/isolation/gate.py',
                 *('scripts/' + name for name in installer.ADMIN_FILES)]
        for name in files:
            path = installer.SOURCE / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b'# synthetic deployment data\n')
        self.enterContext(patch.object(installer, 'PINNED_SHA256', {
            name: hashlib.sha256(b'# synthetic deployment data\n').hexdigest()
            for name in files if Path(name).suffix in ('.py', '.sql')}))
        (installer.SOURCE / 'agent_task_platform/rogue.py').write_text('raise RuntimeError("never copied")')
        return files

    def test_workspace_is_never_imported_by_bootstrap(self):
        with TemporaryDirectory() as root:
            package = Path(root) / 'agent_task_platform'
            package.mkdir()
            (package / '__init__.py').write_text('raise RuntimeError("workspace executed")')
            program = ('import runpy,sys; sys.path.insert(0,sys.argv[1]); '
                       'runpy.run_path(sys.argv[2],run_name="bootstrap_import_test")')
            result = subprocess.run([sys.executable, '-I', '-B', '-c', program, root, str(SCRIPT)],
                                    capture_output=True, text=True, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_verifier_imports_deployment_copy_in_fresh_isolated_process(self):
        with TemporaryDirectory() as root:
            base = Path(root) / 'deployment'
            package = base / 'code/agent_task_platform'
            for name in ('', 'isolation', 'investigation'):
                path = package / name
                path.mkdir(parents=True, exist_ok=True)
                (path / '__init__.py').write_text('')
            (package / 'isolation/layout.py').write_text(
                'from pathlib import Path\n'
                f'PUBLIC = Path({str(base / "public")!r})\n'
                f'MANIFEST = Path({str(base / "manifest.json")!r})\n'
                'def immutable_paths(): return []\n'
                'def metadata(p, digest=False): return {}\n'
                'def validate(_installation=False):\n'
                '    assert _installation is True\n'
                '    return "synthetic-digest"\n'
                'def probes(): return {"module_file": __file__}\n')
            (package / 'investigation/case_bundle.py').write_text(
                'class CaseBundle:\n'
                '    snapshot_files = ["release/case.json"]\n'
                '    @classmethod\n'
                '    def load(cls, root): return cls()\n')
            workspace = Path(root) / 'workspace'
            (workspace / 'agent_task_platform').mkdir(parents=True)
            (workspace / 'agent_task_platform/__init__.py').write_text('raise RuntimeError("workspace executed")')
            program = installer.VERIFY.replace("'/opt/atp/code'", repr(str(base / 'code')))
            result = subprocess.run([sys.executable, '-I', '-B', '-c', program, '["release/case.json"]'],
                                    cwd=workspace, env=dict(os.environ, PYTHONPATH=str(workspace)),
                                    capture_output=True, timeout=5, text=True, check=True)
            receipt = json.loads(result.stdout)
            self.assertEqual(receipt['probes']['module_file'], str(package / 'isolation/layout.py'))
            self.assertEqual(receipt['deployment_digest'], 'synthetic-digest')
            self.assertEqual(json.loads((base / 'manifest.json').read_text()), {})

    def test_allowlist_is_static_exact_unique_and_excludes_private_executables(self):
        tree = ast.parse(SCRIPT.read_text())
        assigned = next(n.value for n in tree.body if isinstance(n, ast.Assign) and
                        any(isinstance(t, ast.Name) and t.id == 'CODE_FILES' for t in n.targets))
        self.assertEqual(ast.literal_eval(assigned), installer.CODE_FILES)
        self.assertEqual(len(set(installer.CODE_FILES)), len(installer.CODE_FILES))
        for name in installer.CODE_FILES:
            self.assertTrue(name.startswith('agent_task_platform/'))
            self.assertTrue((SCRIPT.parent.parent / name).is_file())
            self.assertNotIn(Path(name).name, ('gate.py', 'scorer.py', 'answer.json'))
        self.assertEqual(set(installer.CODE_FILES),
                         {str(p.relative_to(SCRIPT.parent.parent)) for p in
                          (SCRIPT.parent.parent / 'agent_task_platform').rglob('*')
                          if p.suffix in ('.py', '.sql') and '__pycache__' not in p.parts and
                          p.name not in ('gate.py', 'scorer.py')})

    def test_copy_only_allowlisted_data_to_separate_destinations(self):
        self.sandbox()
        files = self.source()
        installer.directory(installer.BASE, mode=0o700)
        installer.populate()
        deployed = {str(p.relative_to(installer.CODE)) for p in installer.CODE.rglob('*') if p.is_file()}
        self.assertEqual(deployed, set(installer.CODE_FILES))
        self.assertFalse((installer.CODE / 'agent_task_platform/rogue.py').exists())
        self.assertEqual((installer.PRIVATE / 'answer.json').read_bytes(), b'# synthetic deployment data\n')
        self.assertEqual((installer.PRIVATE / 'answer.json').stat().st_mode & 0o777, 0o440)
        self.assertEqual((installer.BASE / 'broker/gate.py').stat().st_mode & 0o777, 0o400)
        self.assertEqual((installer.BASE / 'admin/verify_isolation_host.py').stat().st_mode & 0o777, 0o400)
        self.assertEqual(len(files), len(set(files)))

    def test_no_follow_on_source_file_and_parent_and_no_hardlinks(self):
        root, _ = self.sandbox()
        installer.SOURCE.mkdir()
        outside = root / 'outside'
        outside.mkdir()
        (outside / 'file').write_text('synthetic')
        (installer.SOURCE / 'link').symlink_to(outside / 'file')
        (installer.SOURCE / 'parent').symlink_to(outside, target_is_directory=True)
        os.link(outside / 'file', installer.SOURCE / 'hardlink')
        for name in ('link', 'parent/file', 'hardlink'):
            with self.subTest(name=name), self.assertRaises((OSError, RuntimeError)):
                installer.source_bytes(Path(name))

    def test_fifo_and_traversal_sources_rejected_without_blocking(self):
        self.sandbox()
        installer.SOURCE.mkdir()
        os.mkfifo(installer.SOURCE / 'fifo')
        for name in ('fifo', '../outside', '/absolute'):
            with self.subTest(name=name), self.assertRaises(RuntimeError):
                installer.source_bytes(Path(name))

    def test_destination_is_exclusive_never_overwrites(self):
        root, _ = self.sandbox()
        target = root / 'existing'
        target.write_bytes(b'preserve')
        with self.assertRaises(FileExistsError):
            installer.write_file(target, b'replacement')
        self.assertEqual(target.read_bytes(), b'preserve')

    def test_code_pins_cover_all_executables_and_match_this_release(self):
        expected = {*installer.CODE_FILES, 'agent_task_platform/isolation/gate.py',
                    'agent_task_platform/isolation/scorer.py',
                    *('scripts/' + name for name in installer.ADMIN_FILES)}
        self.assertEqual(set(installer.PINNED_SHA256), expected)
        for name, digest in installer.PINNED_SHA256.items():
            with self.subTest(name=name):
                self.assertEqual(hashlib.sha256((SCRIPT.parent.parent / name).read_bytes()).hexdigest(), digest)

    def test_modified_allowlisted_code_is_rejected_before_destination_write(self):
        root, _ = self.sandbox()
        self.source()
        name = installer.CODE_FILES[0]
        (installer.SOURCE / name).write_bytes(b'raise RuntimeError("tampered code")')
        with self.assertRaisesRegex(RuntimeError, 'differs from reviewed bootstrap'):
            installer.copy(name, root / 'not-created')
        self.assertFalse((root / 'not-created').exists())

    def preflight_context(self, stack):
        stack.enter_context(patch.object(installer, '__file__', str(installer.INSTALLER)))
        stack.enter_context(patch.object(installer, 'trusted'))
        stack.enter_context(patch.object(installer.os, 'getuid', return_value=0))
        stack.enter_context(patch.object(installer.os, 'geteuid', return_value=0))
        stack.enter_context(patch.object(installer.sys, 'flags', SimpleNamespace(isolated=True)))
        stack.enter_context(patch.object(installer.sys, 'dont_write_bytecode', True))

    def test_existing_roots_and_dangling_links_are_preserved(self):
        _, stack = self.sandbox()
        self.preflight_context(stack)
        for root in (installer.BASE, installer.STATE_ROOT, installer.RUN_ROOT):
            for kind in ('directory', 'dangling'):
                with self.subTest(root=root, kind=kind):
                    if kind == 'directory':
                        root.mkdir()
                    else:
                        root.symlink_to(root.parent / 'missing')
                    with self.assertRaisesRegex(RuntimeError, 'fresh deployment required'):
                        installer.preflight()
                    self.assertTrue(os.path.lexists(root))
                    # Test fixture cleanup, never installer cleanup.
                    root.rmdir() if kind == 'directory' else root.unlink()

    def test_preflight_refuses_workspace_entry_and_nonisolated_interpreter(self):
        _, stack = self.sandbox()
        self.preflight_context(stack)
        with patch.object(installer, '__file__', str(SCRIPT)), self.assertRaisesRegex(RuntimeError, 'workspace'):
            installer.preflight()
        with patch.object(installer.sys, 'flags', SimpleNamespace(isolated=False)), self.assertRaisesRegex(RuntimeError, '-I -B'):
            installer.preflight()

    def test_bootstrap_trust_checks_owner_write_bits_links_and_acl(self):
        root, _ = self.sandbox()
        target = root / 'bootstrap'
        target.write_text('# synthetic')
        good = dict(st_mode=0o100400, st_uid=0, st_nlink=1)
        variants = [dict(st_uid=1000), dict(st_mode=0o100420), dict(st_nlink=2), dict(st_mode=0o120777)]
        for changes in variants:
            with self.subTest(changes=changes), patch.object(Path, 'lstat', return_value=SimpleNamespace(**dict(good, **changes))), \
                 self.assertRaises(RuntimeError):
                installer.trusted(target)
        with patch.object(Path, 'lstat', return_value=SimpleNamespace(**good)), \
             patch.object(installer.os, 'listxattr', return_value=['system.posix_acl_access']), self.assertRaises(RuntimeError):
            installer.trusted(target)

    def test_success_commits_ready_after_isolated_deployment_validation(self):
        _, stack = self.sandbox()
        self.source()
        stack.enter_context(patch.object(installer, 'preflight'))
        def validate(command, **kwargs):
            self.assertEqual(json.loads(installer.STATE.read_text())['phase'], 'validating')
            self.assertEqual(command[:4], ['/usr/bin/python3', '-I', '-B', '-c'])
            self.assertEqual(command[4], installer.VERIFY)
            self.assertEqual(json.loads(command[5]), list(installer.PUBLIC_FILES))
            self.assertEqual(kwargs['cwd'], '/')
            self.assertEqual(kwargs['env'], {'LANG': 'C.UTF-8'})
            self.assertNotIn(str(installer.SOURCE), command[4])
            self.assertTrue((installer.CODE / 'agent_task_platform/isolation/layout.py').exists())
            return SimpleNamespace(stdout='{"synthetic":true}')
        stack.enter_context(patch.object(installer.subprocess, 'run', side_effect=validate))
        # umask is process-global: keep the test process unchanged.
        stack.enter_context(patch.object(installer.os, 'umask'))
        stack.enter_context(patch('builtins.print'))
        installer.main()
        self.assertEqual(json.loads(installer.STATE.read_text()), dict(version='atp-install-v1', phase='ready'))
        self.assertEqual(installer.STATE.stat().st_mode & 0o777, 0o400)

    def test_copy_validation_and_interrupt_failures_preserve_identifiable_state(self):
        for stage, error in (('copy', OSError('synthetic copy failure')),
                             ('validation', subprocess.CalledProcessError(1, ['synthetic'])),
                             ('interrupt', KeyboardInterrupt())):
            with self.subTest(stage=stage):
                # Separate fixture for each simulated install.
                with ExitStack() as local:
                    root = Path(local.enter_context(TemporaryDirectory()))
                    for name, value in dict(BASE=root / 'opt', STATE=root / 'opt/install-state.json',
                                            STATE_ROOT=root / 'var', RUN_ROOT=root / 'run').items():
                        local.enter_context(patch.object(installer, name, value))
                    local.enter_context(patch.object(installer, 'preflight'))
                    local.enter_context(patch.object(installer.os, 'chown'))
                    local.enter_context(patch.object(installer.os, 'fchown'))
                    local.enter_context(patch.object(installer.os, 'umask'))
                    def populate():
                        installer.directory(installer.STATE_ROOT)
                        installer.directory(installer.RUN_ROOT)
                        if stage != 'validation':
                            raise error
                    local.enter_context(patch.object(installer, 'populate', side_effect=populate))
                    local.enter_context(patch.object(installer.subprocess, 'run', side_effect=error))
                    with self.assertRaisesRegex(SystemExit, 'preserve all three roots'):
                        installer.main()
                    self.assertEqual(json.loads(installer.STATE.read_text())['phase'], 'failed')
                    self.assertTrue(all(p.is_dir() for p in (installer.BASE, installer.STATE_ROOT, installer.RUN_ROOT)))

    def test_commit_fsync_failure_records_failure_and_invalidates_base_mode(self):
        _, stack = self.sandbox()
        self.source()
        stack.enter_context(patch.object(installer, 'preflight'))
        stack.enter_context(patch.object(installer.os, 'umask'))
        stack.enter_context(patch.object(installer.subprocess, 'run', return_value=SimpleNamespace(stdout='{}')))
        original = installer.sync_directory
        failed = False
        def sync(path):
            nonlocal failed
            if not failed and installer.STATE.exists() and json.loads(installer.STATE.read_text())['phase'] == 'ready':
                failed = True
                raise OSError('synthetic commit fsync failure')
            return original(path)
        stack.enter_context(patch.object(installer, 'sync_directory', side_effect=sync))
        with self.assertRaises(SystemExit):
            installer.main()
        self.assertTrue(failed)
        state = json.loads(installer.STATE.read_text())
        self.assertEqual(state, dict(version='atp-install-v1', phase='failed', stage='committing', error='OSError'))
        self.assertEqual(installer.BASE.stat().st_mode & 0o777, 0o700)

    def test_failed_state_write_preserves_previous_unready_state_and_partial_file(self):
        _, stack = self.sandbox()
        stack.enter_context(patch.object(installer, 'preflight'))
        stack.enter_context(patch.object(installer.os, 'umask'))
        def populate():
            # Simulate write failure before temporary-state rename. It must not
            # turn an incomplete install into ready or remove evidence to retry.
            (installer.BASE / '.install-state.tmp').write_bytes(b'partial synthetic state')
            raise OSError('synthetic disk failure')
        stack.enter_context(patch.object(installer, 'populate', side_effect=populate))
        with self.assertRaises(SystemExit):
            installer.main()
        self.assertEqual(json.loads(installer.STATE.read_text())['phase'], 'copying')
        self.assertEqual((installer.BASE / '.install-state.tmp').read_bytes(), b'partial synthetic state')

    def test_source_change_during_copy_is_rejected(self):
        self.sandbox()
        installer.SOURCE.mkdir()
        (installer.SOURCE / 'file').write_bytes(b'synthetic')
        fstat = os.fstat
        calls = 0
        def change(fd):
            nonlocal calls
            actual = fstat(fd)
            calls += 1
            return SimpleNamespace(st_mode=actual.st_mode, st_nlink=actual.st_nlink, st_size=actual.st_size,
                                   st_mtime_ns=actual.st_mtime_ns + (calls > 1), st_ctime_ns=actual.st_ctime_ns)
        with patch.object(installer.os, 'fstat', side_effect=change), self.assertRaisesRegex(RuntimeError, 'changed during copy'):
            installer.source_bytes(Path('file'))

    def test_unready_or_missing_state_blocks_runtime_before_other_checks(self):
        with TemporaryDirectory() as root, patch.object(layout, 'INSTALL_STATE', Path(root) / 'state'), \
             patch.object(layout, 'identities') as identities:
            with self.assertRaises(FileNotFoundError):
                layout.validate()
            for phase in ('copying', 'validating', 'failed', 'unknown'):
                layout.INSTALL_STATE.write_text(json.dumps(dict(version='atp-install-v1', phase=phase)))
                with patch.object(layout, 'metadata', return_value=dict(uid=0, gid=0, mode=0o400, directory=False)):
                    with self.subTest(phase=phase), self.assertRaisesRegex(IsolationError, 'NOT_READY'):
                        layout.validate()
            identities.assert_not_called()

    def test_installer_validation_state_does_not_authorize_runtime(self):
        with TemporaryDirectory() as root, patch.object(layout, 'INSTALL_STATE', Path(root) / 'state'), \
             patch.object(layout, 'metadata', return_value=dict(uid=0, gid=0, mode=0o400, directory=False)):
            layout.INSTALL_STATE.write_text(json.dumps(dict(version='atp-install-v1', phase='validating')))
            layout.installation_state(installing=True)
            with self.assertRaises(IsolationError):
                layout.installation_state()
            layout.INSTALL_STATE.write_text(json.dumps(dict(version='atp-install-v1', phase='ready')))
            layout.installation_state()
            with self.assertRaises(IsolationError):
                layout.installation_state(installing=True)

    def test_state_requires_root_readonly_single_link_metadata(self):
        for changes in (dict(uid=1000), dict(gid=987), dict(mode=0o644), dict(directory=True)):
            with self.subTest(changes=changes), patch.object(layout, 'metadata', return_value=dict(
                    dict(uid=0, gid=0, mode=0o400, directory=False), **changes)), self.assertRaises(IsolationError):
                layout.installation_state()
