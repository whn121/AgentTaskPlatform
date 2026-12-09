"""Transaction fault injection in private temporary fixtures; no host deployment I/O.

Production authority remains root-only. Tests substitute only the fixture owner,
trusted directory modes/ancestors, maintenance scan and layout child. Actual
O_TMPFILE/linkat, identities, hashes, xattrs, rename, unlink and fsync are exercised.
"""
from contextlib import ExitStack
import copy
import errno
import importlib.util
import os
import stat
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[2] / 'scripts/upgrade_phase612.py'


class PowerLoss(BaseException):
    pass


class UpgradeTests(unittest.TestCase):
    def fixture(self):
        spec = importlib.util.spec_from_file_location('phase612_fixture', SCRIPT)
        u = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(u)
        temporary = tempfile.TemporaryDirectory(prefix='phase612-test-')
        root = Path(temporary.name)
        self.addCleanup(temporary.cleanup)
        stack = ExitStack()
        self.addCleanup(stack.close)
        u.OWNER_UID, u.OWNER_GID = os.getuid(), os.getgid()
        u.FILE_META.update(uid=os.getuid(), gid=os.getgid())
        u.ADMIN_META.update(uid=os.getuid(), gid=os.getgid())
        u.AUDIT_META.update(uid=os.getuid(), gid=os.getgid())
        u.BASE, u.CODE = root / 'deployment', root / 'deployment/code'
        u.MANIFEST, u.STATE = u.BASE / 'deployment.json', u.BASE / 'install-state.json'
        u.ANSWER = root / 'NEVER-OPEN-PRIVATE-ANSWER'
        u.DATABASE = root / 'NEVER-OPEN-DATABASE'
        u.TRANSACTION = root / 'transaction'
        u.RECORD = u.TRANSACTION / 'transaction.json'
        u.TARGETS = tuple(u.CODE / n for n in u.PINNED_SHA256) + (u.MANIFEST, u.STATE)
        u.TEMPS = {p: p.with_name('.phase612-' + p.name + '.tmp') for p in u.TARGETS}
        u.BACKUPS = {u.TRANSACTION / ('old-' + str(i) + '.py') for i in range(3)} | {
            u.TRANSACTION / 'old-deployment.json', u.TRANSACTION / 'old-install-state.json',
            u.TRANSACTION / 'new-deployment.json'}
        payloads = {n: ('# NEW ' + n + '\n').encode() for n in u.PINNED_SHA256}
        u.PINNED_SHA256 = {n: u.sha(b) for n, b in payloads.items()}
        u.AUDITED_OLD_SHA256 = {}
        for i, name in enumerate(u.OLD_FILES):
            path = u.CODE / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(('# OLD ' + name + '\n').encode())
            os.utime(path, ns=(1_600_000_000_000_000_000 + i, 1_600_000_001_000_000_000 + i))
            os.setxattr(path, 'user.phase612.fixture', b'original attribute\x00')
            path.chmod(0o444)
            u.AUDITED_OLD_SHA256[name] = u.sha(u.read_bytes(path))
        public = u.BASE / 'unchanged.txt'
        public.write_bytes(b'unchanged public fixture')
        public.chmod(0o444)
        real_metadata = u.metadata

        def metadata(path, **kwargs):
            path = Path(path)
            self.assertTrue(path == root or root in path.parents, 'escaped temporary fixture: ' + str(path))
            result = real_metadata(path, **kwargs)
            # A non-root test cannot populate 0555 directories. Simulate only
            # their reviewed mode while keeping real regular-file attributes.
            if result['directory'] and path != u.BASE and u.BASE in path.parents:
                result['mode'] = 0o555
            return result

        stack.enter_context(patch.object(u, 'metadata', side_effect=metadata))
        u.test_trusted_ancestors = u.trusted_ancestors
        stack.enter_context(patch.object(u, 'trusted_ancestors', side_effect=lambda p:
                                        self.assertTrue(root in p.parents or p == root)))
        stack.enter_context(patch.object(u, 'quiescent', side_effect=lambda:
                                        self.assertTrue(root in u.BASE.parents)))
        stack.enter_context(patch.object(u.subprocess, 'run', side_effect=AssertionError('host subprocess forbidden')))
        old = u.snapshot()
        raw = u.encoded(old)
        u.OLD_MANIFEST_SHA256 = u.sha(raw)
        u.MANIFEST.write_bytes(raw)
        u.MANIFEST.chmod(0o400)
        u.STATE.write_bytes(b'{"version": "atp-install-v1", "phase": "ready"}')
        u.STATE.chmod(0o400)
        u.test_audit_path = root / 'independent-audit.json'
        audit = dict(source=u.AUDIT_SOURCE, manifest_sha256=u.OLD_MANIFEST_SHA256,
                     files=u.AUDITED_OLD_SHA256.copy())

        u.test_audit_path.write_bytes(u.encoded(audit))
        u.test_audit_path.chmod(0o600)

        def validate(digest, *, installing=False):
            self.assertEqual(u.decoded(u.read_bytes(u.STATE)), u.VALIDATING if installing else u.READY)
            self.assertEqual(u.sha(u.read_bytes(u.MANIFEST)), digest)
            self.assertEqual(u.snapshot(), u.decoded(u.read_bytes(u.MANIFEST)))
        stack.enter_context(patch.object(u, 'validate_layout', side_effect=validate))
        return u, payloads, audit

    def prepared(self):
        u, payloads, audit = self.fixture()
        raw, state, old, new = u.preflight(audit)
        record = u.prepare(audit, raw, state, new)
        return u, payloads, audit, record, old, new

    def pending(self, stage=4):
        u, payloads, audit, record, old, new = self.prepared()
        u.save_record(record, 'updating')
        u.replace(record, u.STATE, u.encoded(u.VALIDATING))
        for name in list(payloads)[:stage]:
            u.replace(record, u.CODE / name, payloads[name])
        return u, payloads, audit, record, old, new

    def images(self, u):
        return {str(p): u.file_image(p) if os.path.lexists(p) else None
                for p in (*u.TARGETS, *u.TEMPS.values(), *u.TRANSACTION.iterdir())}

    def recover_twice(self, u, expected='rolled-back'):
        u.recover(apply=True, audit_path=None)
        self.assertEqual(u.load_record()['phase'], expected)
        before = self.images(u)
        self.assertTrue(u.recover(apply=True, audit_path=None)[1])  # directory fsync only
        self.assertFalse(u.recover(apply=False, audit_path=None)[1])
        self.assertEqual(self.images(u), before)

    def preparing(self, completed=1):
        u, payloads, audit = self.fixture()
        raw, state, old, new = u.preflight(audit)
        write, save = u.write_exclusive, u.save_record
        count = 0
        def interrupted_backup(*args, **kwargs):
            nonlocal count
            if count == completed:
                raise PowerLoss()
            write(*args, **kwargs)
            count += 1
        def before_prepared(record, phase):
            if phase == 'prepared':
                raise PowerLoss()
            save(record, phase)
        with patch.object(u, 'write_exclusive', side_effect=interrupted_backup), \
                patch.object(u, 'save_record', side_effect=before_prepared):
            with self.assertRaises(PowerLoss):
                u.prepare(audit, raw, state, new)
        record = u.load_record()
        self.assertEqual(record['phase'], 'preparing')
        return u, payloads, audit, record, old, new

    def proposed_artifact(self, u, record):
        target = u.STATE
        fd, image = u.anonymous_file(target.parent, u.encoded(u.VALIDATING), 0o400)
        self.addCleanup(os.close, fd)
        pending = copy.deepcopy(record)
        pending['artifacts'].append(dict(transaction_id=record['transaction_id'],
                                         target=str(target), image=image, purpose='forward'))
        return pending, fd

    def refuses_without_writes(self, u, operation):
        before = self.images(u)
        with ExitStack() as stack:
            for name in ('anonymous_file', 'publish_anonymous', 'clean_temps', 'replace', 'sync_directory'):
                stack.enter_context(patch.object(u, name, side_effect=AssertionError('write before refusal: ' + name)))
            for name in ('replace', 'unlink', 'chmod', 'chown'):
                stack.enter_context(patch.object(u.os, name, side_effect=AssertionError('mutation before refusal: ' + name)))
            with self.assertRaises(u.Refusal):
                operation()
        self.assertEqual(self.images(u), before)

    def test_directory_any_xattr_refuses_snapshots_guards_and_transaction(self):
        for location in ('base', 'target-parent', 'untouched-directory', 'transaction'):
            with self.subTest(location=location):
                u, _, _, record, _, _ = self.prepared()
                directory = {'base': u.BASE, 'target-parent': (u.CODE / u.OLD_FILES[0]).parent,
                             'untouched-directory': u.BASE / 'other', 'transaction': u.TRANSACTION}[location]
                if location == 'untouched-directory':
                    directory.mkdir()
                os.setxattr(directory, 'user.phase612.directory', b'unsupported even in user namespace')
                checks = [lambda: u.save_record(record, 'updating')]
                if location != 'transaction':
                    checks.extend((u.snapshot, u.snapshot_without_temps))
                if location in ('base', 'target-parent'):
                    checks.append(u.deployment_write_guard)
                if location == 'transaction':
                    checks.append(u.load_record)
                for check in checks:
                    self.refuses_without_writes(u, check)

    def test_directory_xattr_namespaces_and_query_failure_are_not_ignored(self):
        for name in ('user.note', 'security.label', 'trusted.note', 'system.posix_acl_access', None):
            with self.subTest(name=name):
                u, _, _ = self.fixture()
                listing = u.os.listxattr
                def attributes(fd, *args, **kwargs):
                    if isinstance(fd, int) and stat.S_ISDIR(os.fstat(fd).st_mode):
                        if name is None:
                            raise OSError(errno.ENOTSUP, 'xattrs unavailable')
                        return [name]
                    return listing(fd, *args, **kwargs)
                with patch.object(u.os, 'listxattr', side_effect=attributes):
                    with self.assertRaises(u.Refusal):
                        u.metadata(u.BASE)

    def test_directory_unknown_flags_and_failed_ioctl_refuse_writes(self):
        for flags in (0x10, 0x20, 0x20000000, 'unsupported', 'failed'):
            with self.subTest(flags=flags):
                u, _, _, record, _, _ = self.prepared()
                ioctl = u.fcntl.ioctl
                def query(fd, request, values, mutate):
                    if stat.S_ISDIR(os.fstat(fd).st_mode):
                        if isinstance(flags, str):
                            raise OSError(errno.ENOTTY if flags == 'unsupported' else errno.EIO, flags)
                        values[0] = flags
                        return 0
                    return ioctl(fd, request, values, mutate)
                with patch.object(u.fcntl, 'ioctl', side_effect=query):
                    self.refuses_without_writes(u, lambda: u.save_record(record, 'updating'))
                    with self.assertRaises(u.Refusal):
                        u.snapshot()

    def test_directory_supported_flags_are_separate_from_file_images(self):
        u, _, _ = self.fixture()
        ioctl = u.fcntl.ioctl
        def query(fd, request, values, mutate):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                values[0] = 0x00081000  # extents + directory htree index
                return 0
            return ioctl(fd, request, values, mutate)
        with patch.object(u.fcntl, 'ioctl', side_effect=query):
            directory = u.metadata(u.BASE, digest=True)
        self.assertEqual(set(directory), {'uid', 'gid', 'mode', 'directory'})
        self.assertTrue(directory['directory'])
        # The fixture's original regular files still capture and restore user.*.
        original = u.file_image(u.CODE / u.OLD_FILES[0])
        self.assertIn('user.phase612.fixture', original['xattrs'])

    def test_trusted_transaction_ancestors_check_directory_security_attributes(self):
        for attribute in ('xattr', 'flags', 'ioctl-failure'):
            with self.subTest(attribute=attribute):
                u, _, _, record, _, _ = self.prepared()
                root = u.TRANSACTION.parent
                metadata, ioctl = u.metadata, u.fcntl.ioctl
                identity = root.stat()
                if attribute == 'xattr':
                    os.setxattr(root, 'user.unrestored.ancestor', b'refuse')
                def fixture_metadata(path, **kwargs):
                    if path == root or root in path.parents:
                        return metadata(path, **kwargs)
                    # Model trusted external ancestors without examining them.
                    return dict(uid=0, gid=0, mode=0o755, directory=True)
                def query(fd, request, values, mutate):
                    s = os.fstat(fd)
                    if (s.st_dev, s.st_ino) == (identity.st_dev, identity.st_ino) and attribute != 'xattr':
                        if attribute == 'ioctl-failure':
                            raise OSError(errno.ENOTTY, 'ancestor flags unavailable')
                        values[0] = 0x10
                        return 0
                    return ioctl(fd, request, values, mutate)
                with patch.object(u, 'metadata', side_effect=fixture_metadata), \
                        patch.object(u, 'trusted_ancestors', side_effect=u.test_trusted_ancestors), \
                        patch.object(u.fcntl, 'ioctl', side_effect=query):
                    self.refuses_without_writes(u, lambda: u.save_record(record, 'updating'))

    def test_directory_checks_never_follow_leaf_or_ancestor_symlinks(self):
        u, _, _ = self.fixture()
        alias = u.BASE.parent / 'alias'
        alias.symlink_to(u.CODE, target_is_directory=True)
        for path in (alias, alias / 'agent_task_platform'):
            with self.subTest(path=path):
                with patch.object(u.os, 'listxattr', side_effect=AssertionError('followed directory link')):
                    with self.assertRaises((OSError, u.Refusal)):
                        u.metadata(path)
        # Replace a previously lstat-checked directory just before its safe open.
        directory = u.CODE / 'agent_task_platform'
        kept = u.BASE.parent / 'kept-directory'
        opener = u.open_read
        def switched(path, **kwargs):
            if path == directory:
                directory.rename(kept)
                directory.symlink_to(kept, target_is_directory=True)
            return opener(path, **kwargs)
        with patch.object(u, 'open_read', side_effect=switched), \
                patch.object(u.os, 'listxattr', side_effect=AssertionError('followed replacement link')):
            with self.assertRaises((OSError, u.Refusal)):
                u.metadata(directory)

    def test_save_record_rechecks_unknown_targets_backups_and_untouched_tree(self):
        for mutation in ('target', 'backup', 'untouched'):
            with self.subTest(mutation=mutation):
                u, _, _, record, _, _ = self.prepared()
                path = {'target': u.CODE / u.OLD_FILES[0], 'backup': u.backup_name(u.OLD_FILES[0]),
                        'untouched': u.BASE / 'unchanged.txt'}[mutation]
                mode = path.stat().st_mode & 0o777
                path.chmod(0o600)
                path.write_bytes(b'unknown direct caller mutation')
                path.chmod(mode)
                self.refuses_without_writes(u, lambda: u.save_record(record, 'updating'))
                self.assertEqual(u.load_record(), record)

    def test_save_artifact_rechecks_old_registry_before_accepting_receipt(self):
        for mutation in ('target', 'temp', 'backup', 'untouched'):
            with self.subTest(mutation=mutation):
                u, _, _, record, _, _ = self.pending(stage=0)
                pending, fd = self.proposed_artifact(u, record)
                if mutation == 'temp':
                    # The candidate WOULD authorize this inode, but the old
                    # journal does not: a receipt cannot legitimize unknown data.
                    u.publish_anonymous(fd, u.TEMPS[u.STATE])
                else:
                    path = {'target': u.CODE / u.OLD_FILES[0], 'backup': u.backup_name(u.OLD_FILES[0]),
                            'untouched': u.BASE / 'unchanged.txt'}[mutation]
                    mode = path.stat().st_mode & 0o777
                    path.chmod(0o600)
                    path.write_bytes(b'unknown before artifact registration')
                    path.chmod(mode)
                self.refuses_without_writes(u, lambda: u.save_artifact(record, pending))
                self.assertEqual(u.load_record(), record)

    def test_save_artifact_identity_phase_and_receipt_prefix_are_immutable(self):
        for mutation in ('identity', 'originals', 'phase', 'prefix', 'backups'):
            with self.subTest(mutation=mutation):
                u, _, _, record, _, _ = self.pending(stage=0)
                pending, _ = self.proposed_artifact(u, record)
                if mutation == 'identity':
                    pending['transaction_id'] = '0' * 32
                elif mutation == 'originals':
                    pending['originals'][str(u.STATE)]['inode'] += 1
                elif mutation == 'phase':
                    pending['phase'] = 'commit-intent'
                elif mutation == 'prefix':
                    pending['artifacts'][0]['image']['inode'] += 1
                else:
                    pending['backup_receipts'].clear()
                self.refuses_without_writes(u, lambda: u.save_artifact(record, pending))

    def test_initial_and_partial_preparing_use_dedicated_inspection(self):
        u, _, audit = self.fixture()
        raw, state, _, new = u.preflight(audit)
        # prepare() must not inspect a nonexistent chain or require full backups
        # during each preparing receipt append. It verifies completeness at end.
        with patch.object(u, 'inspect_transaction', side_effect=AssertionError('full inspection too early')):
            record = u.prepare(audit, raw, state, new)
        self.assertEqual(record['phase'], 'prepared')
        self.assertEqual(set(record['backup_receipts']), {str(p) for p in u.BACKUPS})
        u, _, _, record, _, _ = self.preparing(completed=1)
        self.refuses_without_writes(u, lambda: u.save_record(record, 'prepared'))
        u.save_record(record, 'preparing')  # legal self-transition with partial set
        self.assertEqual(len(record['backup_receipts']), 1)

    def test_artifact_registration_requires_a_deployment_write_phase(self):
        for phase in ('preparing', 'prepared'):
            with self.subTest(phase=phase):
                u, _, _, record, _, _ = self.preparing() if phase == 'preparing' else self.prepared()
                pending, _ = self.proposed_artifact(u, record)
                self.refuses_without_writes(u, lambda: u.save_artifact(record, pending))

    def test_prepared_transition_rechecks_tree_after_full_backup_verification(self):
        u, _, _, record, _, _ = self.preparing(completed=6)
        verify = u.verified_backups
        def changed_after_verification(value):
            result = verify(value)
            path = u.BASE / 'unchanged.txt'
            path.chmod(0o600)
            path.write_bytes(b'changed during preparing to prepared')
            path.chmod(0o444)
            return result
        with patch.object(u, 'verified_backups', side_effect=changed_after_verification), \
                patch.object(u, 'anonymous_file', side_effect=AssertionError('journal append after tree changed')):
            with self.assertRaises(u.Refusal):
                u.save_record(record, 'prepared')
        self.assertEqual(u.load_record(), record)

    def test_phase_transitions_check_destination_disk_state(self):
        for destination in ('commit-intent', 'committed', 'rollback-ready', 'rolled-back'):
            with self.subTest(destination=destination):
                u, payloads, _, record, _, new = self.pending(stage=1)
                if destination == 'committed':
                    for name in payloads:
                        u.replace(record, u.CODE / name, payloads[name])
                    u.replace(record, u.MANIFEST, u.encoded(new))
                    u.save_record(record, 'commit-intent')  # still validating
                elif destination in ('rollback-ready', 'rolled-back'):
                    u.save_record(record, 'rolling-back')
                    if destination == 'rolled-back':
                        # Exercise the real rollback-ready path, stop before its
                        # final ready publication, then try to skip that write.
                        with patch.object(u, 'finish_rollback', side_effect=PowerLoss()):
                            with self.assertRaises(PowerLoss):
                                u.rollback(record)
                self.refuses_without_writes(u, lambda: u.save_record(record, destination))

    def test_artifact_receipt_is_durable_before_anonymous_inode_is_named(self):
        u, payloads, _, record, _, _ = self.pending(stage=0)
        target = u.CODE / u.OLD_FILES[0]
        publish = u.publish_anonymous
        fsync = u.os.fsync
        synced = []
        def sync(fd):
            fsync(fd)
            synced.append(os.fstat(fd))
        def publication(fd, path):
            if path == u.TEMPS[target]:
                disk = u.load_record()
                receipt = disk['artifacts'][-1]
                self.assertEqual(receipt['image']['inode'], os.fstat(fd).st_ino)
                self.assertEqual(disk, record)
                journal = u.journal_path(disk['sequence']).stat()
                directory = u.TRANSACTION.stat()
                self.assertTrue(any(s.st_ino == journal.st_ino and s.st_dev == journal.st_dev for s in synced))
                self.assertTrue(any(s.st_ino == directory.st_ino and s.st_dev == directory.st_dev for s in synced))
            return publish(fd, path)
        with patch.object(u.os, 'fsync', side_effect=sync), \
                patch.object(u, 'publish_anonymous', side_effect=publication):
            u.replace(record, target, payloads[u.OLD_FILES[0]])

    def test_replace_rechecks_deployment_after_anonymous_staging(self):
        u, payloads, _, record, _, _ = self.pending(stage=0)
        target = u.CODE / u.OLD_FILES[0]
        anonymous = u.anonymous_file
        before = copy.deepcopy(record)
        def changed(parent, *args, **kwargs):
            result = anonymous(parent, *args, **kwargs)
            other = u.CODE / u.OLD_FILES[-1]
            other.chmod(0o600)
            other.write_bytes(b'unknown after replace initial inspection')
            other.chmod(0o444)
            return result
        with patch.object(u, 'anonymous_file', side_effect=changed), \
                patch.object(u, 'publish_anonymous', side_effect=AssertionError('published after mutation')):
            with self.assertRaises(u.Refusal):
                u.replace(record, target, payloads[u.OLD_FILES[0]])
        self.assertEqual(u.load_record(), before)
        self.assertFalse(u.TEMPS[target].exists())

    def test_aborted_partial_backups_are_retained_and_missing_set_is_recorded(self):
        for completed in (0, 1, 5, 6):
            with self.subTest(completed=completed):
                u, _, _, _, old, _ = self.preparing(completed=completed)
                before = self.images(u)
                detail, written = u.recover(apply=False, audit_path=None)
                self.assertFalse(written)
                self.assertEqual(self.images(u), before)
                with patch.object(u, 'replace', side_effect=AssertionError('deployment write')), \
                        patch.object(u, 'clean_temps', side_effect=AssertionError('cleanup')), \
                        patch.object(u.os, 'replace', side_effect=AssertionError('rename')), \
                        patch.object(u.os, 'unlink', side_effect=AssertionError('unlink')):
                    detail, written = u.recover(apply=True, audit_path=None)
                self.assertTrue(written)  # journal-only aborted publication
                record = u.load_record()
                missing = sorted(p.name for p in u.BACKUPS if not os.path.lexists(p))
                self.assertEqual(record['phase'], 'aborted')
                self.assertEqual(record['aborted_missing_backups'], missing)
                self.assertEqual(len(missing), 6 - completed)
                if completed < 6:
                    self.assertIn('backup coverage partial', detail)
                    self.assertNotIn('complete verified set', detail)
                    for name in missing:
                        self.assertIn(name, detail)
                    with self.assertRaises(u.Refusal):
                        u.verified_backups(record)
                for path, image in before.items():
                    self.assertEqual(self.images(u)[path], image)
                self.assertEqual(u.snapshot(), old)
                self.assert_terminal_preserves_files(u)

    def assert_terminal_preserves_files(self, u):
        before = self.images(u)
        with patch.object(u, 'anonymous_file', side_effect=AssertionError('terminal journal write')), \
                patch.object(u, 'replace', side_effect=AssertionError('terminal deployment write')), \
                patch.object(u, 'clean_temps', side_effect=AssertionError('terminal cleanup')):
            self.assertTrue(u.recover(apply=True, audit_path=None)[1])  # directory fsync only
            self.assertFalse(u.recover(apply=False, audit_path=None)[1])
        self.assertEqual(self.images(u), before)

    def test_preparing_receipt_without_published_backup_can_abort(self):
        u, _, audit = self.fixture()
        raw, state, _, new = u.preflight(audit)
        publish = u.publish_anonymous
        def before_backup(fd, path):
            if path in u.BACKUPS:
                receipt = u.load_record()['backup_receipts'][str(path)]
                self.assertEqual(receipt['inode'], os.fstat(fd).st_ino)
                raise PowerLoss()
            publish(fd, path)
        with patch.object(u, 'publish_anonymous', side_effect=before_backup):
            with self.assertRaises(PowerLoss):
                u.prepare(audit, raw, state, new)
        self.assertEqual(len(u.load_record()['backup_receipts']), 1)
        self.assertFalse(any(p.exists() for p in u.BACKUPS))
        u.recover(apply=True, audit_path=None)
        self.assertEqual(u.load_record()['aborted_missing_backups'], sorted(p.name for p in u.BACKUPS))
        self.assert_terminal_preserves_files(u)

    def test_partial_backup_corruption_never_aborts_or_cleans_evidence(self):
        for terminal in (False, True):
            for mutation in ('content', 'replacement', 'mode', 'hardlink', 'symlink', 'unknown', 'unregistered'):
                with self.subTest(terminal=terminal, mutation=mutation):
                    u, _, _, _, _, _ = self.preparing(completed=1)
                    if terminal:
                        u.recover(apply=True, audit_path=None)
                    backup = u.backup_name(u.OLD_FILES[0])
                    if mutation == 'content':
                        backup.chmod(0o600)
                        backup.write_bytes(b'changed partial backup')
                        backup.chmod(0o400)
                    elif mutation == 'replacement':
                        replacement = u.BASE.parent / 'replacement-backup'
                        replacement.write_bytes(u.read_bytes(backup))
                        replacement.chmod(0o400)
                        os.replace(replacement, backup)
                    elif mutation == 'mode':
                        backup.chmod(0o600)
                    elif mutation == 'hardlink':
                        os.link(backup, u.BASE.parent / 'backup-hardlink')
                    elif mutation == 'symlink':
                        kept = u.BASE.parent / 'kept-backup'
                        backup.rename(kept)
                        backup.symlink_to(kept)
                    else:
                        path = (u.TRANSACTION / 'unknown-backup' if mutation == 'unknown'
                                else u.backup_name(u.OLD_FILES[1]))
                        path.write_bytes(u.read_bytes(u.CODE / u.OLD_FILES[1]))
                        path.chmod(0o400)
                    # file_image intentionally refuses unsafe symlinks/hardlinks;
                    # capture their lstat/raw names without trying to image them.
                    before = {p: p.lstat() for p in u.TRANSACTION.iterdir()}
                    targets = {p: u.file_image(p) if p.exists() else None for p in u.TARGETS}
                    with patch.object(u, 'anonymous_file', side_effect=AssertionError('journal write')), \
                            patch.object(u, 'replace', side_effect=AssertionError('deployment write')), \
                            patch.object(u, 'clean_temps', side_effect=AssertionError('cleanup')), \
                            patch.object(u.os, 'unlink', side_effect=AssertionError('unlink')):
                        for apply in (False, True):
                            with self.assertRaises(u.Refusal):
                                u.recover(apply=apply, audit_path=None)
                    self.assertEqual({p: p.lstat() for p in u.TRANSACTION.iterdir()}, before)
                    self.assertEqual({p: u.file_image(p) if p.exists() else None for p in u.TARGETS}, targets)

    def test_aborted_rejects_later_loss_of_previously_verified_backup(self):
        u, _, _, _, _, _ = self.preparing(completed=1)
        u.recover(apply=True, audit_path=None)
        u.backup_name(u.OLD_FILES[0]).unlink()  # deliberate evidence corruption
        self.refuses_without_writes(u, lambda: u.recover(apply=True, audit_path=None))

    def test_aborted_rejects_same_content_replacement_of_original_target(self):
        u, _, _, _, _, _ = self.preparing(completed=1)
        u.recover(apply=True, audit_path=None)
        target = u.CODE / u.OLD_FILES[0]
        original = u.file_image(target)
        replacement = u.BASE.parent / 'replacement-original'
        fd, _ = u.anonymous_file(replacement.parent, u.read_bytes(target), original['mode'], original)
        try:
            u.publish_anonymous(fd, replacement)
        finally:
            os.close(fd)
        os.replace(replacement, target)  # fixture-only administrator mutation
        actual = u.file_image(target)
        self.assertEqual(u.stable_attributes(actual), u.stable_attributes(original))
        self.assertNotEqual(actual['inode'], original['inode'])
        self.refuses_without_writes(u, lambda: u.recover(apply=True, audit_path=None))

    def test_journal_chain_identity_and_both_receipt_prefixes_are_immutable(self):
        for mutation in ('hash', 'identity', 'artifact-prefix', 'backup-prefix', 'legacy-schema'):
            with self.subTest(mutation=mutation):
                u, _, _, record, _, _ = self.pending(stage=0)
                changed = copy.deepcopy(record)
                if mutation == 'hash':
                    changed['previous_sha256'] = '0' * 64
                elif mutation == 'identity':
                    changed['transaction_id'] = '0' * 32
                elif mutation == 'artifact-prefix':
                    changed['artifacts'][0]['image']['inode'] += 1
                    # Add another receipt so the previous prefix is exercised.
                    u.save_record(record, 'updating')
                    changed['sequence'] = record['sequence']
                    changed['previous_sha256'] = record['previous_sha256']
                elif mutation == 'backup-prefix':
                    next(iter(changed['backup_receipts'].values()))['inode'] += 1
                else:
                    del changed['backup_receipts']
                latest = u.journal_path(record['sequence'])
                latest.chmod(0o600)
                latest.write_bytes(u.encoded(changed))
                latest.chmod(0o400)
                self.refuses_without_writes(u, lambda: u.save_record(record, 'updating'))

    def test_normal_upgrade_and_terminal_checks_preserve_files(self):
        u, payloads, audit = self.fixture()
        u.apply_upgrade(payloads, audit)
        self.assertEqual(u.load_record()['phase'], 'committed')
        self.recover_twice(u, 'committed')

    def test_interrupt_before_and_after_each_target_replace(self):
        for index in range(7):  # validating, four code files, manifest, ready
            for after in (False, True):
                with self.subTest(index=index, after=after):
                    u, payloads, audit = self.fixture()
                    real = u.replace
                    count = 0
                    def injected(*args, **kwargs):
                        nonlocal count
                        current = count
                        count += 1
                        if current == index and not after:
                            raise PowerLoss()
                        result = real(*args, **kwargs)
                        if current == index and after:
                            raise PowerLoss()
                        return result
                    with patch.object(u, 'replace', side_effect=injected):
                        with self.assertRaises(u.Refusal):
                            u.apply_upgrade(payloads, audit)
                    self.recover_twice(u)

    def test_unknown_content_in_every_target_refuses_all_writes(self):
        for index in range(6):
            for recover_apply in (False, True):
                with self.subTest(index=index, recover_apply=recover_apply):
                    u, _, _, _, _, _ = self.pending()
                    target = u.TARGETS[index]
                    target.chmod(0o600)
                    target.write_bytes(b'administrator change')
                    target.chmod(0o400 if target in (u.MANIFEST, u.STATE) else 0o444)
                    before = self.images(u)
                    with self.assertRaises(u.Refusal):
                        u.recover(apply=recover_apply, audit_path=None)
                    self.assertEqual(self.images(u), before)

    def test_new_file_same_content_different_inode_is_unknown(self):
        u, payloads, _, _, _, _ = self.pending()
        session = u.CODE / u.NEW_FILE
        replacement = session.with_name('administrator-session')
        replacement.write_bytes(payloads[u.NEW_FILE])
        replacement.chmod(0o444)
        os.replace(replacement, session)
        before = self.images(u)
        with self.assertRaises(u.Refusal):
            u.recover(apply=True, audit_path=None)
        self.assertEqual(self.images(u), before)

    def staged(self):
        u, payloads, audit, record, old, new = self.pending(stage=0)
        target = u.CODE / u.OLD_FILES[0]
        original_publish = u.publish_anonymous
        def injected(fd, destination):
            original_publish(fd, destination)
            if destination == u.TEMPS[target]:
                raise PowerLoss()
        with patch.object(u, 'publish_anonymous', side_effect=injected):
            with self.assertRaises(PowerLoss):
                u.replace(record, target, payloads[u.OLD_FILES[0]])
        return u, target

    def test_registered_temp_survives_crash_and_is_cleaned(self):
        u, target = self.staged()
        self.assertTrue(u.TEMPS[target].exists())
        self.recover_twice(u)
        self.assertFalse(u.TEMPS[target].exists())

    def test_unknown_temp_never_deleted_or_other_targets_modified(self):
        for same_bytes in (False, True):
            with self.subTest(same_bytes=same_bytes):
                u, target = self.staged()
                temp = u.TEMPS[target]
                content = u.read_bytes(temp) if same_bytes else b'unknown temp data'
                replacement = temp.with_name('administrator-temporary')
                replacement.write_bytes(content)
                replacement.chmod(0o444)
                os.replace(replacement, temp)
                before = self.images(u)
                with self.assertRaises(u.Refusal):
                    u.recover(apply=True, audit_path=None)
                self.assertEqual(self.images(u), before)
                self.assertTrue(temp.exists())

    def test_unknown_temp_at_each_path_refuses_batch_cleanup(self):
        for i in range(6):
            with self.subTest(i=i):
                u, _ = self.staged()
                temp = list(u.TEMPS.values())[i]
                if temp.exists():
                    temp.unlink()  # deliberate administrator fixture mutation
                temp.write_bytes(b'unknown')
                temp.chmod(0o400)
                before = self.images(u)
                with self.assertRaises(u.Refusal):
                    u.recover(apply=True, audit_path=None)
                self.assertEqual(self.images(u), before)

    def test_committed_publication_and_fsync_errors(self):
        for point in ('before-link', 'before-directory-fsync', 'after-directory-fsync'):
            with self.subTest(point=point):
                u, payloads, audit = self.fixture()
                original = u.publish_anonymous
                def injected(fd, destination):
                    raw = os.pread(fd, u.LIMIT, 0)
                    is_commit = destination.parent == u.TRANSACTION and b'"phase":"committed"' in raw
                    if not is_commit:
                        return original(fd, destination)
                    if point == 'before-link':
                        raise OSError('simulated publication failure')
                    if point == 'before-directory-fsync':
                        real_fsync = u.os.fsync
                        def fail_directory(descriptor):
                            import stat
                            if stat.S_ISDIR(os.fstat(descriptor).st_mode):
                                raise OSError('simulated fsync failure')
                            real_fsync(descriptor)
                        with patch.object(u.os, 'fsync', side_effect=fail_directory):
                            original(fd, destination)
                    else:
                        original(fd, destination)
                        raise OSError('simulated post-fsync interruption')
                with patch.object(u, 'publish_anonymous', side_effect=injected):
                    with self.assertRaises(u.Refusal):
                        u.apply_upgrade(payloads, audit)
                phase = u.load_record()['phase']
                self.assertEqual(phase, 'commit-intent' if point == 'before-link' else 'committed')
                if phase == 'committed':
                    with patch.object(u, 'sync_directory', wraps=u.sync_directory) as sync:
                        detail, written = u.recover(apply=True, audit_path=None)
                    sync.assert_called_once_with(u.TRANSACTION)
                    self.assertTrue(written)
                    self.assertIn('durability confirmed', detail)
                self.recover_twice(u, 'rolled-back' if phase == 'commit-intent' else 'committed')

    def test_rolling_back_interrupt_at_every_replace(self):
        for index in range(6):  # validating, three old files, manifest, old ready
            for after in (False, True):
                with self.subTest(index=index, after=after):
                    u, _, _, record, _, new = self.pending()
                    u.replace(record, u.MANIFEST, u.encoded(new))
                    u.save_record(record, 'commit-intent')
                    u.replace(record, u.STATE, u.encoded(u.READY))
                    real = u.replace
                    count = 0
                    def injected(*args, **kwargs):
                        nonlocal count
                        current = count
                        count += 1
                        if current == index and not after:
                            raise PowerLoss()
                        result = real(*args, **kwargs)
                        if current == index and after:
                            raise PowerLoss()
                        return result
                    with patch.object(u, 'replace', side_effect=injected):
                        with self.assertRaises(PowerLoss):
                            u.recover(apply=True, audit_path=None)
                    self.recover_twice(u)

    def test_committed_record_mismatch_fails_without_writes(self):
        for index in range(6):
            with self.subTest(index=index):
                u, payloads, audit = self.fixture()
                u.apply_upgrade(payloads, audit)
                target = u.TARGETS[index]
                target.chmod(0o600)
                target.write_bytes(b'unknown committed deployment')
                target.chmod(0o400 if target in (u.STATE, u.MANIFEST) else 0o444)
                before = self.images(u)
                for mutation in (False, True):
                    with self.assertRaises(u.Refusal):
                        u.recover(apply=mutation, audit_path=None)
                self.assertEqual(self.images(u), before)

    def test_committed_with_registered_validating_state_is_refused(self):
        u, payloads, audit = self.fixture()
        real_replace = os.replace
        kept = u.BASE.parent / 'retained-validating-inode'
        def retain_state(src, dst, **kwargs):
            if dst == u.STATE.name and u.read_bytes(u.TEMPS[u.STATE]) == u.encoded(u.READY):
                # Fixture-only retain: move the old inode before the actual
                # atomic ready publication; it still has exactly one link.
                real_replace(dst, kept, src_dir_fd=kwargs['dst_dir_fd'])
            real_replace(src, dst, **kwargs)
        with patch.object(u.os, 'replace', side_effect=retain_state):
            u.apply_upgrade(payloads, audit)
        real_replace(kept, u.STATE)
        record = u.load_record()
        image = u.file_image(u.STATE)
        self.assertTrue(any(a['target'] == str(u.STATE) and u.same_target(a['image'], image)
                            for a in record['artifacts']))
        before = self.images(u)
        with self.assertRaisesRegex(u.Refusal, 'not ready'):
            u.recover(apply=True, audit_path=None)
        self.assertEqual(self.images(u), before)

    def test_unknown_transaction_state_and_v1_refused(self):
        for key, value in (('phase', 'mystery'), ('version', 'atp-phase612-v1')):
            with self.subTest(key=key):
                u, _, _, record, _, _ = self.pending()
                latest = u.journal_path(record['sequence'])
                changed = copy.deepcopy(record)
                changed[key] = value
                latest.chmod(0o600)
                latest.write_bytes(u.encoded(changed))
                latest.chmod(0o400)
                before = self.images(u)
                with self.assertRaises(u.Refusal):
                    u.recover(apply=True, audit_path=None)
                self.assertEqual(self.images(u), before)

    def test_metadata_roundtrip_and_backup_exclusivity(self):
        u, _, _, record, old, _ = self.pending()
        originals = record['originals']
        with self.assertRaises(FileExistsError):
            u.write_exclusive(u.backup_name(u.OLD_FILES[0]), b'clobber', 0o400)
        self.recover_twice(u)
        for name in (*u.OLD_FILES,):
            path = u.CODE / name
            self.assertEqual(u.restored_attributes(u.file_image(path)),
                             u.restored_attributes(originals[str(path)]))
        self.assertEqual(u.snapshot(), old)

    def rollback_reentry(self, destination):
        u, _, _, _, _, _ = self.pending()
        fsync = u.os.fsync
        session = u.CODE / u.NEW_FILE
        parent = session.parent if destination == 'rollback-ready' else u.STATE.parent
        identity = parent.stat()
        expected_phase = 'rolling-back' if destination == 'rollback-ready' else 'rollback-ready'

        def interrupted_sync(fd):
            observed = os.fstat(fd)
            if (observed.st_dev, observed.st_ino) == (identity.st_dev, identity.st_ino):
                record = u.load_record()
                if record['phase'] == expected_phase and (
                        not os.path.lexists(session) if destination == 'rollback-ready' else
                        u.stable_attributes(u.file_image(u.STATE)) ==
                        u.stable_attributes(record['originals'][str(u.STATE)])):
                    # unlink(session) / rename(old state) is visible, but its
                    # parent fsync has not run. The next recovery must repair it.
                    raise OSError('interrupted before deployment directory fsync')
            fsync(fd)

        with patch.object(u.os, 'fsync', side_effect=interrupted_sync):
            with self.assertRaisesRegex(OSError, 'before deployment directory fsync'):
                u.recover(apply=True, audit_path=None)
        self.assertEqual(u.load_record()['phase'], expected_phase)
        self.assertFalse(os.path.lexists(session))
        return u

    def test_rollback_reentry_syncs_skipped_targets_before_phase_publication(self):
        for destination in ('rollback-ready', 'rolled-back'):
            with self.subTest(destination=destination):
                u = self.rollback_reentry(destination)
                parents = {target.parent for target in u.TARGETS}
                identities = {(p.stat().st_dev, p.stat().st_ino): p for p in parents}
                synced, published = set(), []
                fsync, append, replace = u.os.fsync, u.append_record, u.replace
                originals = {p: u.file_image(p) for p in u.TARGETS if p not in (u.STATE, u.CODE / u.NEW_FILE)}

                def sync(fd):
                    fsync(fd)
                    observed = os.fstat(fd)
                    parent = identities.get((observed.st_dev, observed.st_ino))
                    if parent is not None:
                        synced.add(parent)

                def publication(record, candidate):
                    if candidate['phase'] != record['phase'] and candidate['phase'] in {'rollback-ready', 'rolled-back'}:
                        self.assertEqual(synced, parents, 'phase published before every deployment parent fsync')
                        published.append(candidate['phase'])
                        synced.clear()
                    append(record, candidate)

                def state_only(record, target, *args, **kwargs):
                    self.assertEqual(destination, 'rollback-ready', 'already restored state was replaced again')
                    self.assertEqual(target, u.STATE, 'already restored file was replaced again')
                    return replace(record, target, *args, **kwargs)

                with patch.object(u.os, 'fsync', side_effect=sync), \
                        patch.object(u, 'append_record', side_effect=publication), \
                        patch.object(u, 'replace', side_effect=state_only), \
                        patch.object(u.os, 'unlink', side_effect=AssertionError('already absent session/temp unlinked')):
                    u.recover(apply=True, audit_path=None)
                self.assertEqual(published, ['rollback-ready', 'rolled-back'] if destination == 'rollback-ready' else ['rolled-back'])
                self.assertEqual({p: u.file_image(p) for p in originals}, originals)
                self.recover_twice(u)

    def test_rollback_reentry_parent_sync_failure_prevents_phase_publication(self):
        for destination in ('rollback-ready', 'rolled-back'):
            for parent_index in range(4):  # base, isolation, models, runtime
                for after in (False, True):
                    with self.subTest(destination=destination, parent=parent_index, after=after):
                        u = self.rollback_reentry(destination)
                        parents = sorted({target.parent for target in u.TARGETS})
                        self.assertEqual(len(parents), 4)
                        identity = parents[parent_index].stat()
                        before, record = self.images(u), u.load_record()
                        fsync = u.os.fsync

                        def failed_sync(fd):
                            observed = os.fstat(fd)
                            if (observed.st_dev, observed.st_ino) == (identity.st_dev, identity.st_ino):
                                if after:
                                    fsync(fd)
                                raise OSError('supplemental deployment fsync failed')
                            fsync(fd)

                        with patch.object(u.os, 'fsync', side_effect=failed_sync), \
                                patch.object(u, 'append_record', side_effect=AssertionError('journal advanced before barrier')):
                            with self.assertRaisesRegex(OSError, 'supplemental deployment fsync failed'):
                                u.recover(apply=True, audit_path=None)
                        self.assertEqual(u.load_record(), record)
                        self.assertEqual(self.images(u), before)
                        self.recover_twice(u)

    def terminal_fixture(self, phase):
        if phase == 'committed':
            u, payloads, audit = self.fixture()
            u.apply_upgrade(payloads, audit)
        elif phase == 'rolled-back':
            u, _, _, _, _, _ = self.pending()
            u.recover(apply=True, audit_path=None)
        else:
            self.assertEqual(phase, 'aborted')
            u, _, _, _, _, _ = self.preparing(completed=1)
            u.recover(apply=True, audit_path=None)
        self.assertEqual(u.load_record()['phase'], phase)
        return u

    def test_terminal_recovery_confirms_directory_sync_after_verification(self):
        for phase in ('committed', 'rolled-back', 'aborted'):
            with self.subTest(phase=phase):
                u = self.terminal_fixture(phase)
                before = self.images(u)
                fsync, verify = u.os.fsync, u.verify_terminal
                events = []
                identity = u.TRANSACTION.stat()

                def verified(record):
                    verify(record)
                    events.append('verified')

                def sync(fd):
                    self.assertEqual(events, ['verified'], 'fsync before complete terminal verification')
                    observed = os.fstat(fd)
                    self.assertTrue(stat.S_ISDIR(observed.st_mode))
                    self.assertEqual((observed.st_dev, observed.st_ino), (identity.st_dev, identity.st_ino))
                    fsync(fd)
                    events.append('synced')

                with patch.object(u, 'verify_terminal', side_effect=verified), \
                        patch.object(u.os, 'fsync', side_effect=sync), \
                        patch.object(u, 'append_record', side_effect=AssertionError('terminal record appended')), \
                        patch.object(u, 'replace', side_effect=AssertionError('terminal deployment replaced')):
                    detail, written = u.recover(apply=True, audit_path=None)
                self.assertEqual(events, ['verified', 'synced'])
                self.assertTrue(written)  # persistence operation, no replacement
                self.assertIn('durability confirmed', detail)
                self.assertEqual(self.images(u), before)

    def test_terminal_recovery_sync_failure_does_not_report_success(self):
        for phase in ('committed', 'rolled-back', 'aborted'):
            for after in (False, True):
                with self.subTest(phase=phase, after=after):
                    u = self.terminal_fixture(phase)
                    before, fsync = self.images(u), u.os.fsync

                    def failed_sync(fd):
                        if after:
                            fsync(fd)
                        raise OSError('terminal directory fsync failed')

                    with patch.object(u.os, 'fsync', side_effect=failed_sync):
                        with self.assertRaisesRegex(OSError, 'terminal directory fsync failed'):
                            u.recover(apply=True, audit_path=None)
                    self.assertEqual(self.images(u), before)
                    self.recover_twice(u, phase)

    def test_terminal_dry_run_reports_visibility_without_durability_confirmation(self):
        for phase in ('committed', 'rolled-back', 'aborted'):
            with self.subTest(phase=phase):
                u = self.terminal_fixture(phase)
                before = self.images(u)
                with patch.object(u.os, 'fsync', side_effect=AssertionError('read-only fsync')), \
                        patch.object(u, 'append_record', side_effect=AssertionError('read-only journal append')), \
                        patch.object(u, 'replace', side_effect=AssertionError('read-only replacement')):
                    detail, written = u.recover(apply=False, audit_path=None)
                self.assertFalse(written)
                self.assertIn('visible terminal ' + phase, detail)
                self.assertIn('durability not confirmed', detail)
                self.assertNotIn('durability confirmed', detail)
                self.assertEqual(self.images(u), before)

    def test_terminal_recovery_rejects_unknown_content_before_directory_sync(self):
        for phase in ('committed', 'rolled-back', 'aborted'):
            with self.subTest(phase=phase):
                u = self.terminal_fixture(phase)
                target = u.CODE / u.OLD_FILES[0]
                target.chmod(0o600)
                target.write_bytes(b'unknown before terminal confirmation')
                target.chmod(0o444)
                self.refuses_without_writes(u, lambda: u.recover(apply=True, audit_path=None))

    def test_every_forward_fsync_failure_before_and_after(self):
        baseline, payloads, audit = self.fixture()
        fsync = os.fsync
        count = 0
        def count_sync(fd):
            nonlocal count
            count += 1
            return fsync(fd)
        with patch.object(baseline.os, 'fsync', side_effect=count_sync):
            baseline.apply_upgrade(payloads, audit)
        self.assertGreater(count, 50)
        self.fsync_forward_cases = count * 2
        for index in range(count):
            for after in (False, True):
                with self.subTest(fsync=index, after=after):
                    u, payloads, audit = self.fixture()
                    calls = 0
                    def injected(fd):
                        nonlocal calls
                        current = calls
                        calls += 1
                        if current == index and not after:
                            raise OSError('injected file/directory fsync failure')
                        fsync(fd)
                        if current == index and after:
                            raise OSError('injected post-fsync interruption')
                    with patch.object(u.os, 'fsync', side_effect=injected):
                        with self.assertRaises((OSError, u.Refusal)):
                            u.apply_upgrade(payloads, audit)
                    # A crash during transaction directory creation/initial
                    # publication has never authorized a deployment write.
                    if not u.RECORD.exists():
                        self.assertEqual(u.snapshot(), u.decoded(u.read_bytes(u.MANIFEST)))
                        self.assertEqual(u.decoded(u.read_bytes(u.STATE)), u.READY)
                        if u.TRANSACTION.exists():
                            self.assertFalse(u.recover(apply=True, audit_path=u.test_audit_path)[1])
                        continue
                    phase = u.load_record()['phase']
                    u.recover(apply=True, audit_path=u.test_audit_path)
                    expected = 'committed' if phase == 'committed' else (
                        'aborted' if phase == 'preparing' else 'rolled-back')
                    self.assertEqual(u.load_record()['phase'], expected)
                    before = self.images(u)
                    self.assertTrue(u.recover(apply=True, audit_path=u.test_audit_path)[1])
                    self.assertEqual(self.images(u), before)

    def test_every_rollback_fsync_failure_before_and_after(self):
        baseline, _, _, _, _, _ = self.pending()
        fsync = os.fsync
        count = 0
        def count_sync(fd):
            nonlocal count
            count += 1
            fsync(fd)
        with patch.object(baseline.os, 'fsync', side_effect=count_sync):
            baseline.recover(apply=True, audit_path=None)
        self.assertGreater(count, 20)
        self.fsync_rollback_cases = count * 2
        for index in range(count):
            for after in (False, True):
                with self.subTest(fsync=index, after=after):
                    u, _, _, _, _, _ = self.pending()
                    calls = 0
                    def injected(fd):
                        nonlocal calls
                        current = calls
                        calls += 1
                        if current == index and not after:
                            raise OSError('injected rollback fsync failure')
                        fsync(fd)
                        if current == index and after:
                            raise OSError('injected rollback post-fsync failure')
                    with patch.object(u.os, 'fsync', side_effect=injected):
                        with self.assertRaises(OSError):
                            u.recover(apply=True, audit_path=None)
                    self.recover_twice(u)

    def test_plain_validator_reads_do_not_destroy_ownership_proof(self):
        u, payloads, audit = self.fixture()
        validate = u.validate_layout.side_effect
        def reading_validator(*args, **kwargs):
            validate(*args, **kwargs)
            # Model layout.validate()'s normal read() calls. Force an observable
            # access-time advance without touching mtime/content/identity.
            for path in u.TARGETS:
                if path.exists():
                    before = path.stat()
                    os.utime(path, ns=(before.st_atime_ns + 1_000_000_000, before.st_mtime_ns))
        with patch.object(u, 'validate_layout', side_effect=reading_validator):
            u.apply_upgrade(payloads, audit)
            u.recover(apply=False, audit_path=None)
        # Atime is explicitly observational; ownership/content/security remain exact.

    def test_rolled_back_and_aborted_terminals_recheck_deployment(self):
        for final in ('rolled-back', 'aborted'):
            with self.subTest(final=final):
                if final == 'rolled-back':
                    u, _, _, _, _, _ = self.pending()
                    u.recover(apply=True, audit_path=None)
                else:
                    u, _, audit = self.fixture()
                    raw, state, old, new = u.preflight(audit)
                    with patch.object(u, 'write_exclusive', side_effect=OSError('backup failure')):
                        with self.assertRaises(OSError):
                            u.prepare(audit, raw, state, new)
                    u.recover(apply=True, audit_path=None)
                target = u.CODE / u.OLD_FILES[-1]
                target.chmod(0o600)
                target.write_bytes(b'unknown after terminal')
                target.chmod(0o444)
                before = self.images(u)
                with self.assertRaises(u.Refusal):
                    u.recover(apply=True, audit_path=None)
                self.assertEqual(self.images(u), before)

    def test_owner_group_mode_xattr_and_mtime_changes_refuse_all_writes(self):
        for attribute in ('mode', 'mtime', 'xattr', 'owner', 'group'):
            with self.subTest(attribute=attribute):
                u, _, _, _, _, _ = self.pending()
                target = u.CODE / u.OLD_FILES[-1]
                if attribute == 'mode':
                    target.chmod(0o644)
                elif attribute == 'mtime':
                    st = target.stat()
                    os.utime(target, ns=(st.st_atime_ns, st.st_mtime_ns + 1))
                elif attribute == 'xattr':
                    target.chmod(0o644)
                    os.setxattr(target, 'user.administrator', b'unknown')
                    target.chmod(0o444)
                before = self.images(u)
                image = u.file_image
                def altered(path):
                    value = image(path)
                    if path == target and attribute in ('owner', 'group'):
                        value['uid' if attribute == 'owner' else 'gid'] += 1
                    return value
                with patch.object(u, 'file_image', side_effect=altered):
                    with self.assertRaises(u.Refusal):
                        u.recover(apply=True, audit_path=None)
                self.assertEqual(self.images(u), before)

    def test_no_maintenance_attestation_fails_before_process_scan(self):
        u, _, _ = self.fixture()
        # Exercise the real boundary directly, not quiescent()'s fixture stub.
        u.MAINTENANCE = None
        with self.assertRaisesRegex(u.Refusal, 'attestation missing'):
            u.maintenance_check()

    def test_symlinks_hardlinks_and_acl_refuse_before_any_other_write(self):
        import struct
        for kind in ('symlink', 'hardlink', 'acl'):
            with self.subTest(kind=kind):
                u, _, _, _, _, _ = self.pending()
                target = u.CODE / u.OLD_FILES[-1]
                outside = u.BASE.parent / 'administrator-file'
                outside.write_bytes(b'never touch administrator data')
                outside.chmod(0o444)
                if kind == 'symlink':
                    target.unlink()
                    target.symlink_to(outside)
                elif kind == 'hardlink':
                    target.unlink()
                    os.link(outside, target)
                else:
                    entries = [(1, 4, 0xffffffff), (2, 4, os.getuid()), (4, 4, 0xffffffff),
                               (16, 4, 0xffffffff), (32, 4, 0xffffffff)]
                    acl = struct.pack('<I', 2) + b''.join(struct.pack('<HHI', *entry) for entry in entries)
                    target.chmod(0o644)
                    os.setxattr(target, 'system.posix_acl_access', acl)
                paths = [p for p in (*u.TARGETS, *u.TEMPS.values(), *u.TRANSACTION.iterdir()) if p != target]
                before = {str(p): u.file_image(p) if p.exists() else None for p in paths}
                outside_before = outside.lstat()
                with self.assertRaises(u.Refusal):
                    u.recover(apply=True, audit_path=None)
                self.assertEqual({str(p): u.file_image(p) if p.exists() else None for p in paths}, before)
                self.assertEqual(outside.lstat(), outside_before)

    def test_journal_gap_or_unknown_evidence_is_never_cleaned(self):
        for mutation in ('gap', 'unknown'):
            with self.subTest(mutation=mutation):
                u, _, _, _, _, _ = self.pending()
                if mutation == 'gap':
                    u.journal_path(1).unlink()  # fixture simulates corrupted history
                else:
                    (u.TRANSACTION / '.transaction.tmp').write_bytes(b'unknown user data')
                before = self.images(u)
                with self.assertRaises(u.Refusal):
                    u.recover(apply=True, audit_path=None)
                self.assertEqual(self.images(u), before)


if __name__ == '__main__':
    unittest.main()
