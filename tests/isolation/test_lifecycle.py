"""State-machine/fault tests; these are NOT privileged OS isolation results."""
import json
import fcntl
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from agent_task_platform.isolation import broker
from agent_task_platform.isolation.cgroup import Cgroup
from agent_task_platform.isolation.protocol import IsolationError

KEY = 'a' * 64


class LifecycleTests(unittest.TestCase):
    def test_running_cannot_start_evaluator(self):
        with patch.object(broker, 'launch') as launch:
            with self.assertRaisesRegex(IsolationError, 'BEFORE_DRAIN'):
                broker.evaluate(dict(run=KEY, state='running'), {})
            launch.assert_not_called()

    def test_draining_cannot_start_evaluator(self):
        with patch.object(broker, 'launch') as launch:
            with self.assertRaises(IsolationError):
                broker.evaluate(dict(run=KEY, state='draining'), {})
            launch.assert_not_called()

    def test_forged_drained_state_still_checks_kernel(self):
        group = Mock()
        group.path.exists.return_value = True
        group.empty.return_value = False
        with patch.object(broker, 'Cgroup', return_value=group), patch.object(broker, 'launch') as launch:
            with self.assertRaises(IsolationError):
                broker.evaluate(dict(run=KEY, state='drained'), {})
            launch.assert_not_called()

    def test_missing_cgroup_is_not_empty_proof(self):
        group = Mock()
        group.path.exists.return_value = False
        with patch.object(broker, 'Cgroup', return_value=group), self.assertRaises(IsolationError):
            broker.confirm_empty(dict(run=KEY, state='drained'))

    def test_cleanup_failure_persists_draining(self):
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            state = dict(run=KEY, state='running')
            group = Mock()
            group.drain.side_effect = IsolationError('CGROUP_DRAINING')
            with patch.object(broker, 'Cgroup', return_value=group), self.assertRaises(IsolationError):
                broker.cleanup(state)
            self.assertEqual(broker.saved(KEY)['state'], 'draining')
            self.assertEqual(state['state'], 'draining')

    def test_cleanup_can_retry_after_failure_without_launch(self):
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            state = dict(run=KEY, state='draining')
            group = Mock()
            group.drain.return_value = dict(procs=[], populated=0)
            with patch.object(broker, 'Cgroup', return_value=group), patch.object(broker, 'launch') as launch:
                broker.cleanup(state)
                self.assertEqual(broker.saved(KEY)['state'], 'drained')
                launch.assert_not_called()

    def test_repeat_cleanup_checks_empty_without_kill(self):
        group = Mock()
        group.path.exists.return_value = True
        group.empty.return_value = True
        state = dict(run=KEY, state='drained')
        with patch.object(broker, 'Cgroup', return_value=group):
            self.assertIs(broker.cleanup(state), state)
            self.assertIs(broker.cleanup(state), state)
        group.drain.assert_not_called()
        self.assertEqual(group.empty.call_count, 2)

    def test_cgroup_requires_both_procs_and_populated(self):
        with TemporaryDirectory() as root:
            path = Path(root) / KEY
            path.mkdir()
            group = Cgroup(KEY, Path(root))
            with patch.object(group, 'validate'):
                for procs, populated, expected in (('', 0, True), ('123\n', 0, False), ('', 1, False), ('123\n', 1, False)):
                    (path / 'cgroup.procs').write_text(procs)
                    (path / 'cgroup.events').write_text(f'populated {populated}\nfrozen 0\n')
                    self.assertEqual(group.empty(), expected)

    def test_missing_cgroup_files_fail_closed(self):
        with TemporaryDirectory() as root:
            group = Cgroup(KEY, Path(root))
            with patch.object(group, 'validate'), self.assertRaises(FileNotFoundError):
                group.empty()

    def test_cgroup_descendants_cannot_hide_processes(self):
        with TemporaryDirectory() as root:
            path = Path(root) / KEY
            (path / 'child').mkdir(parents=True)
            group = Cgroup(KEY, Path(root))
            with patch.object(group, 'validate'), self.assertRaises(IsolationError):
                group.empty()

    def test_remove_refuses_populated_group(self):
        group = Cgroup(KEY)
        with patch.object(group, 'empty', return_value=False), patch('os.rmdir') as remove:
            with self.assertRaises(IsolationError):
                group.remove()
            remove.assert_not_called()

    def test_restart_drains_orphans_before_accepting_clients(self):
        with TemporaryDirectory() as root, patch.object(broker, 'CGROUP_ROOT', Path(root)), patch.object(broker.layout, 'JOURNAL', Path(root)):
            (Path(root) / KEY).mkdir()
            broker.persist(KEY, dict(run=KEY, state='running'))
            group = Mock()
            group.drain.return_value = dict(procs=[], populated=0)
            with patch.object(broker, 'Cgroup', return_value=group):
                broker.recover()
            self.assertEqual(broker.saved(KEY)['state'], 'drained')
            self.assertGreaterEqual(group.drain.call_count, 1)

    def test_restart_refuses_service_when_cleanup_fails(self):
        with TemporaryDirectory() as root, patch.object(broker, 'CGROUP_ROOT', Path(root)), patch.object(broker.layout, 'JOURNAL', Path(root)):
            (Path(root) / KEY).mkdir()
            group = Mock()
            group.drain.side_effect = IsolationError('CGROUP_DRAINING')
            with patch.object(broker, 'Cgroup', return_value=group), self.assertRaises(IsolationError):
                broker.recover()

    def test_repeated_score_is_bound_to_report(self):
        state = dict(run=KEY, state='scored', result=dict(report_hash='wrong'))
        with patch.object(broker, 'confirm_empty'), self.assertRaisesRegex(IsolationError, 'REPORT_CHANGED'):
            broker.evaluate(state, {})

    def test_preexec_gate_lock_blocks_empty_group_cleanup(self):
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            fd = broker.launch_lock(KEY)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaisesRegex(IsolationError, 'PREEXEC_GATE_DRAINING'):
                    broker.confirm_launch_ended(KEY, timeout=0)
            finally:
                os.close(fd)
            broker.confirm_launch_ended(KEY, timeout=0)

    def test_crash_recovery_checks_gate_locks_before_empty_groups(self):
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)), \
             patch.object(broker, 'CGROUP_ROOT', Path(root)):
            fd = broker.launch_lock(KEY)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                original = broker.confirm_launch_ended
                with patch.object(broker, 'confirm_launch_ended', side_effect=lambda key: original(key, timeout=0)), \
                     patch.object(broker, 'Cgroup') as group:
                    with self.assertRaises(IsolationError):
                        broker.recover()
                    group.assert_not_called()
            finally:
                os.close(fd)

    def test_restart_refuses_missing_previously_drained_group(self):
        with TemporaryDirectory() as root, patch.object(broker, 'CGROUP_ROOT', Path(root)), patch.object(broker.layout, 'JOURNAL', Path(root)):
            broker.persist(KEY, dict(run=KEY, state='drained'))
            group = Mock()
            group.path.exists.return_value = False
            with patch.object(broker, 'Cgroup', return_value=group), self.assertRaisesRegex(IsolationError, 'MISSING_CGROUP'):
                broker.recover()
