"""Broker RPC ordering tests with explicit kernel/privilege test doubles."""
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import Mock, patch

from agent_task_platform.isolation import broker
from agent_task_platform.isolation.protocol import IsolationError
from agent_task_platform.domain.types import content_hash

KEY = 'a' * 64
DIGEST = 'b' * 64


class BrokerOrderingTests(unittest.TestCase):
    def connection(self):
        conn = Mock()
        conn.getsockopt.return_value = struct.pack('3i', 123, 997, 989)
        return conn

    def request(self):
        return dict(op='open', run=KEY, deadline_at_us=time.time_ns() // 1000 + 10000000, digest=DIGEST)

    def test_duplicate_start_does_not_launch_twice(self):
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            request = self.request()
            group = Mock()
            group.drain.return_value = dict(procs=[], populated=0)
            with patch.object(broker.layout, 'validate', return_value=DIGEST), patch.object(broker.layout, 'probes'), \
                 patch.object(broker, 'receive', side_effect=[request, request]), patch.object(broker, 'send'), \
                 patch.object(broker, 'Cgroup', return_value=group), \
                 patch.object(broker, 'launch', return_value=(Mock(pid=123), Mock())) as launch:
                with self.assertRaisesRegex(IsolationError, 'RUN_BINDING'):
                    broker.session(self.connection())
                self.assertEqual(launch.call_count, 1)
                self.assertEqual(broker.saved(KEY)['state'], 'drained')

    def test_reopening_journal_only_cleans_never_replays_agent(self):
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            request = self.request()
            broker.persist(KEY, dict(run=KEY, digest=DIGEST, deadline_at_us=request['deadline_at_us'], state='running'))
            group = Mock()
            group.drain.return_value = dict(procs=[], populated=0)
            group.path.exists.return_value = True
            group.empty.return_value = True
            with patch.object(broker.layout, 'validate', return_value=DIGEST), patch.object(broker.layout, 'probes'), \
                 patch.object(broker, 'receive', side_effect=[request, EOFError()]), patch.object(broker, 'send') as send, \
                 patch.object(broker, 'Cgroup', return_value=group), patch.object(broker, 'launch') as launch:
                broker.session(self.connection())
                launch.assert_not_called()
                self.assertEqual(send.call_args.args[1]['state'], 'drained')

    def test_selftest_refuses_launch_before_journal_or_process(self):
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            with patch.object(broker.layout, 'validate', return_value=DIGEST), \
                 patch.object(broker.layout, 'probes', side_effect=IsolationError('ACCESS_PROBE_FAILED')), \
                 patch.object(broker, 'receive', return_value=self.request()), patch.object(broker, 'launch') as launch:
                with self.assertRaisesRegex(IsolationError, 'PROBE_FAILED'):
                    broker.session(self.connection())
                launch.assert_not_called()
                self.assertEqual(list(Path(root).iterdir()), [])

    def test_kernel_peer_uid_must_be_control(self):
        conn = self.connection()
        conn.getsockopt.return_value = struct.pack('3i', 123, 995, 988)
        with self.assertRaisesRegex(IsolationError, 'PEER_REJECTED'):
            broker.session(conn)

    def test_arbitrary_exec_and_database_operations_rejected(self):
        for op in ('exec', 'sql', 'read_file', 'setuid', 'tool', 'set_budget'):
            with self.subTest(op=op), patch.object(broker.layout, 'validate', return_value=DIGEST), \
                 patch.object(broker, 'receive', return_value=dict(op=op)), patch.object(broker, 'launch') as launch:
                with self.assertRaisesRegex(IsolationError, 'OPERATION_REJECTED'):
                    broker.session(self.connection())
                launch.assert_not_called()

    def test_expired_new_run_never_creates_or_launches(self):
        request = dict(self.request(), deadline_at_us=1)
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            with patch.object(broker.layout, 'validate', return_value=DIGEST), patch.object(broker.layout, 'probes'), \
                 patch.object(broker, 'receive', return_value=request), patch.object(broker, 'launch') as launch:
                with self.assertRaisesRegex(IsolationError, 'DEADLINE'):
                    broker.session(self.connection())
                launch.assert_not_called()
                self.assertEqual(list(Path(root).iterdir()), [])

    def test_monotonic_watchdog_cannot_be_extended_by_wall_clock(self):
        request = dict(self.request(), deadline_at_us=1010000000)
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            group = Mock()
            group.drain.return_value = dict(procs=[], populated=0)
            group.path.exists.return_value = True
            group.empty.return_value = True
            with patch.object(broker.layout, 'validate', return_value=DIGEST), patch.object(broker.layout, 'probes'), \
                 patch.object(broker, 'receive', side_effect=[request, EOFError()]), patch.object(broker, 'send'), \
                 patch.object(broker, 'Cgroup', return_value=group), \
                 patch.object(broker, 'launch', return_value=(Mock(pid=123), Mock())), \
                 patch.object(broker.time, 'time_ns', return_value=1000000000000), \
                 patch.object(broker.time, 'monotonic_ns', side_effect=[100, 200, 10**18]):
                broker.session(self.connection())
            self.assertEqual(broker.saved(KEY)['state'], 'drained')
            group.drain.assert_called_once()

    def test_evaluator_result_schema_rejects_extra_data_and_wrong_binding(self):
        valid = dict(version='isolation-receipt-v1', run=KEY, report_hash=content_hash({}),
                     status='not_scored', evaluator_uid=994)
        variants = [dict(valid, debug='forbidden extra output'), dict(valid, run='c'*64),
                    dict(valid, report_hash='c'*64), dict(valid, evaluator_uid=995),
                    dict(valid, evaluator_uid=True), dict(valid, status='passed'), dict(valid, version='unknown')]
        for value in variants:
            with self.subTest(value=value), TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
                group = Mock()
                group.path.exists.return_value = True
                group.empty.return_value = True
                with patch.object(broker, 'Cgroup', return_value=group), patch.object(broker.layout, 'validate'), \
                     patch.object(broker.layout, 'probes'), patch.object(broker, 'launch', return_value=(Mock(), Mock())), \
                     patch.object(broker, 'receive', return_value=value), patch.object(broker, 'send'):
                    state = dict(run=KEY, state='drained')
                    with self.assertRaises(IsolationError):
                        broker.evaluate(state, {})
                    self.assertEqual(state['state'], 'drained')
                    self.assertIsNone(broker.saved(KEY))
                    group.drain.assert_called_once()

    def test_successful_evaluator_is_cleaned_and_result_is_idempotent(self):
        value = dict(version='isolation-receipt-v1', run=KEY, report_hash=content_hash({}),
                     status='not_scored', evaluator_uid=994)
        with TemporaryDirectory() as root, patch.object(broker.layout, 'JOURNAL', Path(root)):
            group = Mock()
            group.path.exists.return_value = True
            group.empty.return_value = True
            with patch.object(broker, 'Cgroup', return_value=group), patch.object(broker.layout, 'validate'), \
                 patch.object(broker.layout, 'probes'), patch.object(broker, 'launch', return_value=(Mock(), Mock())) as launch, \
                 patch.object(broker, 'receive', return_value=value), patch.object(broker, 'send'):
                state = dict(run=KEY, state='drained')
                self.assertEqual(broker.evaluate(state, {}), value)
                self.assertEqual(broker.evaluate(state, {}), value)
                launch.assert_called_once()
                self.assertTrue(broker.saved(KEY)['removed'])
                self.assertEqual(group.remove.call_count, 2)
