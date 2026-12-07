import asyncio
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from agent_task_platform.clock import SystemClock
from agent_task_platform.domain.types import BudgetLimits, canonical_json
from agent_task_platform.domain.errors import Conflict
from agent_task_platform.models.scripted import FakeStep, Fault
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.checkpoints import Checkpoint
from loop_support import LoopControl, PLAN, REPORT
from test_runtime_loop import wait_for


class LoopIntegrityTests(unittest.IsolatedAsyncioTestCase):
    async def test_each_checkpoint_and_round_trace_is_accountable(self):
        normalized = []
        for repeat in range(2):
            with TemporaryDirectory() as root:
                c = LoopControl(root)
                try:
                    await c.run()
                    with c.db.read() as conn:
                        for row in conn.execute('SELECT * FROM checkpoints WHERE payload_json IS NOT NULL'):
                            payload = json.loads(row['payload_json'])
                            if 'schema_version' not in payload:
                                continue
                            cp = Checkpoint(payload).payload
                            self.assertEqual(cp['revision'], row['revision'])
                            self.assertEqual(cp['call']['attempt_id'], row['active_attempt_id'])
                            self.assertTrue(conn.execute('SELECT 1 FROM command_results WHERE command_id=?',
                                                         (cp['origin_command_id'],)).fetchone())
                        for inv in conn.execute('SELECT * FROM runtime_invocations'):
                            events = conn.execute('SELECT event_type FROM events WHERE attempt_id=? ORDER BY seq', (inv['attempt_id'],)).fetchall()
                            self.assertEqual([r[0] for r in events], ['round_opened', 'attempt_reserved',
                                'attempt_dispatched', 'usage_reconciled', 'attempt_finished', 'decision_accepted'])
                            decision = conn.execute('SELECT * FROM runtime_decisions WHERE attempt_id=?', (inv['attempt_id'],)).fetchone()
                            result = conn.execute('SELECT * FROM runtime_results WHERE attempt_id=?', (inv['attempt_id'],)).fetchone()
                            self.assertEqual(decision['result_id'], result['result_id'])
                            self.assertEqual(decision['response_hash'], result['payload_hash'])
                            self.assertEqual(inv['context_version'], decision['context_version'])
                        events = [r[0] for r in conn.execute('SELECT event_type FROM events ORDER BY seq')]
                        balances = [tuple(r) for r in conn.execute('SELECT resource,settled_amount,outstanding_reserved FROM budget_balances ORDER BY resource')]
                        normalized.append((events, balances, c.scalar('SELECT rounds_used FROM tasks')))
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()
        self.assertEqual(normalized[0], normalized[1])

    async def test_whole_workflow_token_byte_and_cost_boundaries(self):
        with TemporaryDirectory() as root:
            c = LoopControl(root)
            first, second = c.inputs
            exact = dict(input_tokens=20, output_tokens=612,
                input_bytes=sum(len(canonical_json(r.payload()).encode()) for r in (first, second)),
                output_bytes=len(PLAN.encode()) + 4096,
                cost_nano_usd=c.profile.price.charge(10, 0, 100) + c.profile.price.upper_bound(10, 512))
            await c.close()
        for resource, boundary in exact.items():
            for delta in (-1, 0, 1):
                with self.subTest(resource=resource, delta=delta), TemporaryDirectory() as root:
                    c = LoopControl(root, budget=replace(BudgetLimits(), **{resource: boundary + delta}))
                    try:
                        result = await c.run()
                        self.assertEqual(result.execution_status, 'failed' if delta < 0 else 'completed')
                        self.assertEqual(len(c.fake.receipts), 1 if delta < 0 else 2)
                        self.assertEqual(c.repo.tasks.check_invariants(), [])
                    finally:
                        await c.close()

    async def test_cancel_before_attach_and_stopped_past_original_deadline(self):
        for cancel in (False, True):
            with self.subTest(cancel=cancel), TemporaryDirectory() as root:
                c = LoopControl(root)
                try:
                    if cancel:
                        c.repo.tasks.request_cancel('cancel-before-start', c.task, 'p')
                    c.clock.advance(180_000_000)
                    self.assertEqual((await c.run()).execution_status, 'cancelled' if cancel else 'timed_out')
                    self.assertEqual(len(c.fake.receipts), 0)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_clock_drift_stops_dispatch_and_monotonic_deadline_wins(self):
        for mode in ('rollback', 'forward-drift', 'monotonic-expiry'):
            with self.subTest(mode=mode), TemporaryDirectory() as root:
                c = None
                async def hook(name, task):
                    if name != 'before_prepare':
                        return
                    if mode == 'monotonic-expiry':
                        c.clock.advance(180_000_000)
                        c.clock.set_utc(c.clock.now().utc_us - 1_000_000)
                    else:
                        c.clock.set_utc(c.clock.now().utc_us + (-3_000_000 if mode == 'rollback' else 3_000_000))
                c = LoopControl(root, hook=hook)
                try:
                    self.assertEqual((await c.run()).execution_status, 'timed_out' if mode == 'monotonic-expiry' else 'failed')
                    self.assertEqual(len(c.fake.receipts), 0)
                    if mode != 'monotonic-expiry':
                        self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'CLOCK_UNTRUSTED')
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()

    async def test_wallclock_model_cancellation_is_supervised(self):
        for repeat in range(10):
            with self.subTest(repeat=repeat), TemporaryDirectory() as root:
                c = LoopControl(root, [FakeStep(Fault.TIMEOUT)], clock=SystemClock())
                try:
                    op = asyncio.create_task(c.run())
                    await wait_for(lambda: bool(c.fake.receipts))
                    start = c.clock.now().monotonic_us
                    c.repo.tasks.request_cancel('cancel', c.task, 'p')
                    self.assertEqual((await asyncio.wait_for(op, 5)).execution_status, 'cancelled')
                    self.assertLessEqual(c.clock.now().monotonic_us - start, 5_000_000)
                    self.assertFalse(c.fake.active_attempts)
                    self.assertEqual(c.repo.tasks.check_invariants(), [])
                finally:
                    await c.close()


class LoopMigrationTests(unittest.TestCase):
    def test_002_to_003_atomic_upgrade_and_foreign_key(self):
        for interrupt in (False, True):
            with self.subTest(interrupt=interrupt), TemporaryDirectory() as root:
                path = Path(root) / 'upgrade.db'
                with sqlite3.connect(path) as conn:
                    for version, filename in ((1, '001_control.sql'), (2, '002_runtime.sql')):
                        source = (Path('agent_task_platform/persistence/migrations') / filename).read_text()
                        conn.executescript(source)
                        conn.execute('INSERT INTO schema_version VALUES(?,?,?)', (version, hashlib.sha256(source.encode()).hexdigest(), 0))
                        conn.commit()
                def fault(phase, version):
                    if interrupt and phase == 'before_migration_commit' and version == '3':
                        raise RuntimeError('interrupted 003 migration')
                if interrupt:
                    with self.assertRaises(RuntimeError):
                        Database(path, fault_hook=fault)
                    with sqlite3.connect(path) as conn:
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM schema_version').fetchone()[0], 2)
                        self.assertIsNone(conn.execute("SELECT 1 FROM sqlite_master WHERE name='runtime_continuations'").fetchone())
                db = Database(path)
                try:
                    with db.read() as conn:
                        self.assertEqual([r[0] for r in conn.execute('SELECT version FROM schema_version ORDER BY version')], [1, 2, 3, 4, 5, 6, 7, 8])
                        self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(), [])
                        self.assertEqual(conn.execute('PRAGMA integrity_check').fetchone()[0], 'ok')
                    def bad(conn):
                        conn.execute("INSERT INTO runtime_continuations VALUES('i','missing',1,'missing','retry',0,'{}','x',0,'MODEL_RATE_LIMITED')")
                        return {}
                    with self.assertRaises(Conflict):
                        db.command('bad-fk', 'test_foreign_key', {}, bad)
                finally:
                    db.close()
