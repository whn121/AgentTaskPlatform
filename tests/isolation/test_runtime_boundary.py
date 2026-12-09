"""Managed Database/Session boundaries; simulated process edges only."""
import asyncio
import gc
import inspect
from pathlib import Path
import threading
from tempfile import TemporaryDirectory
import unittest
import warnings
from unittest.mock import patch, Mock, AsyncMock

from agent_task_platform.runtime.io import RepositoryIO, AdmissionStopped
from agent_task_platform.runtime.engine import Lifecycle
from agent_task_platform.persistence.database import Database, task_control
from agent_task_platform.persistence.repositories import TaskRepository
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.domain.errors import InvalidState, StorageUnavailable
from agent_task_platform.domain.types import TaskInput
from loop_support import LoopControl
from test_runtime import host_initialize
import test_runtime as fixture
import test_runtime_permissions as permissions
from test_runtime_m_fixes import until


class BoundaryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.c = LoopControl(self.tmp.name)
        self.io = RepositoryIO()
        self.io.prepare()

    async def asyncTearDown(self):
        await self.io.aclose()
        if self.c is not None:
            await self.c.close()
        self.tmp.cleanup()

    async def test_normal_engine_command_chain_still_completes(self):
        calls = []
        validate = self.c.engine.io._command_validator
        def checked(*args):
            try:
                return validate(*args)
            except BaseException as error:
                calls.append((args[-2], str(error)))
                raise
        with patch.object(self.c.engine.io, '_command_validator', side_effect=checked):
            result = await self.c.run()
        self.assertEqual(result.execution_status, 'completed', calls)

    async def attach(self):
        c = self.c
        await c.engine.start()
        async with c.engine.io.scope(c.task, 'p', issuer=c.engine._io_issuer):
            await c.engine.io.call(c.repo.attach, 'attach', c.task, 'p',
                expected_version=c.repo.tasks.get(c.task, 'p').version, profile=c.profile, counter=c.counter)

    def prepare_args(self):
        c = self.c
        return ('reserve', c.task, 'p'), dict(expected_version=c.repo.tasks.get(c.task, 'p').version,
            invocation_id='invocation', model_input=c.inputs[0], profile=c.profile, counter=c.counter)

    async def assert_refused(self):
        args, kwargs = self.prepare_args()
        calls = []
        self.c.db.fault_hook = lambda phase, cmd: calls.append((phase, cmd)) if phase == 'before_commit' else None
        with self.assertRaises(AdmissionStopped):
            await self.io.call(self.c.repo.prepare, *args, **kwargs)
        self.assertEqual(calls, [])
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM attempts'), 0)
        self.assertFalse(self.c.db._command_leases)

    async def test_independent_io_cannot_prepare_managed_database_even_in_ready(self):
        await self.attach()
        await self.assert_refused()

    async def test_stopping_prevents_independent_prepare_and_other_business_writes(self):
        await self.attach()
        self.c.engine.state = Lifecycle.STOPPING
        await self.assert_refused()
        with self.assertRaises(AdmissionStopped):
            await self.io.call(self.c.repo.stop, 'forged-stop', self.c.task, 'p', error_code='BAD')
        self.assertEqual(self.c.repo.tasks.get(self.c.task, 'p').execution_status, 'running')

    async def test_unknown_prevents_independent_business_and_retains_database_owner(self):
        await self.attach()
        io = self.c.engine.io
        async with io.scope(self.c.task, 'p', issuer=self.c.engine._io_issuer):
            with patch.object(io._pool, 'submit', side_effect=RuntimeError('partial submit UNKNOWN')):
                with self.assertRaisesRegex(RuntimeError, 'partial submit'):
                    await io.call(self.c.repo.snapshot, self.c.task, 'p')
        await self.assert_refused()
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
                await self.c.engine.shutdown()
            self.assertIs(self.c.db._runtime_engine, self.c.engine)
        # Physical fixture disposal only. Keep production UNKNOWN/Engine owner.
        io._pool.shutdown(wait=False)
        await until(lambda: all(not t.is_alive() for t in io._pool._threads))
        self.c.db.close()
        self.c = None

    async def test_external_cancel_is_allowed_but_kind_string_and_decorator_are_not_authority(self):
        await self.attach()
        self.c.engine.state = Lifecycle.STOPPING
        result = await self.io.call(self.c.repo.tasks.request_cancel, 'cancel', self.c.task, 'p')
        self.assertTrue(result.result['cancel_requested'])
        def attack(conn):
            conn.execute('DELETE FROM attempts')
            return {}
        with self.assertRaises(AdmissionStopped):
            await self.io.call(self.c.db.command, 'forged', 'request_cancel', {}, attack)
        @task_control('request_cancel')
        def forged(repository):
            return repository.db.command('forged-wrapper', 'request_cancel', {}, attack)
        with self.assertRaises(AdmissionStopped):
            await self.io.call(forged, self.c.repo.tasks)

    async def test_external_admission_stops_but_cancel_remains_available(self):
        await self.attach()
        self.c.engine.state = Lifecycle.STOPPING
        with self.assertRaises(AdmissionStopped):
            await self.io.call(self.c.repo.tasks.submit, 'late', TaskInput('p', 'late', 'late'))
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM tasks'), 1)
        await self.io.call(self.c.repo.tasks.request_cancel, 'cancel', self.c.task, 'p')

    async def test_truly_independent_database_and_io_keep_general_commands(self):
        with TemporaryDirectory() as root:
            db = host_initialize(self, lambda: Database(Path(root) / 'standalone.db'))
            try:
                result = await self.io.call(db.command, 'general', 'general', {}, lambda conn: {'value': 9})
                self.assertEqual(result.result, {'value': 9})
            finally:
                db.close()

    async def test_writer_lease_prevents_bind_release_and_close_during_command(self):
        await self.attach()
        entered, release = threading.Event(), threading.Event()
        self.c.db.fault_hook = lambda phase, cmd: (entered.set(), release.wait(4)) if phase == 'before_begin' else None
        async def submit():
            async with self.c.engine.io.scope(self.c.task, 'p', issuer=self.c.engine._io_issuer):
                args, kwargs = self.prepare_args()
                return await self.c.engine.io.call(self.c.repo.prepare, *args, **kwargs)
        task = asyncio.create_task(submit())
        await until(entered.is_set)
        try:
            with self.assertRaisesRegex(InvalidState, 'still owned'):
                self.c.db.release_engine(self.c.engine)
            with self.assertRaises(StorageUnavailable):
                self.c.db.close()
            with self.assertRaises(InvalidState):
                self.c.db.bind_engine(object())
        finally:
            release.set()
        self.assertIn('attempt_id', (await task).result)
        self.assertFalse(self.c.db._command_leases)

    async def test_writer_rechecks_stopping_after_command_was_queued(self):
        await self.attach()
        entered, release = threading.Event(), threading.Event()
        closing, finish_close = asyncio.Event(), asyncio.Event()
        def fault(phase, cmd):
            if phase == 'before_begin':
                entered.set()
                self.assertTrue(release.wait(4))
        self.c.db.fault_hook = fault
        async def submit():
            async with self.c.engine.io.scope(self.c.task, 'p', issuer=self.c.engine._io_issuer):
                args, kwargs = self.prepare_args()
                return await self.c.engine.io.call(self.c.repo.prepare, *args, **kwargs)
        async def adapter_close():
            closing.set()
            await finish_close.wait()
        operation = asyncio.create_task(submit())
        await until(entered.is_set)
        with patch.object(self.c.gateway.adapter, 'aclose', adapter_close, create=True):
            shutdown = asyncio.create_task(self.c.engine.shutdown())
            try:
                await asyncio.wait_for(closing.wait(), 2)
                self.assertEqual(self.c.engine.state, Lifecycle.STOPPING)
                release.set()
                with self.assertRaises(AdmissionStopped):
                    await operation
                self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM attempts'), 0)
            finally:
                release.set()
                finish_close.set()
                await shutdown

    async def test_all_fixed_external_controls_work_before_stop(self):
        await self.attach()
        tasks = self.c.repo.tasks
        await self.io.call(tasks.register_project, 'register-other', 'other-project')
        result = await self.io.call(tasks.submit, 'external-task', TaskInput('p', 'outside', 'outside'))
        await self.io.call(tasks.claim_waiting, 'external-claim')
        self.assertEqual(tasks.get(result.result['task_id'], 'p').execution_status, 'running')
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM runtime_configs'), 1)

    async def test_independent_queued_command_cannot_bind_into_engine_midflight(self):
        with TemporaryDirectory() as root:
            db = host_initialize(self, lambda: Database(Path(root) / 'bind.db'))
            entered, release = threading.Event(), threading.Event()
            def work(conn):
                entered.set()
                self.assertTrue(release.wait(4))
                return {}
            task = asyncio.create_task(self.io.call(db.command, 'work', 'general', {}, work))
            await until(entered.is_set)
            try:
                with self.assertRaises(InvalidState):
                    db.bind_engine(object())
            finally:
                release.set()
                await task
            try:
                owner = object()
                binding = db.bind_engine(owner)
                db.release_engine(owner, binding=binding)
            finally:
                db.close()
            with self.assertRaises(InvalidState):
                db.bind_engine(object())

    async def test_engine_identity_alone_cannot_release_managed_database(self):
        await self.attach()
        with self.assertRaisesRegex(InvalidState, 'requires its Engine binding'):
            self.c.db.release_engine(self.c.engine)
        self.assertIs(self.c.db._runtime_engine, self.c.engine)
        await self.assert_refused()

    async def test_returned_writer_future_expiry_releases_lease_without_effect(self):
        with TemporaryDirectory() as root:
            db = host_initialize(self, lambda: Database(Path(root) / 'expiry.db'))
            entered, release, queued = threading.Event(), threading.Event(), threading.Event()
            effects = []
            def work(conn):
                entered.set()
                self.assertTrue(release.wait(4))
                return {}
            def expired(conn):
                effects.append('ran')
                return {}
            submit = db._writer.submit
            def tracked(*args, **kwargs):
                future = submit(*args, **kwargs)
                if kwargs.get('timeout') == .01:
                    queued.set()
                return future
            first = asyncio.create_task(self.io.call(db.command, 'first', 'test', {}, work))
            await until(entered.is_set)
            second = None
            try:
                with patch.object(db._writer, 'submit', side_effect=tracked):
                    second = asyncio.create_task(self.io.call(db.command, 'expired', 'test', {}, expired, timeout=.01))
                    await until(queued.is_set)
                    await asyncio.sleep(.03)
                    release.set()
                    await first
                    with self.assertRaisesRegex(StorageUnavailable, 'expired'):
                        await second
                self.assertEqual(effects, [])
                self.assertFalse(db._command_leases)
                owner = object()
                binding = db.bind_engine(owner)
                db.release_engine(owner, binding=binding)
            finally:
                release.set()
                await asyncio.gather(first, *([second] if second else []), return_exceptions=True)
                db.close()

    async def test_cross_engine_authority_cannot_target_another_database(self):
        await self.attach()
        with TemporaryDirectory() as root:
            other = LoopControl(root)
            await other.engine.start()
            try:
                # The managed facade rejects even before its executor submit.
                async with self.c.engine.io.scope(self.c.task, 'p', issuer=self.c.engine._io_issuer):
                    with self.assertRaises(AdmissionStopped):
                        await self.c.engine.io.call(other.repo.stop, 'wrong', other.task, 'p', error_code='BAD')
                # The immutable writer authority also checks its Database,
                # independently of the earlier facade method whitelist.
                from agent_task_platform.runtime.io import _CallAuthority
                async with self.c.engine.io.scope(self.c.task, 'p', issuer=self.c.engine._io_issuer):
                    access = self.c.engine.io._owner()
                    def work():
                        from agent_task_platform.persistence.database import command_admission
                        authority = _CallAuthority(self.c.engine.io, access, self.c.repo.stop,
                            ('stop', self.c.task, 'p'), {'error_code': 'BAD'})
                        token = command_admission.set(authority)
                        try:
                            return other.repo.stop('wrong-db', other.task, 'p', error_code='BAD')
                        finally:
                            command_admission.reset(token)
                    with self.assertRaises(AdmissionStopped):
                        await self.io.call(work)
                self.assertEqual(other.repo.tasks.get(other.task, 'p').execution_status, 'running')
            finally:
                await other.close()

    async def test_managed_permit_cannot_be_consumed_by_independent_io(self):
        await self.attach()
        c, io = self.c, self.c.engine.io
        async with io.scope(c.task, 'p', issuer=c.engine._io_issuer):
            args, kwargs = self.prepare_args()
            attempt = (await io.call(c.repo.prepare, *args, **kwargs)).result['attempt_id']
            await io.call(c.repo.budget.authorize_dispatch, 'dispatch', attempt, 'p')
            c.engine.state = Lifecycle.STOPPING
            with self.assertRaises(AdmissionStopped):
                await self.io.call(c.repo.budget.consume_dispatch_permit, attempt, 'p')
            self.assertIn(attempt, c.repo.budget._permits)

    async def test_writer_rejects_authority_reused_for_another_task_or_project(self):
        await self.attach()
        c, io = self.c, self.c.engine.io
        other = c.repo.tasks.submit('another-task', TaskInput('p', 'other', 'other')).result['task_id']
        from agent_task_platform.runtime.io import _CallAuthority
        from agent_task_platform.persistence.database import command_admission
        async with io.scope(c.task, 'p', issuer=c.engine._io_issuer):
            access = io._owner()
            def work(task, project):
                authority = _CallAuthority(io, access, c.repo.stop,
                    ('stop', c.task, 'p'), {'error_code': 'BAD'})
                token = command_admission.set(authority)
                try:
                    return c.repo.stop('wrong-target', task, project, error_code='BAD')
                finally:
                    command_admission.reset(token)
            for task, project in ((other, 'p'), (c.task, 'foreign-project')):
                with self.assertRaises(AdmissionStopped):
                    await self.io.call(work, task, project)
        self.assertEqual(c.repo.tasks.get(other, 'p').execution_status, 'running')
        self.assertEqual(c.repo.tasks.get(c.task, 'p').execution_status, 'running')
        self.assertEqual(c.scalar("SELECT COUNT(*) FROM command_results WHERE command_id='wrong-target'"), 0)

    async def test_owned_task_cancel_before_first_step_closes_inner_without_running_finally(self):
        io = self.c.engine.io
        calls = []
        async def child():
            try:
                calls.append('started')
            finally:
                calls.append('finally')
        coroutine = child()
        with warnings.catch_warnings(record=True) as captured:
            warnings.simplefilter('always')
            async with io.scope(self.c.task, 'p', issuer=self.c.engine._io_issuer):
                task = io.owned_task(coroutine)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            await asyncio.sleep(0)
            gc.collect()
        self.assertEqual(inspect.getcoroutinestate(coroutine), inspect.CORO_CLOSED)
        self.assertEqual(calls, [])
        self.assertFalse(any('never awaited' in str(w.message) for w in captured))
        self.assertFalse(io._operations)


class ManagedSessionTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixture.RuntimeIsolationTests.asyncSetUp
    control = permissions.EvaluationTests.control
    double = fixture.RuntimeIsolationTests.double

    async def prepared(self):
        c = self.control()
        adapter = self.double(c)
        await c.run()
        return c, adapter

    async def test_managed_compatibility_and_raw_io_reject_missing_or_foreign_admission(self):
        c, adapter = await self.prepared()
        from agent_task_platform.isolation.protocol import IsolationError
        for operation in (lambda: adapter.session.evaluate({}), lambda: adapter.evaluate({}),
                          lambda: adapter.begin(c.task, 'p', c.repo.tasks.get(c.task, 'p').deadline_at_us,
                                                fixture.POLICY),
                          lambda: adapter.session.exchange({'op': 'complete'}),
                          lambda: adapter.session._io.call(adapter.test_broker.evaluate, {}),
                          lambda: adapter.session.evaluate({}, admission=lambda: None)):
            with self.assertRaises((IsolationError, AdmissionStopped)):
                await operation()
        adapter.test_broker.evaluate.assert_not_called()
        self.assertEqual(adapter.test_broker.open.call_count, 1)

    async def test_stopping_compatibility_does_not_start_evaluator(self):
        c, adapter = await self.prepared()
        c.engine.state = Lifecycle.STOPPING
        from agent_task_platform.isolation.protocol import IsolationError
        with self.assertRaises(IsolationError):
            await adapter.evaluate({})
        adapter.test_broker.evaluate.assert_not_called()

    async def test_unknown_compatibility_cannot_start_begin_or_evaluation(self):
        c, adapter = await self.prepared()
        io = c.engine.io
        async with io.scope(c.task, 'p', issuer=c.engine._io_issuer):
            with patch.object(io._pool, 'submit', side_effect=RuntimeError('partial submit UNKNOWN')):
                with self.assertRaises(RuntimeError):
                    await io.call(c.repo.snapshot, c.task, 'p')
        from agent_task_platform.isolation.protocol import IsolationError
        for operation in (lambda: adapter.evaluate({}), lambda: adapter.session.evaluate({}),
                          lambda: adapter.begin(c.task, 'p', c.repo.tasks.get(c.task, 'p').deadline_at_us,
                                                fixture.POLICY)):
            with self.assertRaises((IsolationError, AdmissionStopped)):
                await operation()
        adapter.test_broker.evaluate.assert_not_called()
        self.assertEqual(adapter.test_broker.open.call_count, 1)
        with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
            await c.engine.shutdown()
        self.assertIs(c.db._runtime_engine, c.engine)
        self.expected_unknown = c.engine

    async def test_two_engines_cannot_share_session_even_after_close(self):
        c, adapter = await self.prepared()
        from agent_task_platform.isolation.protocol import IsolationError
        from agent_task_platform.runtime.engine import RuntimeEngine
        from agent_task_platform.models.gateway import ModelGateway
        with TemporaryDirectory() as root:
            other = LoopControl(root)
            try:
                await other.engine.shutdown()
                gateway = ModelGateway(other.repo.budget, adapter, other.profile, other.counter, other.clock)
                with self.assertRaises(IsolationError):
                    RuntimeEngine(other.repo, gateway)
                self.assertIsNone(other.db._runtime_engine)  # Failed constructor rolls back only its reservation.
                self.assertIs(adapter.session._manager, c.engine)
            finally:
                await other.close()
        with self.assertRaises(IsolationError):
            adapter.session.bind_engine(object())
        await c.engine.shutdown()
        with self.assertRaises(IsolationError):
            adapter.session.bind_engine(object())

    async def test_engine_admission_still_runs_and_is_shared(self):
        c, adapter = await self.prepared()
        first, second = await asyncio.gather(c.engine.evaluate_isolated(c.task, 'p'),
                                            c.engine.evaluate_isolated(c.task, 'p'))
        self.assertEqual(first, second)
        adapter.test_broker.evaluate.assert_called_once()

    async def test_managed_engine_uses_real_adapter_exchange_with_single_use_grant(self):
        from dataclasses import asdict
        from agent_task_platform.isolation.adapter import IsolatedFakeModelAdapter
        from agent_task_platform.isolation.protocol import receive, send
        c = self.control()
        adapter = self.double(c)
        requests = []
        async def complete(request, cancel):
            if not requests:
                self.assertEqual(receive(adapter.test_broker.agent)['op'], 'init')
            response = await c.fake.complete(request, cancel)
            send(adapter.test_broker.agent, dict(kind='response', attempt=request.attempt_id,
                                               response=asdict(response)))
            result = await IsolatedFakeModelAdapter.complete(adapter, request, cancel)
            packet = receive(adapter.test_broker.agent)
            self.assertEqual(packet['op'], 'complete')
            self.assertEqual(packet['request']['attempt_id'], request.attempt_id)
            requests.append(request.attempt_id)
            return result
        adapter.complete = complete
        self.assertEqual((await c.run()).execution_status, 'completed')
        self.assertEqual(len(requests), 3)
        self.assertEqual(len(set(requests)), 3)
