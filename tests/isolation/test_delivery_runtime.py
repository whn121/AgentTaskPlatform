"""Delivery safety gates: real threads/tasks and simulated broker/process edges."""
import asyncio
from dataclasses import asdict
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch

from agent_task_platform.domain.errors import StorageUnavailable, InvalidState
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.io import AdmissionStopped
import test_runtime_boundary as boundary
from test_runtime import host_initialize
from test_runtime_m_fixes import until


class WriterAdmissionTests(unittest.IsolatedAsyncioTestCase):
    setUp = boundary.BoundaryTests.setUp
    asyncTearDown = boundary.BoundaryTests.asyncTearDown

    async def test_zero_timeout_rejected_without_retaining_lease(self):
        with TemporaryDirectory() as root:
            db = host_initialize(self, lambda: Database(Path(root) / 'db'))
            with self.assertRaises(StorageUnavailable):
                await self.io.call(db.command, 'zero', 'test', {}, lambda conn: {}, timeout=0)
            owner = object()
            binding = db.bind_engine(owner)
            db.release_engine(owner, binding=binding)
            db.close()
            self.assertEqual(db.close_status['state'], 'CLOSED')

    async def test_full_queue_rejection_preserves_other_lease_and_can_close(self):
        with TemporaryDirectory() as root:
            db = host_initialize(self, lambda: Database(Path(root) / 'db'))
            entered, release = threading.Event(), threading.Event()
            def work(conn):
                entered.set()
                self.assertTrue(release.wait(4))
                return {}
            active = asyncio.create_task(self.io.call(db.command, 'active', 'test', {}, work))
            await until(entered.is_set)
            futures = [db._writer.submit(lambda conn, end: None) for _ in range(48)]
            try:
                with self.assertRaises(StorageUnavailable):
                    await self.io.call(db.command, 'full', 'test', {}, lambda conn: {})
                with self.assertRaises(StorageUnavailable):
                    db.close()
                self.assertEqual(len(db._command_leases), 1)
            finally:
                release.set()
                await active
            for future in futures:
                future.result(3)
            db.close()
            self.assertEqual(db.close_status['state'], 'CLOSED')

    async def test_unknown_submission_retains_lease_and_blocks_engine_closed(self):
        c = self.c
        with patch.object(c.db._writer, 'submit', side_effect=RuntimeError('unknown handoff')):
            with self.assertRaisesRegex(RuntimeError, 'unknown handoff'):
                await self.io.call(c.repo.tasks.request_cancel, 'cancel', c.task, 'p')
        with self.assertRaises(InvalidState):
            await c.engine.shutdown()
        self.assertIs(c.db._runtime_engine, c.engine)
        with self.assertRaises(StorageUnavailable):
            c.db.close()
        # No queued work in this injected fault. Dispose physical fixture only;
        # do not remove the production lease or overwrite Engine lifecycle.
        c.db._writer.close()
        os.close(c.db._fd)
        self.c = None

    async def test_writer_closed_rejection_does_not_retain_command(self):
        with TemporaryDirectory() as root:
            db = host_initialize(self, lambda: Database(Path(root) / 'db'))
            db._writer.close()
            with self.assertRaises(StorageUnavailable):
                await self.io.call(db.command, 'closed', 'test', {}, lambda conn: {})
            db.close()
            self.assertEqual(db.close_status['state'], 'CLOSED')

    async def test_writer_receipt_binds_rejection_to_one_command_and_lease(self):
        writer = self.c.db._writer
        for timeout in (0, float('nan'), float('inf'), True):
            lease = object()
            record = writer.submission('refused', lease)
            with self.assertRaises(StorageUnavailable):
                writer.submit(lambda conn, end: self.fail('rejected work ran'), timeout=timeout, submission=record)
            self.assertEqual(record.snapshot(), ('NOT_ACCEPTED', None))
            self.assertIs(record.lease, lease)
            self.assertEqual(record.command_id, 'refused')
            with self.assertRaises(StorageUnavailable):
                writer.submit(lambda conn, end: None, submission=record)

    async def test_accepted_command_remains_owned_until_real_completion(self):
        await boundary.BoundaryTests.test_writer_lease_prevents_bind_release_and_close_during_command(self)

    attach = boundary.BoundaryTests.attach
    prepare_args = boundary.BoundaryTests.prepare_args


class ExchangeTicketTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = boundary.ManagedSessionTests.asyncSetUp
    control = boundary.ManagedSessionTests.control
    double = boundary.ManagedSessionTests.double

    async def exercise(self, mode):
        from agent_task_platform.isolation.adapter import IsolatedFakeModelAdapter
        from agent_task_platform.isolation.protocol import receive, send
        c = self.control()
        adapter = self.double(c)
        requests, delayed = [], []
        gate = asyncio.Event()
        async def complete(request, cancel):
            if not requests:
                self.assertEqual(receive(adapter.test_broker.agent)['op'], 'init')
            packet = dict(op='complete', request=asdict(request))
            if mode == 'child':
                async def child():
                    await gate.wait()
                    with self.assertRaises(AdmissionStopped):
                        await adapter.session.exchange(packet)
                child_task = asyncio.create_task(child())
                gate.set()
                await child_task  # Parent waiting does not delegate authority.
            elif mode == 'expired':
                async def child():
                    await gate.wait()
                    with self.assertRaises(AdmissionStopped):
                        await adapter.session.exchange(packet)
                delayed.append(asyncio.create_task(child()))
            elif mode == 'identity':
                for field in ('task_id', 'project_id'):
                    wrong = dict(op='complete', request=dict(packet['request'], **{field: 'other'}))
                    with self.assertRaises(AdmissionStopped):
                        await adapter.session.exchange(wrong)
                with self.assertRaises(AdmissionStopped):
                    await adapter.session.exchange(dict(op='init', steps=[]))
            response = await c.fake.complete(request, cancel)
            send(adapter.test_broker.agent, dict(kind='response', attempt=request.attempt_id,
                                               response=asdict(response)))
            result = await IsolatedFakeModelAdapter.complete(adapter, request, cancel)
            self.assertEqual(receive(adapter.test_broker.agent)['request']['attempt_id'], request.attempt_id)
            with self.assertRaises(AdmissionStopped):
                await adapter.session.exchange(packet)
            requests.append(request.attempt_id)
            return result
        adapter.complete = complete
        try:
            self.assertEqual((await c.run()).execution_status, 'completed')
        finally:
            gate.set()
            await asyncio.gather(*delayed)
        self.assertEqual(len(requests), 3)

    async def test_inherited_child_cannot_consume_parent_ticket(self):
        await self.exercise('child')

    async def test_delayed_child_after_issuer_exit_cannot_consume_ticket(self):
        await self.exercise('expired')

    async def test_request_identity_ticket_kind_and_single_consumption(self):
        await self.exercise('identity')

    async def test_initializer_ticket_cannot_dispatch_model_or_delegate(self):
        from agent_task_platform.isolation.adapter import IsolatedFakeModelAdapter
        c = self.control()
        adapter = self.double(c)
        initialize = adapter.initialize
        async def guarded():
            with self.assertRaises(AdmissionStopped):
                await adapter.session.exchange(dict(op='complete', request={}))
            async def child():
                with self.assertRaises(AdmissionStopped):
                    await adapter.session.exchange(dict(op='init', steps=[]))
            await asyncio.create_task(child())
            await initialize()
        adapter.initialize = guarded
        self.assertEqual((await c.run()).execution_status, 'completed')

