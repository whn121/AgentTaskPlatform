"""Final independent regressions: local fixtures, no real tool child or secret."""
import asyncio
from datetime import datetime, timezone
from email.utils import format_datetime
import json
import os
from pathlib import Path
import stat
import unittest
from unittest.mock import AsyncMock, patch

from agent_task_platform.domain.errors import InvalidState
from agent_task_platform.models.http import HTTPFailure, Response
from agent_task_platform.models.contracts import AdapterFailure
from agent_task_platform.diagnostics.collect import Collector, Source
from agent_task_platform.diagnostics.scope import source_scope, applicable
from agent_task_platform.tools.snapshots import SnapshotRepository
import test_product as product
import test_release as release
import test_provider as provider
import test_review_fixes as review


class HostRaceTests(unittest.IsolatedAsyncioTestCase):
    setUp = product.ProductTests.setUp

    async def test_close_during_start_joins_startup_and_never_reopens_admission(self):
        entered, release = asyncio.Event(), asyncio.Event()
        schedule = self.host._schedule
        async def held():
            entered.set()
            await release.wait()
            await schedule()
        with patch.object(self.host, '_schedule', held):
            start = asyncio.create_task(self.host.start())
            await asyncio.wait_for(entered.wait(), 2)
            close = asyncio.create_task(self.host.close())
            await asyncio.sleep(0)
            self.assertEqual(self.host._front_phase, 'STOPPING')
            self.assertFalse(close.done())
            release.set()
            with self.assertRaises(InvalidState):
                await asyncio.wait_for(start, 3)
            await asyncio.wait_for(close, 3)
        self.assertFalse(self.host.accepting)
        self.assertIsNone(self.host._dispatcher)
        self.assertEqual(self.host.db.close_status['state'], 'CLOSED')

    async def test_cancelled_start_waiter_keeps_startup_owned_for_close(self):
        entered, release = asyncio.Event(), asyncio.Event()
        schedule = self.host._schedule
        async def held():
            entered.set()
            await release.wait()
            await schedule()
        with patch.object(self.host, '_schedule', held):
            start = asyncio.create_task(self.host.start())
            await asyncio.wait_for(entered.wait(), 2)
            with self.assertRaises(InvalidState):
                await self.host.start()
            start.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await start
            self.assertEqual(len(self.host._front_requests), 1)
            close = asyncio.create_task(self.host.close())
            await asyncio.sleep(0)
            release.set()
            await asyncio.wait_for(close, 3)
        self.assertFalse(self.host.accepting)
        self.assertEqual(self.host.db.close_status['state'], 'CLOSED')


class StrictFramingTests(unittest.IsolatedAsyncioTestCase):
    wire = release.HTTPCompatibilityTests.wire

    async def test_http10_bounded_response_works_but_chunked_is_refused(self):
        response = await self.wire(b'HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\n{}')
        self.assertEqual(response.body, b'{}')
        with self.assertRaises(HTTPFailure):
            await self.wire(b'HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n')

    def test_cli_transport_failure_is_sanitized_and_nonzero(self):
        from agent_task_platform.product.__main__ import main
        with patch('agent_task_platform.product.__main__._main', side_effect=HTTPFailure('sensitive-source-body')):
            with self.assertRaises(SystemExit) as caught:
                main()
        self.assertEqual(str(caught.exception), 'operation failed: HTTPFailure')

    async def test_ambiguous_or_invalid_numeric_and_header_framing_rejected(self):
        for raw in (
            b'HTTP/1.1 200 OK\r\nContent-Length: +2\r\n\r\n{}',
            b'HTTP/1.1 200 OK\r\nContent-Length: 0_2\r\n\r\n{}',
            b'HTTP/1.1 200 OK\r\n Content-Length: 2\r\n\r\n{}',
            b'HTTP/1.1 200 OK\r\nContent-Length : 2\r\n\r\n{}',
            b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n+2\r\n{}\r\n0\r\n\r\n',
            b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0x2\r\n{}\r\n0\r\n\r\n',
            b'HTTP/1.1 0200 OK\r\nContent-Length: 2\r\n\r\n{}',
            b'HTTP/1.1 200 OK\nContent-Length: 2\r\n\r\n{}',
        ):
            with self.subTest(raw=raw), self.assertRaises(HTTPFailure):
                await self.wire(raw)


class RetryAfterTests(unittest.IsolatedAsyncioTestCase):
    setUp = provider.ProviderTests.setUp

    async def test_http_date_honored_and_invalid_header_refuses_retry(self):
        for header, delay, retry in (
            (format_datetime(datetime.fromtimestamp(1002, timezone.utc), usegmt=True), 2_000_000, True),
            ('unparseable', None, False),
            ('1, 2', None, False),
        ):
            self.transport.request.return_value = Response(429, {'retry-after': header}, b'')
            with patch('agent_task_platform.models.openai.time.time', return_value=1000.1):
                with self.assertRaises(AdapterFailure) as caught:
                    await self.adapter.complete(self.request, self.cancel)
            self.assertEqual(caught.exception.failure.retry_after_us, delay)
            self.assertEqual(caught.exception.failure.retryable, retry)


class LogIdentityTests(unittest.IsolatedAsyncioTestCase):
    async def collect(self, labels):
        transport = AsyncMock()
        transport.request.return_value = Response(200, {}, json.dumps(dict(status='success', data=dict(
            resultType='streams', result=[dict(stream=labels, values=[['10000000000','ERROR example']])]))).encode())
        return (await Collector(Source('loki','logs','https://example.invalid'), transport=transport).collect(
            'requested', 9_000_000, 11_000_000))['records'][0]

    async def test_conflicting_actual_labels_never_become_requested_service(self):
        row = await self.collect({'service':'one','service_name':'two','environment':'stage'})
        self.assertIsNone(row['service'])
        self.assertIsNone(source_scope(dict(row, service='requested'))['service'])
        self.assertEqual(row['labels']['service'], 'one')

    async def test_environment_instance_revision_from_source_remain_applicable(self):
        row = await self.collect(dict(service='actual', environment='stage', instance='i1', revision='r1'))
        incident = dict(service='actual', environment='stage', instance='i1', revision='r1',
                        time_window=[9_000_000,11_000_000], sources=['loki'])
        self.assertTrue(applicable(incident,row))
        self.assertFalse(applicable(dict(incident,environment='prod'),row))


class SnapshotBarrierTests(unittest.IsolatedAsyncioTestCase):
    setUp = product.ProductTests.setUp

    async def test_directory_barrier_failure_prevents_registration_and_retry_rechecks(self):
        # Use a separate project to force a new snapshot identity in the fixture.
        from runtime_bootstrap import preloop
        from agent_task_platform.persistence.database import Database
        from agent_task_platform.persistence.repositories import TaskRepository
        path = self.root/'barrier.db'
        db = preloop(Database)(path)
        self.addCleanup(db.close)
        TaskRepository(db).register_project('p2','p2')
        source = self.root/'barrier-source'
        (source/'observations').mkdir(parents=True)
        (source/'observations/a.jsonl').write_text('{"kind":"example"}\n')
        repo = SnapshotRepository(db)
        actual = os.fsync
        directories = []
        def fail(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                directories.append(fd)
                raise OSError('synthetic directory barrier failure')
            actual(fd)
        with patch('agent_task_platform.tools.snapshots.os.fsync', side_effect=fail):
            with self.assertRaises(OSError):
                repo.import_snapshot('one','p2',source,self.root/'barrier-store',
                    {'observations/a.jsonl':'experiment'},reviewed=True)
        with db.read() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM snapshots').fetchone()[0],0)
        with patch('agent_task_platform.tools.snapshots.os.fsync', wraps=actual) as sync:
            receipt=repo.import_snapshot('one','p2',source,self.root/'barrier-store',
                {'observations/a.jsonl':'experiment'},reviewed=True)
        self.assertGreaterEqual(sync.call_count,3)
        self.assertTrue(receipt.result['snapshot_id'])
        with db.read() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM snapshots').fetchone()[0],1)


class ComparisonInterfaceTests(unittest.TestCase):
    setUp = review.IndependentScoringTests.setUp

    def test_strategies_share_source_judge_and_never_invent_unknown_cost(self):
        from agent_task_platform.evaluation.comparison import score_record, STRATEGIES
        scores = []
        for strategy in STRATEGIES:
            record = dict(strategy=strategy, run_id='run-1', case_id='case-1',
                model_or_operator='synthetic', holdout=False, elapsed_ms=None,
                usage=dict(input_tokens=None, output_tokens=None), cost_nano_usd=None,
                provenance='local synthetic interface test')
            result = score_record(record, self.view, self.case)
            scores.append(result['score'])
            self.assertIsNone(result['cost_nano_usd'])
            self.assertFalse(result['provenance_verified'])
        self.assertTrue(all(score == scores[0] for score in scores))


class MaintenanceOwnershipTests(unittest.TestCase):
    def test_symlink_empty_target_is_never_removed_or_populated(self):
        from tempfile import TemporaryDirectory
        from agent_task_platform.product.maintenance import restore, backup
        from agent_task_platform.domain.errors import InvalidInput
        with TemporaryDirectory() as root:
            root = Path(root)
            actual = root/'unrelated'
            actual.mkdir()
            link = root/'link'
            link.symlink_to(actual, target_is_directory=True)
            with self.assertRaises(InvalidInput):
                restore(root/'not-present.zip',link)
            with self.assertRaises(InvalidInput):
                backup(link,root/'backup.zip')
            self.assertTrue(link.is_symlink())
            self.assertTrue(actual.is_dir())
            self.assertEqual(list(actual.iterdir()),[])
