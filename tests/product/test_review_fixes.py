"""Candidate review regressions: local files/SQLite, real tasks/threads; no OS child."""
import asyncio
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import AsyncMock, Mock, patch

from agent_task_platform.diagnostics.report import validate_roots
from agent_task_platform.diagnostics.scope import applicable, source_scope
from agent_task_platform.domain.errors import InvalidInput, InvalidState
from agent_task_platform.domain.types import TaskInput, canonical_json, content_hash
from agent_task_platform.evaluation.cases import CASES, generate, generate_hard, HARD_VARIANTS
from agent_task_platform.evaluation.reference import ReferencePolicy, ReferenceCounter
from agent_task_platform.evaluation.simulation import SimulatedTools
from agent_task_platform.product.config import ProductConfig, SnapshotConfig
from agent_task_platform.product.host import ProductHost
from agent_task_platform.runtime.decisions import DecisionError
from runtime_bootstrap import preloop

NOW = 1_800_000_000_000_000


def incident():
    return dict(version='incident-scope-v1', project_id='p', snapshot_id='snap',
        service='sample', time_window=[NOW-100, NOW+100], environment=None, instance=None,
        revision=None, sources=['reviewed'])


def proof(**changes):
    return dict(dict(kind='verification', service='sample', timestamp_us=NOW, source='reviewed',
        cause_id='cause', experiment_id='exp', changed_variable='limit', trials=20,
        baseline_failures=20, intervention_failures=0, control_failures=20,
        method='paired_controlled_replay', other_fields_equal=True, origin='local_simulation'), **changes)


class ScopeGateTests(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(':memory:')
        self.conn.row_factory = sqlite3.Row
        self.addCleanup(self.conn.close)
        self.conn.executescript('''CREATE TABLE tasks(task_id,project_id);
            CREATE TABLE task_inputs(task_id,input_json);
            CREATE TABLE runtime_configs(task_id,body_json);
            CREATE TABLE evidence(evidence_id,payload_json);
            CREATE TABLE task_evidence(task_id,evidence_id);
            CREATE TABLE context_evidence(task_id,context_version,evidence_id);''')
        self.scope = incident()
        self.conn.execute('INSERT INTO tasks VALUES(?,?)', ('task', 'p'))
        self.freeze()

    def freeze(self):
        self.conn.execute('DELETE FROM task_inputs')
        self.conn.execute('DELETE FROM runtime_configs')
        self.conn.execute('INSERT INTO task_inputs VALUES(?,?)', ('task', canonical_json(dict(
            incident_scope=self.scope, snapshot_refs=['snap'], time_window=self.scope['time_window']))))
        self.conn.execute('INSERT INTO runtime_configs VALUES(?,?)', ('task', canonical_json(dict(
            incident_scope_hash=content_hash(self.scope)))))

    def acquire(self, record):
        payload = dict(project_id='p', snapshot_id='snap', source_kind='experiment', content=canonical_json(record),
                       evidence_scope=source_scope(record))
        ref = content_hash(payload)
        self.conn.execute('INSERT INTO evidence VALUES(?,?)', (ref, canonical_json(payload)))
        self.conn.execute('INSERT INTO task_evidence VALUES(?,?)', ('task', ref))
        self.conn.execute('INSERT INTO context_evidence VALUES(?,?,?)', ('task', 1, ref))
        return ref

    def body(self, *refs):
        return dict(observed_facts=[], supported_root_causes=[dict(cause_id='cause',
            support_refs=list(refs), counter_refs=[], verification_refs=list(refs), confidence='supported_by_source_replay')])

    def test_matching_service_time_and_source_accepted(self):
        validate_roots(self.conn, 'task', 1, self.body(self.acquire(proof())))

    def test_other_service_is_background_and_cannot_support_root(self):
        record = proof(service='other')
        self.assertFalse(applicable(self.scope, record))
        with self.assertRaisesRegex(DecisionError, 'EVIDENCE_SCOPE_MISMATCH'):
            validate_roots(self.conn, 'task', 1, self.body(self.acquire(record)))

    def test_outside_window_rejected_at_report_submission(self):
        with self.assertRaisesRegex(DecisionError, 'EVIDENCE_SCOPE_MISMATCH'):
            validate_roots(self.conn, 'task', 1, self.body(self.acquire(proof(timestamp_us=NOW+101))))

    def test_unknown_scope_background_can_be_kept_without_root(self):
        ref = self.acquire(proof(service=None))
        validate_roots(self.conn, 'task', 1, dict(observed_facts=[], supported_root_causes=[]))
        with self.assertRaises(DecisionError):
            validate_roots(self.conn, 'task', 1, self.body(ref))

    def test_only_matching_evidence_may_be_support(self):
        good, bad = self.acquire(proof()), self.acquire(proof(service='other'))
        validate_roots(self.conn, 'task', 1, self.body(good))
        with self.assertRaises(DecisionError):
            validate_roots(self.conn, 'task', 1, self.body(good, bad))

    def test_model_identity_fields_do_not_override_actual_source(self):
        ref = self.acquire(proof(service='other', requested_service='sample',
            applicability=proof(service='sample')))
        body = self.body(ref)
        body.update(service='sample', time_window=self.scope['time_window'])
        with self.assertRaises(DecisionError):
            validate_roots(self.conn, 'task', 1, body)

    def test_environment_instance_and_revision_must_match(self):
        for key in ('environment', 'instance', 'revision'):
            with self.subTest(key=key):
                self.scope[key] = 'current'
                self.freeze()
                ref = self.acquire(proof(**{key: 'other'}))
                with self.assertRaises(DecisionError):
                    validate_roots(self.conn, 'task', 1, self.body(ref))
                self.scope[key] = None

    def test_explicit_replay_applicability_cannot_expand_scope(self):
        ref = self.acquire(proof(applicability=proof(service='other')))
        with self.assertRaisesRegex(DecisionError, 'CAUSAL_VERIFICATION_REQUIRED'):
            validate_roots(self.conn, 'task', 1, self.body(ref))

    def test_persisted_scope_is_revalidated_and_cannot_be_reconstructed(self):
        body = self.body(self.acquire(proof()))
        validate_roots(self.conn, 'task', 1, body)
        altered = dict(self.scope, service='other')
        self.conn.execute('UPDATE task_inputs SET input_json=?', (canonical_json(dict(
            incident_scope=altered, snapshot_refs=['snap'], time_window=altered['time_window'])),))
        with self.assertRaisesRegex(InvalidInput, 'frozen incident scope changed'):
            validate_roots(self.conn, 'task', 1, body)

    def test_event_input_scope_is_copied_and_identity_checked(self):
        request = TaskInput('p', 'key', 'incident', time_window=tuple(self.scope['time_window']),
            snapshot_refs=('snap',), incident_scope=self.scope)
        self.scope['service'] = 'other'
        self.assertEqual(request.payload()['incident_scope']['service'], 'sample')
        with self.assertRaises(InvalidInput):
            TaskInput('other', 'key', 'incident', snapshot_refs=('snap',), incident_scope=self.scope)

    def test_unknown_source_cannot_prove_root(self):
        with self.assertRaises(DecisionError):
            validate_roots(self.conn, 'task', 1, self.body(self.acquire(proof(source='unapproved'))))

    def test_conflicting_acquired_replay_prevents_supported_root(self):
        ref = self.acquire(proof())
        counter = self.acquire(proof(experiment_id='counter', intervention_failures=20, role='counter'))
        body = self.body(ref)
        body['supported_root_causes'][0]['counter_refs'] = [counter]
        with self.assertRaisesRegex(DecisionError, 'CONFLICTING_CAUSAL_EVIDENCE'):
            validate_roots(self.conn, 'task', 1, body)

    def test_source_timestamp_cannot_be_hidden_by_narrower_declared_window(self):
        record = proof(timestamp_us=NOW+101, time_window=[NOW, NOW])
        with self.assertRaises(DecisionError):
            validate_roots(self.conn, 'task', 1, self.body(self.acquire(record)))

    def test_background_counter_does_not_invalidate_matching_replay(self):
        good = self.acquire(proof())
        self.acquire(proof(service='other', role='counter', intervention_failures=20))
        validate_roots(self.conn, 'task', 1, self.body(good))

    def test_foreign_project_or_snapshot_evidence_cannot_support_root(self):
        ref = self.acquire(proof())
        for field in ('project_id', 'snapshot_id'):
            payload = json.loads(self.conn.execute('SELECT payload_json FROM evidence WHERE evidence_id=?', (ref,)).fetchone()[0])
            payload[field] = 'foreign'
            foreign = content_hash(payload)
            self.conn.execute('INSERT INTO evidence VALUES(?,?)', (foreign, canonical_json(payload)))
            self.conn.execute('INSERT INTO task_evidence VALUES(?,?)', ('task', foreign))
            self.conn.execute('INSERT INTO context_evidence VALUES(?,?,?)', ('task', 1, foreign))
            with self.assertRaises(DecisionError):
                validate_roots(self.conn, 'task', 1, self.body(foreign))

    def test_valid_replay_cannot_mask_mislabeled_verification_references(self):
        good = self.acquire(proof())
        for record in (proof(cause_id='other-cause'), proof(kind='metric')):
            with self.subTest(kind=record['kind'], cause=record['cause_id']):
                bad = self.acquire(record)
                with self.assertRaisesRegex(DecisionError, 'CAUSAL_VERIFICATION_REQUIRED'):
                    validate_roots(self.conn, 'task', 1, self.body(good, bad))


class HostTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.enterContext(SimulatedTools())
        self.root = Path(self.tmp.name)
        self.case = generate(CASES[0], self.root / 'case')
        self.host = self.make_host(self.case)
        self.dispose_unknown = False

    def make_host(self, case, adapter=None):
        config = ProductConfig(self.root / ('runtime-' + str(len(list(self.root.glob('runtime-*'))))),
            (SnapshotConfig('incident', 'p', case['public'], case['files'], True),))
        return preloop(lambda: ProductHost(config, adapter=adapter or ReferencePolicy(),
            counter=ReferenceCounter(), offline=True))()

    async def asyncTearDown(self):
        if not self.dispose_unknown:
            await self.host.close()
        else:
            # Injection raises BEFORE any actual pool enqueue. Dispose native
            # fixture resources, preserving UNKNOWN and the Engine binding.
            self.host.io._pool.shutdown(wait=False)
            await self.host.engine.tools.runner.aclose()
            await self.host.engine.io.aclose()
            await self.host._maintenance_io.aclose()
            self.host.db._writer.close()
            os.close(self.host.db._fd)

    async def submit(self, **kwargs):
        return await self.host.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
            idempotency_key=kwargs.pop('idempotency_key', 'key'), time_window=self.case['time_window'], **kwargs)

    async def checkpoint(self):
        event = asyncio.Event()
        asyncio.get_running_loop().call_soon(event.set)
        await event.wait()

    async def test_close_waits_request_before_database_command_and_refuses_new_submit(self):
        await self.host.start()
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        original = self.host.db.command
        def blocked(*args, **kwargs):
            if args[1] == 'submit_task':
                loop.call_soon_threadsafe(entered.set)
                if not release.wait(5):
                    raise AssertionError('test release missing')
            return original(*args, **kwargs)
        with patch.object(self.host.db, 'command', side_effect=blocked):
            request = asyncio.create_task(self.submit())
            await asyncio.wait_for(entered.wait(), 3)
            self.assertFalse(self.host.db._command_leases)
            closing = asyncio.create_task(self.host.close())
            await self.checkpoint()
            self.assertIs(self.host.db._runtime_engine, self.host.engine)
            self.assertFalse(closing.done())
            with self.assertRaises(InvalidState):
                await self.submit(idempotency_key='late')
            release.set()
            await request
            await closing
        self.assertEqual(self.host.db.close_status['state'], 'CLOSED')
        with self.assertRaises(InvalidState):
            await self.submit(idempotency_key='after-close')

    async def test_registered_front_request_not_yet_executed_blocks_engine_release(self):
        await self.host.start()
        entered, release = asyncio.Event(), asyncio.Event()
        original = self.host.io.call
        async def blocked(fn, *args, **kwargs):
            if fn == self.host.repo.tasks.submit:
                entered.set()
                await release.wait()
            return await original(fn, *args, **kwargs)
        with patch.object(self.host.io, 'call', side_effect=blocked):
            request = asyncio.create_task(self.submit())
            await entered.wait()
            self.assertEqual(len(self.host._front_requests), 1)
            closing = asyncio.create_task(self.host.close())
            await self.checkpoint()
            self.assertIs(self.host.db._runtime_engine, self.host.engine)
            self.assertFalse(closing.done())
            release.set()
            await request
            await closing

    async def test_cancelled_request_and_close_waiter_preserve_one_shutdown(self):
        await self.host.start()
        entered, release = asyncio.Event(), asyncio.Event()
        original = self.host.io.call
        shutdown = self.host.engine.shutdown
        async def blocked(fn, *args, **kwargs):
            if fn == self.host.repo.tasks.submit:
                entered.set()
                await release.wait()
            return await original(fn, *args, **kwargs)
        with patch.object(self.host.io, 'call', side_effect=blocked), patch.object(
                self.host.engine, 'shutdown', wraps=shutdown) as stop:
            request = asyncio.create_task(self.submit())
            await entered.wait()
            request.cancel()
            one, two = asyncio.create_task(self.host.close()), asyncio.create_task(self.host.close())
            await self.checkpoint()
            one.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await one
            self.assertFalse(self.host._closing.cancelled())
            self.assertIs(self.host.db._runtime_engine, self.host.engine)
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await request
            await two
            self.assertEqual(stop.await_count, 1)
        self.assertEqual(self.host.db.close_status['state'], 'CLOSED')

    async def test_front_submission_unknown_blocks_binding_release(self):
        await self.host.engine.start()
        self.host.accepting = True
        self.dispose_unknown = True
        with patch.object(self.host.io._pool, 'submit', side_effect=RuntimeError('unknown submit')):
            with self.assertRaisesRegex(RuntimeError, 'unknown submit'):
                await self.submit()
        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, 'submission ownership unconfirmed'):
                await self.host.close()
        self.assertTrue(self.host.io._submission_unknown)
        self.assertIs(self.host.db._runtime_engine, self.host.engine)
        self.assertNotEqual(self.host.engine.state, 'closed')
        self.assertEqual(self.host.db.close_status['state'], 'OPEN')

    async def test_real_cp_v4_close_reopen_revalidates_frozen_scope(self):
        await self.host.engine.start()
        self.host.accepting = True
        receipt = await self.submit(incident_scope={'service': 'sample'})
        result = await self.host.engine.run(receipt['task_id'], 'p')
        self.assertEqual(result.execution_status, 'completed')
        before = (await self.host.view(receipt['task_id'], 'p'))['incident_scope']
        config = self.host.config
        await self.host.close()
        self.host = preloop(lambda: ProductHost(config, adapter=ReferencePolicy(), counter=ReferenceCounter(), offline=True))()
        from agent_task_platform.runtime.storage import load_checkpoint
        with self.host.db.read() as conn:
            cp = load_checkpoint(conn, receipt['task_id'])
            self.assertEqual(cp.payload['schema_version'], 4)
        await self.host.start()
        self.assertEqual((await self.host.view(receipt['task_id'], 'p'))['incident_scope'], before)

    async def test_eight_difficult_cases_use_actual_runtime_and_independent_judge(self):
        from agent_task_platform.evaluation.scoring import judge
        await self.host.close()
        for variant in HARD_VARIANTS:
            with self.subTest(variant=variant):
                case = generate_hard(variant, self.root / variant)
                self.host = self.make_host(case)
                await self.host.engine.start()
                self.host.accepting = True
                receipt = await self.host.submit(project_id='p', snapshot='incident', incident=case['incident'],
                    idempotency_key=variant, time_window=case['time_window'], incident_scope=case['incident_scope'])
                await self.host.engine.run(receipt['task_id'], 'p')
                view = await self.host.view(receipt['task_id'], 'p')
                self.assertTrue(judge(view, case)['correct'], (variant, view['error_code'], view['report']))
                self.assertTrue(any(row['applicability'] == 'background_or_unknown' for row in view['evidence']) or
                    variant not in ('other_service', 'outside_window', 'unknown_scope', 'distractor'))
                await self.host.close()

    async def test_maintenance_channel_rejects_arbitrary_work_before_effect(self):
        called = Mock()
        with self.assertRaises(InvalidState):
            await self.host._maintenance_io.call(called)
        called.assert_not_called()

    async def test_successful_close_is_idempotent_and_cannot_regress_phase(self):
        await self.host.start()
        shutdown = self.host.engine.shutdown
        with patch.object(self.host.engine, 'shutdown', wraps=shutdown) as stop:
            await self.host.close()
            await asyncio.gather(self.host.close(), self.host.close())
            self.assertEqual(stop.await_count, 1)
        self.assertEqual(self.host._front_phase, 'CLOSED')
        self.assertEqual(self.host.db.close_status['state'], 'CLOSED')


class SeriesIdentityTests(unittest.IsolatedAsyncioTestCase):
    async def collect(self, labels):
        from agent_task_platform.diagnostics.collect import Collector, Source
        from agent_task_platform.models.http import Response
        transport = AsyncMock()
        transport.request.return_value = Response(200, {}, json.dumps(dict(status='success', data=dict(
            resultType='matrix', result=[dict(metric=item, values=[[10, '1']]) for item in labels]))).encode())
        return await Collector(Source('prom', 'metrics', 'https://example.invalid'), transport=transport).collect('requested', 9_000_000, 11_000_000)

    async def test_multiservice_and_instance_labels_preserve_distinct_identity(self):
        labels = [dict(__name__='errors', service='a', instance='one', job='api', route='/x'),
                  dict(__name__='errors', service='b', instance='one', job='api', route='/x'),
                  dict(__name__='errors', service='a', instance='two', job='api', route='/x')]
        records = (await self.collect(labels))['records']
        self.assertEqual([row['labels'] for row in records], labels)
        self.assertEqual([row['service'] for row in records], ['a', 'b', 'a'])
        self.assertEqual(len({row['series_id'] for row in records}), 3)
        self.assertTrue(all(row['request_service_match'] is False for row in records))
        self.assertTrue(all(row['requested_service'] == 'requested' and row['response_hash'] for row in records))

    async def test_missing_labels_never_manufacture_service(self):
        from agent_task_platform.diagnostics.records import validate_records
        record = (await self.collect([{'__name__': 'errors'}]))['records'][0]
        self.assertIsNone(record['service'])
        self.assertEqual(record['identity_status'], 'unknown')
        self.assertFalse(applicable(incident(), record))
        validate_records('query_metrics', (canonical_json(record)+'\n').encode())

    async def test_old_metric_reading_remains_compatible(self):
        from agent_task_platform.diagnostics.records import validate_records
        record = dict(kind='metric', service='sample', timestamp_us=NOW, source='reviewed', metric='errors', value=1, unit='count')
        self.assertEqual(validate_records('query_metrics', (canonical_json(record)+'\n').encode()), [record])

    async def test_series_scope_and_identity_are_in_hashed_evidence(self):
        from agent_task_platform.tools.observations import evidence_payload, evidence_id
        record = (await self.collect([dict(__name__='errors', service='actual', instance='pod')]))['records'][0]
        excerpt = dict(content=canonical_json(record), source_kind='experiment')
        payload = evidence_payload('p', 'snapshot', excerpt)
        self.assertEqual(source_scope(json.loads(payload['content']))['service'], 'actual')
        self.assertEqual(source_scope(json.loads(payload['content']))['instance'], 'pod')
        self.assertEqual(evidence_id(payload), content_hash(payload))
        self.assertFalse(applicable(incident(), record))

    async def test_conflicting_service_labels_are_unknown(self):
        record = (await self.collect([dict(__name__='errors', service='a', service_name='b')]))['records'][0]
        self.assertIsNone(record['service'])
        self.assertEqual(record['identity_status'], 'unknown')
        self.assertEqual(record['labels']['service'], 'a')

    async def test_single_series_matches_response_service_and_preserves_labels(self):
        labels = dict(__name__='errors', service='requested', instance='pod', job='api', route='/x')
        record = (await self.collect([labels]))['records'][0]
        self.assertEqual(record['labels'], labels)
        self.assertTrue(record['request_service_match'])
        self.assertEqual(record['identity_status'], 'known')


class ProviderRuntimeTests(unittest.IsolatedAsyncioTestCase):
    setUp = HostTests.setUp
    make_host = HostTests.make_host
    asyncTearDown = HostTests.asyncTearDown
    submit = HostTests.submit

    async def run_provider(self, statuses, *, cancel_retry=False):
        from agent_task_platform.models.openai import OpenAIAdapter, ProviderConfig
        from agent_task_platform.models.http import Response
        await self.host.close()
        policy, calls = ReferencePolicy(), []
        transport = Mock(prepare=Mock())
        adapter = OpenAIAdapter(ProviderConfig('http://127.0.0.1:9', 'offline-provider-double'), transport=transport)
        original = adapter.complete
        async def complete(request, cancel):
            status = statuses[min(len(calls), len(statuses)-1)]
            calls.append(status)
            if status == 200:
                response = await policy.complete(request, cancel)
                raw = json.dumps(dict(choices=[dict(message=dict(content=response.text), finish_reason='stop')],
                    usage=dict(prompt_tokens=response.usage.input_tokens, completion_tokens=response.usage.output_tokens))).encode()
            else:
                raw = b'not persisted'
            transport.request = AsyncMock(return_value=Response(status, {}, raw))
            return await original(request, cancel)
        adapter.complete = complete
        self.host = self.make_host(self.case, adapter)
        await self.host.engine.start()
        self.host.accepting = True
        if cancel_retry:
            async def boundary(name, task):
                if name == 'after_continuation':
                    await self.host.cancel(task, 'p')
            self.host.engine._boundary_hook = boundary
        receipt = await self.submit()
        await self.host.engine.run(receipt['task_id'], 'p')
        return await self.host.view(receipt['task_id'], 'p'), calls

    async def test_complete_429_rejection_enters_bounded_continuation(self):
        view, calls = await self.run_provider([429, 200])
        self.assertEqual(view['execution_status'], 'completed')
        self.assertEqual(calls, [429, 200, 200, 200, 200])
        self.assertTrue(any(event['event_type'] == 'begin_retry' for event in view['events']))

    async def test_503_unknown_is_not_automatically_retried(self):
        view, calls = await self.run_provider([503, 200])
        self.assertEqual(calls, [503])
        self.assertEqual(view['execution_status'], 'failed')
        self.assertEqual(view['error_code'], 'MODEL_RESULT_UNKNOWN')
        self.assertEqual(view['models'][0]['completion_state'], 'interrupted')
        with self.host.db.read() as conn:
            saved = json.loads(conn.execute('SELECT result_json FROM attempts LIMIT 1').fetchone()[0])
        self.assertEqual(saved['failure']['result_state'], 'unknown')
        self.assertFalse(saved['failure']['retryable'])

    async def test_permanent_authentication_failure_is_not_retried(self):
        view, calls = await self.run_provider([401, 200])
        self.assertEqual(calls, [401])
        self.assertEqual(view['execution_status'], 'failed')

    async def test_maximum_retry_count_and_stop_reason_are_persisted(self):
        view, calls = await self.run_provider([429])
        self.assertEqual(calls, [429, 429, 429])
        self.assertEqual(view['error_code'], 'MODEL_ATTEMPTS_EXHAUSTED')
        self.assertTrue(any(row['event_type'] == 'continuation_refused' for row in view['events']))

    async def test_cancel_after_retry_authorization_prevents_second_request(self):
        view, calls = await self.run_provider([429, 200], cancel_retry=True)
        self.assertEqual(calls, [429])
        self.assertEqual(view['execution_status'], 'cancelled')


class MaintenanceBarrierTests(unittest.TestCase):
    def setUp(self):
        from agent_task_platform.persistence.database import Database
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.data, self.archive = self.root / 'data', self.root / 'backup.zip'
        db = Database(self.data / 'runtime.db')
        db.close()

    def ready_restore(self):
        from agent_task_platform.product.maintenance import backup
        backup(self.data, self.archive)
        self.saved = self.root / 'saved'
        self.data.rename(self.saved)

    def test_normal_backup_and_restore_complete_barriers(self):
        from agent_task_platform.product.maintenance import backup, restore
        self.assertEqual(backup(self.data, self.archive)['durability'], 'fsync_completed')
        self.data.rename(self.root / 'saved')
        self.assertEqual(restore(self.archive, self.data)['durability'], 'fsync_completed')

    def test_archive_write_failure_does_not_publish_or_destroy_old_backup(self):
        from agent_task_platform.product.maintenance import backup
        backup(self.data, self.archive)
        before = self.archive.read_bytes()
        new = self.root / 'new.zip'
        with patch('zipfile.ZipFile.writestr', side_effect=OSError('write failed')):
            with self.assertRaises(OSError):
                backup(self.data, new)
        self.assertFalse(new.exists())
        self.assertEqual(self.archive.read_bytes(), before)

    def test_archive_file_fsync_failure_does_not_publish(self):
        from agent_task_platform.product.maintenance import backup
        with patch('agent_task_platform.product.maintenance.os.fsync', side_effect=OSError('sync failed')):
            with self.assertRaises(OSError):
                backup(self.data, self.archive)
        self.assertFalse(self.archive.exists())

    def test_backup_directory_fsync_failure_retains_complete_published_archive(self):
        from agent_task_platform.product.maintenance import backup
        import zipfile
        from agent_task_platform.product import maintenance
        original = maintenance.sync_directory
        def fail_after_publish(path):
            if self.archive.exists():
                raise OSError('directory sync failed')
            return original(path)
        with patch('agent_task_platform.product.maintenance.sync_directory', side_effect=fail_after_publish):
            with self.assertRaises(OSError):
                backup(self.data, self.archive)
        with zipfile.ZipFile(self.archive) as archive:
            self.assertIn('runtime.db', archive.namelist())
        with self.assertRaises(InvalidInput):
            backup(self.data, self.archive)

    def test_atomic_backup_publication_cannot_overwrite_existing_archive(self):
        from agent_task_platform.product.maintenance import backup
        original = os.link
        def race(source, destination):
            Path(destination).write_bytes(b'other valid owner')
            return original(source, destination)
        with patch('agent_task_platform.product.maintenance.os.link', side_effect=race):
            with self.assertRaises(FileExistsError):
                backup(self.data, self.archive)
        self.assertEqual(self.archive.read_bytes(), b'other valid owner')

    def test_restore_write_failure_never_publishes(self):
        from agent_task_platform.product.maintenance import restore
        self.ready_restore()
        before = self.archive.read_bytes()
        with patch.object(Path, 'write_bytes', side_effect=OSError('write failed')):
            with self.assertRaises(OSError):
                restore(self.archive, self.data)
        self.assertFalse(self.data.exists())
        self.assertEqual(self.archive.read_bytes(), before)
        self.assertTrue((self.saved / 'runtime.db').exists())

    def test_restore_file_fsync_failure_never_publishes(self):
        from agent_task_platform.product.maintenance import restore
        self.ready_restore()
        with patch('agent_task_platform.product.maintenance.os.fsync', side_effect=OSError('sync failed')):
            with self.assertRaises(OSError):
                restore(self.archive, self.data)
        self.assertFalse(self.data.exists())
        self.assertEqual(restore(self.archive, self.data)['durability'], 'fsync_completed')

    def test_restore_rename_failure_is_retryable_and_preserves_archive(self):
        from agent_task_platform.product.maintenance import restore
        self.ready_restore()
        with patch('agent_task_platform.product.maintenance.os.rename', side_effect=OSError('rename failed')):
            with self.assertRaises(OSError):
                restore(self.archive, self.data)
        self.assertFalse(self.data.exists())
        self.assertTrue(restore(self.archive, self.data)['restored'])

    def test_restore_prepublication_directory_fsync_failure_keeps_target_absent(self):
        from agent_task_platform.product.maintenance import restore
        self.ready_restore()
        with patch('agent_task_platform.product.maintenance.sync_directory', side_effect=OSError('directory sync failed')):
            with self.assertRaises(OSError):
                restore(self.archive, self.data)
        self.assertFalse(self.data.exists())

    def test_restore_postpublication_sync_failure_keeps_data_and_refuses_overwrite(self):
        from agent_task_platform.product import maintenance
        self.ready_restore()
        original = maintenance.sync_directory
        def fail_after_publish(path):
            if self.data.exists():
                raise OSError('published but barrier failed')
            return original(path)
        with patch.object(maintenance, 'sync_directory', side_effect=fail_after_publish):
            with self.assertRaises(OSError):
                maintenance.restore(self.archive, self.data)
        self.assertTrue((self.data / 'runtime.db').exists())
        with self.assertRaises(InvalidInput):
            maintenance.restore(self.archive, self.data)

    def test_unknown_nonempty_destination_is_preserved(self):
        from agent_task_platform.product.maintenance import restore
        self.ready_restore()
        self.data.mkdir()
        (self.data / 'unknown').write_bytes(b'unknown ownership')
        with self.assertRaises(InvalidInput):
            restore(self.archive, self.data)
        self.assertEqual((self.data / 'unknown').read_bytes(), b'unknown ownership')


class ReportRenderTests(unittest.TestCase):
    def test_all_structured_content_is_deterministic_literal_markdown(self):
        from agent_task_platform.product.api import render_report, markdown
        body = dict(scope='service #A', outcome='root_cause_supported',
            observed_facts=[dict(claim_id='fact', text='<script> *observed*', evidence_refs=['support'])],
            hypotheses=[dict(text='hypothesis [x]', support_refs=['support'], counter_refs=['counter'], missing=['why?'])],
            supported_root_causes=[dict(cause_id='cause', confidence='supported_by_source_replay',
                support_refs=['support'], counter_refs=['counter'], verification_refs=['verification'])],
            missing_evidence=['missing'], limitations=['local only'], recommendations=[dict(change='change',
                validation='validate', rollback='rollback', execution_status='not_executed')])
        view = dict(incident_scope=incident(), report=dict(body=dict(body=body), validation=dict(limitation='not production proof')),
            evidence=[dict(evidence_id='support', source_path='a[link]', start_line=1, tool_attempt_id='tool',
                acquired_at=10, applicability='incident', evidence_scope={}, content='<script> *observed*')])
        rendered = render_report(view)
        self.assertEqual(rendered, render_report(deepcopy(view)))
        for value in ('<script> *observed*', 'hypothesis [x]', 'support', 'counter', 'verification', 'why?',
                      'cause', 'supported_by_source_replay', 'change', 'validate', 'rollback', 'a[link]', 'not production proof'):
            self.assertIn(markdown(value), rendered)
        self.assertNotIn('<script>', rendered)
        self.assertIn('Unknown / not provided', rendered)

    def test_missing_optional_content_is_explicitly_unknown(self):
        from agent_task_platform.product.api import render_report
        self.assertIn('Unknown / not provided', render_report(dict(report=dict(body=dict(body={})), evidence=[])))


class IndependentScoringTests(unittest.TestCase):
    def setUp(self):
        from agent_task_platform.tools.observations import evidence_payload
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.case = generate(CASES[0], Path(self.tmp.name))
        rows = []
        for path in self.case['files']:
            raw = (self.case['public'] / path).read_bytes()
            excerpt = dict(path=path, source_kind=self.case['files'][path], source_hash=hashlib.sha256(raw).hexdigest(),
                view_hash=hashlib.sha256(raw).hexdigest(), content=raw.decode(), start_line=1, end_line=1,
                start_byte=0, end_byte=len(raw))
            payload = evidence_payload('p', 'snap', excerpt)
            rows.append(dict(evidence_id=content_hash(payload), payload_json=canonical_json(payload),
                source_path=path, **{key: value for key, value in excerpt.items() if key != 'path'}))
        ref = next(row['evidence_id'] for row in rows if row['source_path'].endswith('replay.jsonl'))
        body = dict(outcome='root_cause_supported', observed_facts=[], hypotheses=[],
            supported_root_causes=[dict(cause_id=CASES[0].cause, support_refs=[ref], counter_refs=[], verification_refs=[ref])],
            missing_evidence=['Independent confirmation'], limitations=['Local only'])
        self.view = dict(execution_status='completed', report=dict(body=dict(body=body)), evidence=rows)

    def score(self):
        from agent_task_platform.evaluation.scoring import judge
        return judge(self.view, self.case)

    def test_correct_source_scope_and_conclusion_have_distinct_measurements(self):
        score = self.score()
        self.assertTrue(score['correct'])
        self.assertTrue(score['conclusion_supported'])
        self.assertEqual(score['citation_exists'], score['traceable'])
        self.assertEqual(score['traceable'], score['scope_applicable'])

    def test_existing_id_without_matching_source_bytes_is_not_traceable(self):
        row = next(row for row in self.view['evidence'] if row['source_path'].endswith('replay.jsonl'))
        row['content'] = '{}'
        score = self.score()
        self.assertEqual(score['citation_exists'], 1)
        self.assertEqual(score['traceable'], 0)
        self.assertFalse(score['evidence_sufficient'])
        self.assertEqual(len(score['wrong_roots']), 1)

    def test_wrong_conclusion_is_not_sufficient_even_when_id_is_traceable(self):
        self.view['report']['body']['body']['supported_root_causes'][0]['cause_id'] = 'wrong'
        score = self.score()
        self.assertEqual(score['traceable'], 1)
        self.assertFalse(score['evidence_sufficient'])
        self.assertEqual(score['wrong_roots'], ['wrong'])

    def test_abstaining_without_collecting_available_evidence_is_not_sufficient(self):
        self.case['answer']['expected_outcome'] = 'insufficient_evidence'
        self.view['report']['body']['body'].update(outcome='insufficient_evidence', supported_root_causes=[])
        self.view['evidence'] = []
        self.assertFalse(self.score()['evidence_sufficient'])


class ProviderFinalBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def test_expired_deadline_never_reaches_http_and_preserves_unknown_intent(self):
        from agent_task_platform.models.contracts import ModelRequest, ModelInput, Message, AdapterFailure, ResultState
        from agent_task_platform.models.openai import OpenAIAdapter, ProviderConfig
        transport = AsyncMock()
        adapter = OpenAIAdapter(ProviderConfig('http://127.0.0.1:9', 'test'), transport=transport)
        request = ModelRequest('t', 'p', 'a', 'attempt', 'step', 1, 1, 'openai-test', 'hash',
            ModelInput((Message('user', 'incident'),)), 1, 0)
        with self.assertRaises(AdapterFailure) as caught:
            await adapter.complete(request, asyncio.Event())
        transport.request.assert_not_called()
        self.assertEqual(caught.exception.failure.result_state, ResultState.UNKNOWN)
        self.assertFalse(caught.exception.failure.retryable)
