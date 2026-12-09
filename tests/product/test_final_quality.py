"""Final A-I boundaries: real tasks/threads/files, synthetic process and HTTP peers."""
import asyncio
from copy import deepcopy
from dataclasses import replace
import json
import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

from agent_task_platform.domain.errors import InvalidInput, InvalidState
from agent_task_platform.domain.types import TaskInput, canonical_json, content_hash, runtime_scope
from agent_task_platform.models.contracts import (Message, ModelInput, ModelProfile, ModelRequest,
    ModelResponse, Usage, request_input_tokens, AdapterFailure, ResultState)
from agent_task_platform.models.openai import OpenAIAdapter, ProviderConfig, UTF8UpperCounter
from agent_task_platform.models.http import Response, HTTPFailure
from agent_task_platform.runtime.checkpoints import CheckpointError
from agent_task_platform.diagnostics.scope import applicable, source_scope
from agent_task_platform.evaluation.reference import ReferencePolicy, ReferenceCounter
from agent_task_platform.product.host import ProductHost
from runtime_bootstrap import preloop
import test_review_fixes as fixtures
import test_product as product_fixtures


class EventContractTests(unittest.IsolatedAsyncioTestCase):
    setUp = product_fixtures.ProductTests.setUp

    async def submit(self, text, key='edge'):
        return await self.host.submit(project_id='p', snapshot='incident', incident=text,
            idempotency_key=key, time_window=self.case['time_window'])

    async def test_512_ascii_and_multibyte_bytes_execute_without_truncation(self):
        await self.host.start()
        for i, text in enumerate(('a'*512, '界'*170+'ab', '🧪'*128, '"'*512)):
            with self.subTest(bytes=len(text.encode())):
                receipt = await self.submit(text, str(i))
                async with asyncio.timeout(5):
                    while True:
                        view = await self.host.view(receipt['task_id'], 'p')
                        if view['execution_status'] == 'completed':
                            break
                        self.assertIsNone(view['error_code'])
                        await asyncio.sleep(.01)
                self.assertEqual(view['report']['body']['body']['scope'], text)
                self.assertEqual(len(view['evidence']), 6)

    async def test_oversized_input_rejected_before_transaction_or_slot(self):
        await self.host.start()
        with patch.object(self.host.db, 'command', wraps=self.host.db.command) as command:
            for text in ('a'*513, '界'*171, '🧪'*129, 'a'*512+' ', 'x'*4096):
                with self.subTest(bytes=len(text.encode())), self.assertRaisesRegex(InvalidInput, 'INCIDENT_SCOPE_TOO_LARGE'):
                    await self.submit(text)
            command.assert_not_called()
        with self.host.db.read() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM tasks').fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM execution_slots WHERE state='free'").fetchone()[0], 2)

    async def test_direct_repository_cannot_admit_oversized_scope(self):
        await self.host.start()
        request = TaskInput('p', 'direct', 'x'*513, profile_version=self.host.profile.version)
        with patch.object(self.host.db, 'command', wraps=self.host.db.command) as command:
            with self.assertRaisesRegex(InvalidInput, 'INCIDENT_SCOPE_TOO_LARGE'):
                await self.host.io.call(self.host.repo.tasks.submit, 'direct', request)
            command.assert_not_called()

    async def test_api_returns_explicit_400_and_no_task_for_oversize(self):
        import httpx
        from agent_task_platform.product.api import create_app
        app = create_app(self.host)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                    headers={'Authorization': 'Bearer '+self.config.api_token}) as client:
                response = await client.post('/events', json=dict(project_id='p', snapshot='incident',
                    incident='x'*513, idempotency_key='large'))
                self.assertEqual(response.status_code, 400)
                self.assertEqual(response.json()['detail'], 'INCIDENT_SCOPE_TOO_LARGE')
                self.assertEqual((await client.get('/tasks', params={'project_id': 'p'})).json(), [])

    async def test_invalid_encoding_is_rejected_without_side_effect(self):
        await self.host.start()
        with patch.object(self.host.db, 'command', wraps=self.host.db.command) as command:
            for text in ('\ud800', 'x\x00'):
                with self.subTest(text=repr(text)), self.assertRaisesRegex(InvalidInput, 'encoding'):
                    await self.submit(text)
            command.assert_not_called()


class FinalHostTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.HostTests.setUp
    make_host = fixtures.HostTests.make_host
    asyncTearDown = fixtures.HostTests.asyncTearDown
    submit = fixtures.HostTests.submit
    checkpoint = fixtures.HostTests.checkpoint

    async def test_front_timeout_retains_shared_drain_and_binding_then_safe_retry(self):
        await self.host.start()
        entered, release = asyncio.Event(), asyncio.Event()
        original = self.host.io.call
        async def blocked(fn, *args, **kwargs):
            if fn == self.host.repo.tasks.submit:
                entered.set()
                await release.wait()
            return await original(fn, *args, **kwargs)
        self.host._front_drain_timeout = .02  # Observation deadline; no state override.
        with patch.object(self.host.io, 'call', side_effect=blocked):
            request = asyncio.create_task(self.submit())
            try:
                await entered.wait()
                with self.assertRaisesRegex(InvalidState, 'FRONTEND_CLEANUP_UNCONFIRMED'):
                    await self.host.close()
                drain = self.host._front_drain
                self.assertFalse(drain.cancelled())
                self.assertFalse(drain.done())
                self.assertFalse(request.done())
                self.assertIs(self.host.db._runtime_engine, self.host.engine)
                self.assertEqual(self.host.db.close_status['state'], 'OPEN')
                self.assertEqual(self.host._front_phase, 'STOPPING')
                with self.assertRaisesRegex(InvalidState, 'FRONTEND_CLEANUP_UNCONFIRMED'):
                    await self.host.close()
                self.assertIs(self.host._front_drain, drain)
            finally:
                release.set()
                self.host._front_drain_timeout = 1
            await request
            await self.host.close()
        self.assertEqual(self.host._front_phase, 'CLOSED')

    async def test_registered_cancel_joins_before_engine_release_and_late_cancel_refuses(self):
        await self.host.start()
        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        original = self.host.db.command
        def blocked(*args, **kwargs):
            if args[1] == 'request_cancel':
                loop.call_soon_threadsafe(entered.set)
                if not release.wait(5):
                    raise AssertionError('test barrier not released')
            return original(*args, **kwargs)
        # A missing task still owns the frontend until its failure is observed.
        with patch.object(self.host.db, 'command', side_effect=blocked):
            cancel = asyncio.create_task(self.host.cancel('missing', 'p'))
            await entered.wait()
            closing = asyncio.create_task(self.host.close())
            await self.checkpoint()
            try:
                self.assertFalse(closing.done())
                self.assertIs(self.host.db._runtime_engine, self.host.engine)
                with self.assertRaises(InvalidState):
                    await self.host.cancel('late', 'p')
            finally:
                release.set()
            from agent_task_platform.domain.errors import NotFound
            with self.assertRaises(NotFound):
                await cancel
            await closing
        self.assertEqual(self.host.db.close_status['state'], 'CLOSED')

    async def test_real_profile_full_chain_preserves_all_six_excerpts_under_cap(self):
        await self.host.close()
        from agent_task_platform.product.config import ProductConfig
        seen, policy = [], ReferencePolicy()
        adapter = Mock(prepare=Mock(), aclose=AsyncMock())
        async def complete(request, cancel):
            seen.append(request)
            self.assertEqual(request.input_tokens, UTF8UpperCounter().count_input(request.input))
            self.assertLessEqual(request.input_tokens, 6144)
            response = await policy.complete(request, cancel)
            return ModelResponse(response.text, Usage(request.input_tokens, 100, 0, 'provider_reported'))
        adapter.complete = complete
        config = replace(self.host.config, data_dir=self.root / 'real-profile')
        self.host = preloop(lambda: ProductHost(config, adapter=adapter, offline=False))()
        await self.host.start()
        receipt = await self.submit()
        async with asyncio.timeout(5):
            while True:
                view = await self.host.view(receipt['task_id'], 'p')
                if view['execution_status'] not in ('running', 'queued'):
                    break
                await asyncio.sleep(.01)
        self.assertEqual(view['execution_status'], 'completed', view['error_code'])
        self.assertEqual(len(seen), 4)
        self.assertEqual(len(view['evidence']), 6)
        final_data = json.loads(seen[-1].input.messages[1].content)
        self.assertEqual({item['evidence_id']: item['content'] for item in final_data['evidence']},
                         {item['evidence_id']: item['content'] for item in view['evidence']})
        self.assertEqual(view['budget'][0]['breached'], 0)

    async def test_context_projection_tampering_is_rejected_before_binding(self):
        await self.host.engine.start()
        self.host.accepting = True
        receipt = await self.submit()
        await self.host.engine.run(receipt['task_id'], 'p')
        from agent_task_platform.tools.state import bind_visibility
        with self.host.db.read() as conn:
            request = json.loads(conn.execute('SELECT request_json FROM runtime_invocations WHERE task_id=? '
                'ORDER BY round_seq DESC LIMIT 1', (receipt['task_id'],)).fetchone()[0])
            data = json.loads(request['messages'][1]['content'])
            self.assertEqual(len(data['evidence']), 6)
            data['evidence'][0]['content'] = 'forged'
            request['messages'][1]['content'] = canonical_json(data)
            with self.assertRaisesRegex(CheckpointError, 'exact acquired excerpts'):
                bind_visibility(conn, receipt['task_id'], 999, request)
            self.assertIsNone(conn.execute('SELECT 1 FROM context_evidence WHERE context_version=999').fetchone())

    async def test_actual_usage_above_reserved_bound_is_recorded_without_new_call(self):
        await self.host.close()
        policy, calls = ReferencePolicy(), []
        adapter = Mock(prepare=Mock(), aclose=AsyncMock())
        async def complete(request, cancel):
            calls.append(request)
            response = await policy.complete(request, cancel)
            return ModelResponse(response.text, Usage(6145, 100, 0, 'provider_reported'))
        adapter.complete = complete
        config = replace(self.host.config, data_dir=self.root / 'over-usage')
        self.host = preloop(lambda: ProductHost(config, adapter=adapter, offline=False))()
        await self.host.start()
        receipt = await self.submit()
        async with asyncio.timeout(5):
            while True:
                view = await self.host.view(receipt['task_id'], 'p')
                if view['execution_status'] == 'failed':
                    break
                await asyncio.sleep(.01)
        self.assertEqual(view['error_code'], 'BUDGET_EXCEEDED')
        self.assertEqual(len(calls), 1)
        with self.host.db.read() as conn:
            usage = json.loads(conn.execute('SELECT provider_usage_json FROM attempts').fetchone()[0])
            self.assertEqual(usage['input_tokens'], 6145)
            result = json.loads(conn.execute('SELECT result_json FROM attempts').fetchone()[0])
            self.assertEqual(result['failure']['code'], 'MODEL_INPUT_LIMIT')
            self.assertFalse(result['failure']['retryable'])
        self.assertEqual(next(row for row in view['budget'] if row['resource'] == 'input_tokens')['settled_amount'], 6145)


class InputBoundaryTests(unittest.IsolatedAsyncioTestCase):
    def model_input(self, count):
        blank = ModelInput((Message('user', ''),))
        padding = count - UTF8UpperCounter().count_input(blank)
        return ModelInput((Message('user', 'x'*padding),))

    def request(self, model_input):
        return ModelRequest('t', 'p', 'a', 'attempt', 'step', 1, 1, 'openai-quality', 'hash',
                            model_input, 1, time.monotonic_ns()//1000+10_000_000)

    async def test_cap_is_6144_even_when_profile_or_counter_claims_more_room(self):
        profile = ModelProfile(version='openai-quality', input_soft_limit=24576, window_tokens=32768)
        counter = Mock(count_input=Mock(return_value=1))
        self.assertEqual(request_input_tokens(self.model_input(6144), profile, counter), 6144)
        with self.assertRaisesRegex(InvalidInput, 'CONTEXT_BUDGET_EXCEEDED'):
            request_input_tokens(self.model_input(6145), profile, counter)

    async def test_counter_covers_system_history_tools_evidence_and_multibyte(self):
        request = ModelInput((Message('system', 'policy and tools'), Message('user', '界'*100),
            Message('assistant', 'history'), Message('user', 'evidence')))
        expected = sum(len(item.content.encode())+len(item.role.encode())+32 for item in request.messages)+64
        self.assertEqual(UTF8UpperCounter().count_input(request), expected)
        profile = ModelProfile(version='openai-quality')
        self.assertEqual(request_input_tokens(request, profile, UTF8UpperCounter()), expected)

    async def test_direct_adapter_cannot_bypass_input_cap_before_http(self):
        transport = AsyncMock()
        adapter = OpenAIAdapter(ProviderConfig('http://127.0.0.1:9', 'test'), transport=transport)
        with self.assertRaisesRegex(InvalidInput, 'CONTEXT_BUDGET_EXCEEDED'):
            await adapter.complete(self.request(self.model_input(6145)), asyncio.Event())
        transport.request.assert_not_called()

    async def test_exact_cap_adapter_makes_one_request_and_preserves_missing_usage(self):
        transport = AsyncMock()
        transport.request.return_value = Response(200, {}, b'{"choices":[{"message":{"content":"{}"},"finish_reason":"stop"}]}')
        adapter = OpenAIAdapter(ProviderConfig('http://127.0.0.1:9', 'test'), transport=transport)
        result = await adapter.complete(self.request(self.model_input(6144)), asyncio.Event())
        transport.request.assert_awaited_once()
        self.assertEqual(result.usage.source, 'unknown')
        body = json.loads(transport.request.call_args.kwargs['body'])
        self.assertEqual(body['messages'][0]['content'], self.model_input(6144).messages[0].content)

    async def test_429_503_timeout_transport_and_permanent_matrix(self):
        for observed, state, retry in ((429, ResultState.RETURNED, True), (503, ResultState.UNKNOWN, False),
                (401, ResultState.RETURNED, False), (HTTPFailure('lost'), ResultState.UNKNOWN, False),
                (TimeoutError(), ResultState.UNKNOWN, False)):
            with self.subTest(observed=type(observed).__name__ if isinstance(observed, Exception) else observed):
                transport = AsyncMock()
                if isinstance(observed, Exception):
                    transport.request.side_effect = observed
                else:
                    transport.request.return_value = Response(observed, {}, b'not retained')
                adapter = OpenAIAdapter(ProviderConfig('http://127.0.0.1:9', 'test'), transport=transport)
                with self.assertRaises(AdapterFailure) as caught:
                    await adapter.complete(self.request(self.model_input(200)), asyncio.Event())
                self.assertEqual(caught.exception.failure.result_state, state)
                self.assertEqual(caught.exception.failure.retryable, retry)
                transport.request.assert_awaited_once()

    async def test_oversized_retry_after_is_bounded_without_parse_failure(self):
        transport = AsyncMock()
        transport.request.return_value = Response(429, {'retry-after': '9'*5000}, b'')
        adapter = OpenAIAdapter(ProviderConfig('http://127.0.0.1:9', 'test'), transport=transport)
        with self.assertRaises(AdapterFailure) as caught:
            await adapter.complete(self.request(self.model_input(200)), asyncio.Event())
        self.assertEqual(caught.exception.failure.retry_after_us, 60_000_000)
        self.assertEqual(caught.exception.failure.result_state, ResultState.RETURNED)


from test_models import ModelCase


class GatewayInputTests(ModelCase):
    async def test_gateway_rejects_over_cap_before_reservation_even_with_small_counter(self):
        from agent_task_platform.models.contracts import FakeTokenCounter
        from agent_task_platform.models.scripted import FakeStep
        request = InputBoundaryTests().model_input(6145)
        counter = FakeTokenCounter(((request, 1),), (('{}', 2),))
        self.task = self.tasks.submit('real', TaskInput('p', 'real', 'incident', profile_version='openai-quality')).result['task_id']
        self.setup_gateway((FakeStep(response=self.response),), profile=ModelProfile(version='openai-quality',
            window_tokens=32768, input_soft_limit=24576, price=self.profile.price), counter=counter, model_input=request)
        with patch.object(self.budget, 'reserve', wraps=self.budget.reserve) as reserve:
            with self.assertRaisesRegex(InvalidInput, 'CONTEXT_BUDGET_EXCEEDED'):
                await self.call()
            reserve.assert_not_called()
        self.assertEqual(len(self.fake.receipts), 0)
        with self.db.read() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0], 0)

    async def test_gateway_exact_cap_records_effective_input_and_actual_usage(self):
        from agent_task_platform.models.contracts import FakeTokenCounter
        from agent_task_platform.models.scripted import FakeStep
        request = InputBoundaryTests().model_input(6144)
        counter = FakeTokenCounter(((request, 1),), (('{}', 2),))
        self.task = self.tasks.submit('real', TaskInput('p', 'real', 'incident', profile_version='openai-quality')).result['task_id']
        self.setup_gateway((FakeStep(response=ModelResponse('{}', Usage(6144, 2, 0))),),
            profile=ModelProfile(version='openai-quality', price=self.profile.price), counter=counter, model_input=request)
        result = await self.call()
        self.assertIsNone(result.failure)
        self.assertEqual(result.local_input_tokens, 6144)
        self.assertEqual(len(self.fake.receipts), 1)
        with self.db.read() as conn:
            self.assertEqual(conn.execute("SELECT settled_amount FROM budget_balances WHERE task_id=? AND resource='input_tokens'",
                (self.task,)).fetchone()[0], 6144)


class ScopeAndMetricTests(unittest.TestCase):
    def test_explicit_replay_scope_is_background_in_display_and_context_too(self):
        from agent_task_platform.tools.context import diagnostic_views
        record = fixtures.proof(applicability=fixtures.proof(service='other'))
        self.assertFalse(applicable(fixtures.incident(), record, replay=True))
        item = dict(evidence_id='e', content=canonical_json(record), path='observations/replay.jsonl',
                    source_kind='experiment', start_line=1, end_line=1)
        self.assertEqual(diagnostic_views([item], fixtures.incident())[0]['applicability'], 'background_or_unknown')

    def test_normalized_metric_identity_cannot_be_overridden_by_top_level_copy(self):
        from agent_task_platform.diagnostics.records import validate_records
        from agent_task_platform.tools.contracts import ToolError
        record = fixtures.proof(kind='metric', schema_version=2, metric='errors', value=1, unit='count',
            labels={'service': 'other', 'instance': 'pod'}, identity_status='known',
            environment=None, instance='pod', revision=None)
        record['series_id'] = content_hash(dict(source=record['source'], labels=record['labels']))
        self.assertEqual(source_scope(record)['service'], 'other')
        self.assertFalse(applicable(fixtures.incident(), record))
        with self.assertRaises(ToolError):
            validate_records('query_metrics', (canonical_json(record)+'\n').encode())

    def test_empty_metric_identity_labels_are_unknown_not_request_defaults(self):
        record = fixtures.proof(kind='metric', schema_version=2,
            labels={'service': '', 'service_name': '', 'instance': ''}, requested_service='sample')
        self.assertIsNone(source_scope(record)['service'])
        self.assertIsNone(source_scope(record)['instance'])
        self.assertFalse(applicable(fixtures.incident(), record))

    def test_independent_judge_rejects_explicit_wrong_scope_and_mislabeled_cause(self):
        from agent_task_platform.evaluation.scoring import _in_scope
        scope, record = fixtures.incident(), fixtures.proof(applicability=fixtures.proof(service='other'))
        self.assertFalse(_in_scope(record, {'service': 'sample'}, scope['time_window'], scope['sources']))
        self.assertFalse(_in_scope(fixtures.proof(time_window=[fixtures.NOW-101, fixtures.NOW]),
            {'service': 'sample'}, scope['time_window'], scope['sources']))

    def test_malformed_context_rejects_before_database_binding(self):
        from agent_task_platform.tools.state import bind_visibility
        for request in ({'messages': []}, {'messages': [{}, {'content': '{invalid'}]},
                        {'messages': [{}, {'content': '{"evidence":null}'}]}):
            with self.subTest(request=request):
                conn = Mock()
                with self.assertRaisesRegex(CheckpointError, 'exact acquired excerpts|invalid evidence context packet'):
                    bind_visibility(conn, 'task', 1, request)
                conn.execute.assert_not_called()


class FinalMaintenanceTests(unittest.TestCase):
    def test_directory_retry_reconfirms_unfinished_barriers_even_when_path_exists(self):
        from agent_task_platform.product import maintenance
        with TemporaryDirectory() as root:
            target = Path(root) / 'new'
            original = maintenance.sync_directory
            with patch.object(maintenance, 'sync_directory', side_effect=OSError('sync failed')):
                with self.assertRaises(OSError):
                    maintenance.make_directory(target)
            # Failure can precede mkdir on an ancestor; create the ambiguous
            # directory just as a previous interrupted creator might have done.
            target.mkdir(exist_ok=True)
            with patch.object(maintenance, 'sync_directory', wraps=original) as sync:
                maintenance.make_directory(target)
                self.assertEqual(sync.call_args_list[0].args[0], target)
                self.assertEqual(sync.call_args_list[1].args[0], target.parent)

    def test_retry_after_child_creation_sync_failure_reconfirms_new_parent(self):
        from agent_task_platform.product import maintenance
        with TemporaryDirectory() as root:
            parent = Path(root) / 'parent'
            target = parent / 'child'
            original = maintenance.sync_directory
            def fail_created(directory):
                if directory == parent:
                    raise OSError('created but not confirmed')
                return original(directory)
            with patch.object(maintenance, 'sync_directory', side_effect=fail_created):
                with self.assertRaises(OSError):
                    maintenance.make_directory(target)
            self.assertTrue(parent.exists())
            with patch.object(maintenance, 'sync_directory', wraps=original) as sync:
                maintenance.make_directory(target)
                self.assertTrue(any(call.args[0] == parent for call in sync.call_args_list))
                self.assertTrue(any(call.args[0] == parent.parent for call in sync.call_args_list))

    def test_restore_rejects_archive_checksums_that_disagree_with_database_snapshot(self):
        from agent_task_platform.persistence.database import Database
        from agent_task_platform.persistence.repositories import TaskRepository
        from agent_task_platform.tools.snapshots import SnapshotRepository
        from agent_task_platform.product.maintenance import backup, restore
        from agent_task_platform.evaluation.cases import generate, CASES
        import zipfile
        with TemporaryDirectory() as root:
            root = Path(root)
            data = root / 'runtime'
            case = generate(CASES[0], root / 'source')
            db = Database(data / 'runtime.db')
            try:
                TaskRepository(db).register_project('project', 'p')
                SnapshotRepository(db).import_snapshot('snapshot', 'p', case['public'], data / 'snapshots', case['files'], reviewed=True)
            finally:
                db.close()
            archive = root / 'original.zip'
            backup(data, archive)
            data.rename(root / 'saved')
            with zipfile.ZipFile(archive) as source:
                members = {name: source.read(name) for name in source.namelist()}
            manifest = json.loads(members['manifest.json'])
            victim = next(name for name in members if name.endswith('replay.jsonl'))
            members[victim] = b'changed source with a matching archive digest\n'
            manifest['files'][victim] = dict(size=len(members[victim]), sha256=hashlib.sha256(members[victim]).hexdigest())
            members['manifest.json'] = json.dumps(manifest).encode()
            corrupted = root / 'self-consistent-but-wrong.zip'
            with zipfile.ZipFile(corrupted, 'w') as target:
                for name, raw in members.items():
                    target.writestr(name, raw)
            with self.assertRaisesRegex(InvalidInput, 'snapshot files mismatch'):
                restore(corrupted, data)
            self.assertFalse(data.exists())
            self.assertTrue(restore(archive, data)['restored'])
            self.assertTrue((root / 'saved' / 'runtime.db').exists())


class MarkdownQualityTests(unittest.TestCase):
    def test_html_entities_and_multiline_structure_are_rendered_as_literal_data(self):
        from agent_task_platform.product.api import markdown
        value = '[link](javascript:bad)\n# Forged heading\n    <script>x</script>\r\t&copy;'
        actual = markdown(value)
        self.assertNotIn('<script>', actual)
        self.assertNotIn('\n', actual)
        self.assertNotIn('\r', actual)
        self.assertNotIn('\t', actual)
        self.assertIn('&amp;copy;', actual)
        self.assertIn('⏎', actual)
        self.assertIn('\\[link\\]', actual)
        self.assertIn('\\# Forged heading', actual)
        self.assertEqual(markdown(value), actual)


class IndependentJudgeBoundaryTests(unittest.TestCase):
    setUp = fixtures.IndependentScoringTests.setUp
    score = fixtures.IndependentScoringTests.score

    def replace_replay(self, **changes):
        from agent_task_platform.tools.observations import evidence_payload
        row = next(row for row in self.view['evidence'] if row['source_path'].endswith('replay.jsonl'))
        if not hasattr(self, '_original_replay'):
            self._original_replay = json.loads(row['content'])
        record = dict(self._original_replay, **changes)
        raw = (canonical_json(record)+'\n').encode()
        (self.case['public'] / row['source_path']).write_bytes(raw)
        excerpt = dict(path=row['source_path'], source_kind='experiment', source_hash=hashlib.sha256(raw).hexdigest(),
            view_hash=hashlib.sha256(raw).hexdigest(), content=raw.decode(), start_line=1, end_line=1,
            start_byte=0, end_byte=len(raw))
        payload = evidence_payload('p', 'snap', excerpt)
        row.update(evidence_id=content_hash(payload), payload_json=canonical_json(payload),
                   **{key: value for key, value in excerpt.items() if key != 'path'})
        root = self.view['report']['body']['body']['supported_root_causes'][0]
        root.update(support_refs=[row['evidence_id']], verification_refs=[row['evidence_id']])
        return row

    def test_source_traceable_but_explicit_wrong_applicability_cannot_score_supported(self):
        record = json.loads(next(row['content'] for row in self.view['evidence'] if row['source_path'].endswith('replay.jsonl')))
        self.replace_replay(applicability=dict(record, service='other'))
        score = self.score()
        self.assertEqual(score['traceable'], 1)
        self.assertEqual(score['scope_applicable'], 0)
        self.assertFalse(score['correct'])
        self.assertFalse(score['evidence_sufficient'])

    def test_tested_cause_mismatch_is_not_semantic_support_even_with_valid_source(self):
        self.replace_replay(tested_cause_id='other')
        score = self.score()
        self.assertEqual(score['traceable'], 1)
        self.assertEqual(score['scope_applicable'], 1)
        self.assertFalse(score['conclusion_supported'])
        self.assertFalse(score['evidence_sufficient'])
        self.assertEqual(len(score['wrong_roots']), 1)

    def test_noninteger_or_out_of_bounds_trials_never_count_as_proof(self):
        for changes in (dict(trials=True), dict(trials=10001), dict(baseline_failures=True), dict(control_failures=21)):
            with self.subTest(changes=changes):
                self.replace_replay(**changes)
                self.assertFalse(self.score()['conclusion_supported'])
