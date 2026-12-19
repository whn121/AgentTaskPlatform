import asyncio
from dataclasses import replace
import json
import time
import sys
import unittest
from unittest.mock import AsyncMock, patch

from agent_task_platform.models.contracts import (AdapterFailure, ErrorCode, Message, ModelInput, ModelRequest,
                                                 ResultState)
from agent_task_platform.models.http import PreparedHTTP, Response, HTTPFailure
from agent_task_platform.models.openai import OpenAIAdapter, ProviderConfig, UTF8UpperCounter
from types import SimpleNamespace


class ProviderTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.transport = AsyncMock()
        self.adapter = OpenAIAdapter(ProviderConfig('http://127.0.0.1:9/v1', 'test', 'offline-secret'), transport=self.transport)
        self.request = ModelRequest('task', 'project', 'action', 'attempt', 'step', 1, 1, 'openai-test', 'hash',
            ModelInput((Message('user', 'incident'),)), 30, time.monotonic_ns()//1000 + 10_000_000)
        self.cancel = asyncio.Event()

    async def test_success_usage_and_no_implicit_retry(self):
        self.transport.request.return_value = Response(200, {}, json.dumps(dict(id='provider-id',
            choices=[dict(message=dict(content='{}'), finish_reason='stop')],
            usage=dict(prompt_tokens=12, completion_tokens=2, prompt_tokens_details=dict(cached_tokens=0)))).encode())
        response = await self.adapter.complete(self.request, self.cancel)
        self.assertEqual(response.usage.source, 'provider_reported')
        self.assertEqual(response.usage.input_tokens, 12)
        self.assertEqual(response.usage.output_tokens, 2)
        self.transport.request.assert_awaited_once()
        self.assertEqual(json.loads(self.transport.request.await_args.kwargs['body'])['response_format'],
                         {'type': 'json_object'})
        self.assertNotIn('offline-secret', repr(self.adapter.config))

    async def test_opt_in_diagnostic_shape_survives_request_restore(self):
        from agent_task_platform.runtime.context import correction_input, restore_input
        from agent_task_platform.tools.context import build_tool_input
        plan = {'body': {'steps': [{'label': 'inspect'}]}}
        original = build_tool_input('incident', plan, 'snapshot', [], [], diagnostic=True,
            sources={'logs/example.jsonl': {'kind': 'log'}}, plan_version=2, structured=True)
        corrected = restore_input(correction_input(original, '{').payload())
        self.assertEqual(corrected.decision_schema, 'diagnostic-act-or-report')
        self.assertEqual(json.loads(corrected.messages[1].content)['plan_version'], 2)
        self.transport.request.return_value = Response(200, {}, b'{"choices":[{"message":{"content":"{}"}}]}')
        await self.adapter.complete(replace(self.request, input=corrected), self.cancel)
        payload = json.loads(self.transport.request.await_args.kwargs['body'])
        constraint = payload['response_format']
        self.assertEqual(constraint['type'], 'json_schema')
        act, report = constraint['json_schema']['schema']['oneOf']
        actions = act['properties']['body']['properties']['actions']['items']['anyOf']
        self.assertEqual({action['properties']['tool_name']['const'] for action in actions}, {'query_logs'})
        for action in actions:
            self.assertEqual(action['properties']['args']['properties']['source'], {'enum': ['logs/example.jsonl']})
        self.assertEqual(report['properties']['type']['const'], 'report')

    async def test_scope_is_bound_and_numbered_references_are_task_local(self):
        from uuid import uuid4
        from agent_task_platform.tools.context import build_tool_input
        from agent_task_platform.runtime.decisions import validate_decision, DecisionError
        from agent_task_platform.diagnostics.report_numbers import report_numbers
        scope = 'The service returned 503. Check the incident window.'
        plan = {'body': {'steps': [{'label': 'read'}]}}
        task = str(uuid4())
        evidence = [dict(evidence_id='b'*64, content='exact excerpt', path='log', start_line=1,
                         end_line=1, source_kind='log')]
        prompt = build_tool_input(scope, plan, 'snap', evidence, ['read'], diagnostic=True,
                                  structured=True, task_id=task)
        self.transport.request.return_value = Response(200, {}, b'{"choices":[{"message":{"content":"{}"}}]}')
        await self.adapter.complete(replace(self.request, input=prompt), self.cancel)
        payload = json.loads(self.transport.request.await_args.kwargs['body'])
        schema = payload['response_format']['json_schema']['schema']['properties']['body']['properties']
        self.assertEqual(schema['supported_root_causes'], {'const': []})
        self.assertEqual(schema['scope'], {'const': scope})
        mapping = report_numbers(task, evidence)
        number = next(iter(mapping))
        ref_schema = schema['observed_facts']['items']['properties']['evidence_refs']
        self.assertEqual(ref_schema['items'], {'enum': [number]})
        body = dict(scope=scope, outcome='insufficient_evidence', observed_facts=[dict(claim_id='f',
                    evidence_refs=[number])], hypotheses=[], supported_root_causes=[], missing_evidence=['replay'],
                    recommendations=[], limitations=['local'])
        text = json.dumps(dict(schema_version=1, type='report', body=body))
        def validate(numbers, expected=scope):
            return validate_decision(text, scope=expected, has_plan=True, diagnostic=True,
                                     tool_enabled=True, report_numbers=numbers)
        fact = validate(mapping).payload['body']['observed_facts'][0]
        self.assertEqual(fact, dict(claim_id='f', text='exact excerpt', evidence_refs=['b'*64]))
        other_record = dict(evidence_id='a'*64, content='failed verification', replay_check='failed')
        with self.assertRaises(DecisionError):
            validate({**mapping, 'second': other_record})
        for other in ({}, report_numbers(str(uuid4()), evidence)):
            with self.assertRaises(DecisionError):
                validate(other)
        with self.assertRaises(DecisionError):
            validate(mapping, scope.split('.')[0])

    async def test_verification_references_exclude_failed_and_out_of_scope_records(self):
        from uuid import uuid4
        from agent_task_platform.tools.context import build_tool_input
        incident = dict(service='api', sources=['probe'], time_window=[1, 10])
        replay = dict(service='api', timestamp_us=2, source='probe', kind='verification', cause_id='cause',
                      experiment_id='probe', changed_variable='setting', method='paired_controlled_replay',
                      other_fields_equal=True, origin='local_simulation', trials=10, baseline_failures=8,
                      intervention_failures=0, control_failures=8)
        inputs = [replay, dict(replay, intervention_failures=1), dict(replay, service='other')]
        evidence = [dict(evidence_id=str(i)*64, content=json.dumps(item), path='replay', start_line=i,
                         end_line=i, source_kind='experiment') for i, item in enumerate(inputs, 1)]
        prompt = build_tool_input('incident', {'body': {'steps': [{'label':'read'}]}}, 'snap', evidence,
                                  ['read'], diagnostic=True, structured=True, task_id=str(uuid4()),
                                  incident_scope=incident)
        views = json.loads(prompt.messages[1].content)['evidence']
        self.assertEqual([e.get('replay_check') for e in views], ['passed', 'failed', None])
        self.transport.request.return_value = Response(200, {}, b'{"choices":[{"message":{"content":"{}"}}]}')
        await self.adapter.complete(replace(self.request, input=prompt), self.cancel)
        payload = json.loads(self.transport.request.await_args.kwargs['body'])
        yes, no = payload['response_format']['json_schema']['schema']['properties']['body']['oneOf']
        roots = yes['properties']['supported_root_causes']
        self.assertEqual(roots['minItems'], 1)
        refs = roots['items']['properties']['verification_refs']
        self.assertEqual(refs['items']['enum'], [views[0]['evidence_number']])
        self.assertEqual(no['properties']['outcome'], {'const': 'insufficient_evidence'})
        self.assertEqual(no['properties']['supported_root_causes'], {'const': []})

    async def test_missing_usage_is_unknown(self):
        self.transport.request.return_value = Response(200, {}, b'{"choices":[{"message":{"content":"{}"},"finish_reason":"stop"}]}')
        response = await self.adapter.complete(self.request, self.cancel)
        self.assertIsNone(response.usage.input_tokens)
        self.assertIsNone(response.usage.output_tokens)

    async def test_status_classification_never_leaks_provider_body(self):
        for status, code, retry in ((401, ErrorCode.AUTHENTICATION, False), (429, ErrorCode.RATE_LIMITED, True),
                                    (503, ErrorCode.UNAVAILABLE, False)):
            with self.subTest(status=status):
                self.transport.request.return_value = Response(status, {'retry-after': '2'}, b'offline-secret')
                with self.assertRaises(AdapterFailure) as caught:
                    await self.adapter.complete(self.request, self.cancel)
                self.assertEqual(caught.exception.failure.code, code)
                self.assertEqual(caught.exception.failure.retryable, retry)
                self.assertNotIn('offline-secret', str(caught.exception))

    async def test_transport_and_timeout_preserve_unknown(self):
        for error in (HTTPFailure('sensitive'), TimeoutError()):
            self.transport.request.side_effect = error
            with self.assertRaises(AdapterFailure) as caught:
                await self.adapter.complete(self.request, self.cancel)
            self.assertEqual(caught.exception.failure.result_state, ResultState.UNKNOWN)
            self.assertNotIn('sensitive', str(caught.exception))

    async def test_cancel_and_deadline_before_call_do_not_send(self):
        self.cancel.set()
        with self.assertRaises(AdapterFailure):
            await self.adapter.complete(self.request, self.cancel)
        self.transport.request.assert_not_called()

    async def test_malformed_response_and_output_limit(self):
        for raw in (b'not-json', b'{"choices":[]}', b'{"choices":[{"message":{"content":7}}]}'):
            self.transport.request.return_value = Response(200, {}, raw)
            with self.assertRaises(AdapterFailure) as caught:
                await self.adapter.complete(self.request, self.cancel)
            self.assertEqual(caught.exception.failure.code, ErrorCode.INVALID_RESPONSE)

    async def test_cancellation_ends_original_request_without_retry(self):
        entered, ended = asyncio.Event(), asyncio.Event()
        async def blocked(*args, **kwargs):
            entered.set()
            try:
                await asyncio.Future()
            finally:
                ended.set()
        self.transport.request.side_effect = blocked
        operation = asyncio.create_task(self.adapter.complete(self.request, self.cancel))
        await entered.wait()
        operation.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await operation
        self.assertTrue(ended.is_set())
        self.transport.request.assert_awaited_once()

    @unittest.skipUnless(sys.platform.startswith('linux'), 'Linux loopback TCP semantics')
    async def test_cancelled_inference_signals_reset_not_write_half_close(self):
        import socket
        loop = asyncio.get_running_loop()
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen(1)
            listener.setblocking(False)
            address = listener.getsockname()
            endpoint = PreparedHTTP(f'http://127.0.0.1:{address[1]}/v1')
            endpoint.addresses = ((socket.AF_INET, socket.SOCK_STREAM, 6, '', address),)
            async with asyncio.timeout(3), asyncio.TaskGroup() as group:
                request = group.create_task(endpoint.request('POST', '/chat/completions', body=b'{}'))
                peer, _ = await loop.sock_accept(listener)
                with peer:
                    data = b''
                    while not data.endswith(b'\r\n\r\n{}'):
                        chunk = await loop.sock_recv(peer, 4096)
                        self.assertTrue(chunk)
                        data += chunk
                    request.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await request
                    with self.assertRaises(ConnectionResetError):
                        await loop.sock_recv(peer, 1)

    async def test_unprepared_endpoint_refuses_without_socket_or_thread(self):
        endpoint = PreparedHTTP('http://127.0.0.1:9/v1')
        with patch('socket.socket', side_effect=AssertionError('socket before prepare')):
            with self.assertRaises(HTTPFailure):
                await endpoint.request('POST', '/chat/completions')
        with self.assertRaises(RuntimeError):
            endpoint.prepare()

    async def test_http_wire_parser_and_socket_ownership_without_real_network(self):
        import socket
        endpoint = PreparedHTTP('http://127.0.0.1:9/v1', max_bytes=20)
        endpoint.addresses = ((socket.AF_INET, socket.SOCK_STREAM, 6, '', ('127.0.0.1', 9)),)
        reader = asyncio.StreamReader()
        reader.feed_data(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}')
        reader.feed_eof()
        wire, closed = [], []
        writer = SimpleNamespace(write=wire.append, drain=AsyncMock(), close=lambda: closed.append(True),
            wait_closed=AsyncMock(), transport=SimpleNamespace(abort=lambda: closed.append('abort')))
        sock = SimpleNamespace(setblocking=lambda value: None, close=lambda: None)
        loop = SimpleNamespace(sock_connect=AsyncMock())
        with patch('agent_task_platform.models.http.socket.socket', return_value=sock), \
             patch('agent_task_platform.models.http.asyncio.get_running_loop', return_value=loop), \
             patch('agent_task_platform.models.http.asyncio.open_connection', AsyncMock(return_value=(reader, writer))), \
             patch('socket.getaddrinfo', side_effect=AssertionError('runtime DNS')):
            result = await endpoint.request('POST', '/chat/completions', body=b'{}')
        self.assertEqual(result.body, b'{}')
        self.assertTrue(wire[0].startswith(b'POST /v1/chat/completions HTTP/1.1\r\n'))
        self.assertEqual(closed, [True])

    async def test_http_oversize_rejected_and_stream_closed(self):
        import socket
        endpoint = PreparedHTTP('http://127.0.0.1:9', max_bytes=10)
        endpoint.addresses = ((socket.AF_INET, socket.SOCK_STREAM, 6, '', ('127.0.0.1', 9)),)
        reader = asyncio.StreamReader()
        reader.feed_data(b'HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n')
        reader.feed_eof()
        close = AsyncMock()
        writer = SimpleNamespace(write=lambda raw: None, drain=AsyncMock(), close=lambda: None,
            wait_closed=close, transport=SimpleNamespace(abort=lambda: None))
        with patch('agent_task_platform.models.http.socket.socket', return_value=SimpleNamespace(setblocking=lambda value: None, close=lambda: None)), \
             patch('agent_task_platform.models.http.asyncio.get_running_loop', return_value=SimpleNamespace(sock_connect=AsyncMock())), \
             patch('agent_task_platform.models.http.asyncio.open_connection', AsyncMock(return_value=(reader, writer))):
            with self.assertRaises(HTTPFailure):
                await endpoint.request('GET', '/metrics')
        close.assert_awaited_once()

    def test_cleartext_remote_and_endpoint_credentials_rejected(self):
        for url in ('http://example.invalid/v1', 'https://name:key@example.invalid/v1', 'file:///tmp/model'):
            with self.assertRaises(ValueError):
                PreparedHTTP(url)

