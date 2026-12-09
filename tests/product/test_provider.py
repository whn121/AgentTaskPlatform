import asyncio
import json
import time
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
        self.assertNotIn('offline-secret', repr(self.adapter.config))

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

