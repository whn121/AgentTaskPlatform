"""Packaged product paths and local acceptance. No remote endpoint or tool child."""
import asyncio
from contextlib import ExitStack
from dataclasses import replace
from importlib.resources import files
import json
import os
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, Mock, patch

from agent_task_platform.product.config import ProductConfig
from agent_task_platform.domain.errors import InvalidInput
from agent_task_platform.models.http import PreparedHTTP, HTTPFailure
from agent_task_platform.product.bootstrap import init_config
import test_product as fixtures


class ConfigAndPackagingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = json.loads((files('agent_task_platform.product')/'resources/product.example.json').read_text())
        self.config['data_dir'] = str(self.root/'runtime')
        self.path = self.root/'config.json'
        self.env = self.enterContext(patch.dict(os.environ, {'ATP_API_TOKEN':'synthetic-config-acceptance-token'}))

    def load(self, **updates):
        self.path.write_text(json.dumps(dict(self.config, **updates)))
        return ProductConfig.load(self.path)

    def test_packaged_templates_extract_without_overwrite_or_secret_reads(self):
        with patch.dict(os.environ, {'ATP_MODEL_API_KEY':'canary-not-read'}):
            result = init_config(self.root/'export')
        self.assertFalse(result['contains_credentials'])
        for name in result['files']:
            self.assertNotIn('canary-not-read', (self.root/'export'/name).read_text())
            self.assertEqual((self.root/'export'/name).stat().st_mode & 0o777, 0o600)
        with self.assertRaises(InvalidInput):
            init_config(self.root/'export')

    def test_static_config_and_lower_budget_do_not_create_resources(self):
        with patch('socket.getaddrinfo', side_effect=AssertionError('DNS forbidden')), patch(
                'agent_task_platform.persistence.database.Database', side_effect=AssertionError('DB forbidden')):
            config = self.load(task_budget={'duration_us':1_000_000,'model_attempts':2})
        self.assertEqual(config.budget().duration_us, 1_000_000)
        self.assertEqual(config.budget().model_attempts, 2)
        self.assertFalse((self.root/'runtime').exists())

    def test_malformed_fields_paths_and_budget_are_rejected_before_resources(self):
        for updates in ({'provider':[]}, {'snapshots':[]}, {'task_budget':{'duration_us':180_000_001}},
            {'task_budget':{'model_attempts':13}}, {'task_budget':{'unknown':1}},
            {'task_budget':{'cost_nano_usd':10}}, {'snapshots':[dict(self.config['snapshots'][0], files={'../private':'log'})]}):
            with self.subTest(updates=updates), self.assertRaises(InvalidInput):
                self.load(**updates)
        self.assertFalse((self.root/'runtime').exists())

    def test_duplicate_json_keys_and_non_ascii_api_token_are_rejected(self):
        self.path.write_text('{"data_dir":"one","data_dir":"two"}')
        with self.assertRaises(InvalidInput):
            ProductConfig.load(self.path)
        with patch.dict(os.environ, {'ATP_API_TOKEN':'密'*30}):
            with self.assertRaises(InvalidInput):
                self.load()

    def test_collect_configuration_validates_without_network(self):
        from agent_task_platform.diagnostics.config import load_collectors
        value = dict(service='sample', start_us=1, end_us=2, sources=[dict(
            name='metrics', kind='metrics', base_url='http://127.0.0.1:9', query='errors')])
        self.path.write_text(json.dumps(value))
        with patch('socket.getaddrinfo', side_effect=AssertionError('DNS forbidden')):
            _, collectors = load_collectors(self.path)
        self.assertEqual(len(collectors), 1)
        for updates in ({'sources':value['sources']*2}, {'end_us':86_400_000_002},
                        {'sources':[dict(value['sources'][0], query='')]}, {'sources':[dict(value['sources'][0], token='no')]}):
            self.path.write_text(json.dumps(dict(value, **updates)))
            with self.assertRaises(InvalidInput):
                load_collectors(self.path)

    def test_failed_pre_engine_initialization_releases_negative_owner(self):
        from agent_task_platform.product.host import ProductHost
        from agent_task_platform.evaluation.reference import ReferencePolicy, ReferenceCounter
        config = ProductConfig(self.root/'runtime', ())
        with patch.object(ProductConfig, 'budget', side_effect=InvalidInput('configuration')):
            before = set(ProductHost._bootstrap_owners)
            with self.assertRaises(InvalidInput):
                ProductHost(config, adapter=ReferencePolicy(), counter=ReferenceCounter(), offline=True)
            self.assertEqual(ProductHost._bootstrap_owners, before)

    def test_partial_database_constructor_failure_retains_unknown_bootstrap_owner(self):
        from agent_task_platform.product.host import ProductHost
        from agent_task_platform.evaluation.reference import ReferencePolicy, ReferenceCounter
        config=ProductConfig(self.root/'runtime',())
        before=set(ProductHost._bootstrap_owners)
        with patch('agent_task_platform.product.host.Database',side_effect=RuntimeError('unknown database creation')):
            with self.assertRaises(RuntimeError):
                ProductHost(config,adapter=ReferencePolicy(),counter=ReferenceCounter(),offline=True)
        retained=ProductHost._bootstrap_owners-before
        self.assertEqual(len(retained),1)
        owner=next(iter(retained))
        self.assertEqual(owner.initialization,'UNKNOWN')
        self.assertTrue(owner._database_attempted)
        # The constructor substitute allocated no native resource. Preserve
        # the production UNKNOWN registry, no fabricated close receipt.

    def test_packaged_templates_match_repository_templates(self):
        resource=files('agent_task_platform.product')/'resources'
        root=Path(__file__).resolve().parents[2]
        for name in ('product.example.json','sources.example.json','python312-linux.constraints.txt'):
            self.assertEqual((resource/name).read_bytes(),(root/'config'/name).read_bytes())

    def test_invalid_or_occupied_port_fails_before_host_workers(self):
        from agent_task_platform.product.__main__ import _main
        self.path.write_text(json.dumps(self.config))
        for port in ('0', '70000'):
            with self.subTest(port=port), patch('sys.argv',['atp','serve','--config',str(self.path),'--port',port]), patch(
                    'agent_task_platform.product.host.ProductHost') as host:
                with self.assertRaises(SystemExit):
                    _main()
                host.assert_not_called()
        with patch('sys.argv',['atp','serve','--config',str(self.path),'--port','8000']), patch(
                'socket.socket') as make_socket, patch('agent_task_platform.product.host.ProductHost') as host:
            make_socket.return_value.bind.side_effect=OSError('address occupied')
            with self.assertRaises(OSError):
                _main()
            host.assert_not_called()
            make_socket.return_value.close.assert_called_once()

    def test_finite_fractional_timeout_supported_but_budget_remains_integer(self):
        config=self.load(provider=dict(self.config['provider'],timeout=0.5))
        self.assertEqual(config.provider.timeout,0.5)
        with self.assertRaises(InvalidInput):
            self.load(task_budget={'duration_us':0.5})
        self.path.write_text('{"provider":{"timeout":NaN}}')
        with self.assertRaises(InvalidInput):
            ProductConfig.load(self.path)


class HTTPCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    async def wire(self, raw):
        endpoint = PreparedHTTP('http://127.0.0.1:9', max_bytes=100)
        endpoint.addresses = ((socket.AF_INET,socket.SOCK_STREAM,6,'',('127.0.0.1',9)),)
        reader = asyncio.StreamReader();reader.feed_data(raw);reader.feed_eof()
        writer = Mock(write=Mock(),drain=AsyncMock(),close=Mock(),wait_closed=AsyncMock())
        sock = Mock()
        with patch('agent_task_platform.models.http.socket.socket', return_value=sock), patch.object(
                asyncio.get_running_loop(),'sock_connect',new=AsyncMock()), patch('asyncio.open_connection',new=AsyncMock(return_value=(reader,writer))):
            return await endpoint.request('GET','/test')

    async def test_repeated_nonframing_headers_and_chunk_extensions_are_supported(self):
        response = await self.wire(b'HTTP/1.1 200 OK\r\nSet-Cookie: a=1\r\nSet-Cookie: b=2\r\nTransfer-Encoding: chunked\r\n\r\n2;name=value\r\n{}\r\n0\r\nX-Checksum: ok\r\n\r\n')
        self.assertEqual(response.body,b'{}')
        self.assertEqual(response.headers['set-cookie'],'a=1, b=2')

    async def test_conflicting_framing_and_trailer_injection_fail(self):
        for raw in (b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\n{}',
                    b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nContent-Length: 2\r\n\r\n'):
            with self.subTest(raw=raw), self.assertRaises(HTTPFailure):
                await self.wire(raw)

    async def test_pinned_address_fallback_only_retries_connection_before_request(self):
        endpoint = PreparedHTTP('http://localhost:9')
        endpoint.addresses = ((socket.AF_INET6,socket.SOCK_STREAM,6,'',('::1',9)),
                              (socket.AF_INET,socket.SOCK_STREAM,6,'',('127.0.0.1',9)))
        one,two=Mock(),Mock()
        reader=asyncio.StreamReader();reader.feed_data(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}');reader.feed_eof()
        writer=Mock(drain=AsyncMock(),wait_closed=AsyncMock())
        with patch('agent_task_platform.models.http.socket.socket',side_effect=[one,two]),patch.object(
                asyncio.get_running_loop(),'sock_connect',new=AsyncMock(side_effect=[OSError('IPv6 unavailable'),None])) as connect,patch(
                'asyncio.open_connection',new=AsyncMock(return_value=(reader,writer))) as open_stream:
            response=await endpoint.request('GET','/test')
        self.assertEqual(connect.await_count,2)
        open_stream.assert_awaited_once()
        writer.write.assert_called_once()
        one.close.assert_called_once()
        self.assertEqual(response.body,b'{}')


class EndpointSecurityTests(unittest.TestCase):
    def test_link_local_metadata_or_plaintext_dns_rebinding_rejected_before_socket(self):
        for url,address in (('https://operator.invalid','169.254.169.254'),('https://operator.invalid','::'), ('https://operator.invalid','::ffff:169.254.169.254'),
                            ('http://localhost','10.0.0.1'),('https://operator.invalid','ff02::1')):
            endpoint=PreparedHTTP(url)
            with self.subTest(address=address), patch('socket.getaddrinfo',return_value=[
                    (socket.AF_INET,socket.SOCK_STREAM,6,'',(address,443))]), self.assertRaises(HTTPFailure):
                endpoint.prepare()
            self.assertIsNone(endpoint.addresses)

    def test_whitespace_or_control_url_is_rejected(self):
        for url in ('https://host/a b','https://host/\r\nsecret'):
            with self.subTest(url=url), self.assertRaises(ValueError):
                PreparedHTTP(url)


class ServerLifecycleTests(unittest.IsolatedAsyncioTestCase):
    setUp=fixtures.ProductTests.setUp

    async def test_server_app_construction_failure_still_closes_prepared_host(self):
        from agent_task_platform.product.server import serve_host
        with patch('agent_task_platform.product.api.create_app',side_effect=RuntimeError('framework failure')):
            with self.assertRaisesRegex(RuntimeError,'framework failure'):
                await serve_host(self.host)
        self.assertEqual(self.host.db.close_status['state'],'CLOSED')
        self.assertEqual(self.host._front_phase,'CLOSED')

    async def test_start_after_close_refuses_before_engine_restart(self):
        await self.host.close()
        with self.assertRaises(Exception):
            await self.host.start()
        self.assertEqual(self.host.db.close_status['state'],'CLOSED')

    async def test_non_ascii_unauthorized_header_is_401(self):
        import httpx
        from agent_task_platform.product.api import create_app
        app=create_app(self.host)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://test') as client:
                response=await client.get('/health',headers=[(b'authorization',b'Bearer \xff')])
                self.assertEqual(response.status_code,401)

    async def test_idempotency_receipt_reports_duplicate_truthfully(self):
        await self.host.start()
        args=dict(project_id='p',snapshot='incident',incident=self.case['incident'],idempotency_key='repeat',time_window=self.case['time_window'])
        first=await self.host.submit(**args);second=await self.host.submit(**args)
        self.assertEqual(first['task_id'],second['task_id'])
        self.assertFalse(first['duplicate']);self.assertTrue(second['duplicate'])


class InstalledStyleAcceptanceTests(unittest.TestCase):
    def test_actual_loopback_chain_collects_investigates_cancels_reopens_and_restores(self):
        from agent_task_platform.evaluation.local_check import run
        with TemporaryDirectory() as root:
            result=run(Path(root)/'acceptance')
            self.assertTrue(result['success'])
            artifact=json.loads(Path(result['artifact']).read_text())
            self.assertEqual(artifact['source_protocols']['records'],5)
            self.assertEqual(artifact['investigation']['execution_status'],'completed')
            self.assertEqual(artifact['investigation']['cancelled'],'cancelled')
            self.assertEqual(artifact['investigation']['insufficient'],'insufficient_evidence')
            self.assertTrue(artifact['reopen']['reopened'])
            self.assertTrue(artifact['restored_reopen']['reopened'])
            self.assertEqual(artifact['reopen']['provider_calls'],0)
            self.assertEqual(artifact['restored_reopen']['provider_calls'],0)
            self.assertFalse(artifact['real_linux_isolation_verified'])
