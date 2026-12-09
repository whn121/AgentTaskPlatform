import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import httpx

from agent_task_platform.evaluation.cases import CASES, generate
from agent_task_platform.evaluation.reference import ReferenceCounter, ReferencePolicy
from agent_task_platform.evaluation.simulation import SimulatedTools
from agent_task_platform.product.config import ProductConfig, SnapshotConfig
from agent_task_platform.product.host import ProductHost
from runtime_bootstrap import preloop


class ProductTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.enterContext(SimulatedTools())
        self.root = Path(self.tmp.name)
        self.case = generate(CASES[0], self.root / 'case')
        self.config = ProductConfig(self.root / 'runtime',
            (SnapshotConfig('incident', 'p', self.case['public'], self.case['files'], True),),
            api_token='offline-test-token-not-a-real-secret')
        self.host = ProductHost(self.config, adapter=ReferencePolicy(), counter=ReferenceCounter(), offline=True)
        self.addAsyncCleanup(self.host.close)

    async def test_actual_durable_chain_produces_source_supported_report(self):
        host = self.host
        await host.engine.start()
        host.accepting = True
        receipt = await host.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
            idempotency_key='one', time_window=self.case['time_window'])
        task = receipt['task_id']
        result = await host.engine.run(task, 'p')
        self.assertEqual(result.execution_status, 'completed')
        view = await host.view(task, 'p')
        self.assertEqual(view['investigation_outcome'], 'root_cause_supported')
        self.assertEqual(len(view['evidence']), 6)
        self.assertEqual(len(view['models']), 4)
        self.assertEqual(view['report']['body']['body']['supported_root_causes'][0]['cause_id'], CASES[0].cause)

    async def test_api_admission_history_report_cancel_and_auth(self):
        from agent_task_platform.product.api import create_app
        app = create_app(self.host)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
                self.assertEqual((await client.get('/health')).status_code, 401)
                client.headers['Authorization'] = 'Bearer ' + self.config.api_token
                self.assertTrue((await client.get('/health')).json()['ready'])
                event = dict(project_id='p', snapshot='incident', incident=self.case['incident'],
                             idempotency_key='api', time_window=self.case['time_window'])
                receipt = await client.post('/events', json=event)
                self.assertEqual(receipt.status_code, 202, receipt.text)
                task = receipt.json()['task_id']
                duplicate = await client.post('/events', json=event)
                self.assertEqual(duplicate.json()['task_id'], task)
                async with asyncio.timeout(5):
                    while True:
                        view = (await client.get(f'/tasks/{task}', params={'project_id': 'p'})).json()
                        if view['execution_status'] == 'completed':
                            break
                        await asyncio.sleep(.01)
                self.assertEqual(len(view['tools']), 6)
                self.assertEqual(len(view['evidence']), 6)
                self.assertIn('Source-supported cause', (await client.get(f'/tasks/{task}/report', params={'project_id': 'p'})).text)
                self.assertEqual(len((await client.get('/tasks', params={'project_id': 'p'})).json()), 1)
                self.assertEqual((await client.get(f'/tasks/{task}', params={'project_id': 'other'})).status_code, 404)
                self.assertEqual((await client.post(f'/tasks/{task}/cancel', params={'project_id': 'p'})).status_code, 200)
                event['incident'] = 'different'
                self.assertEqual((await client.post('/events', json=event)).status_code, 409)
                self.assertEqual((await client.post('/events', content='x' * 9000)).status_code, 413)

    async def test_runtime_never_starts_thread_after_preparation(self):
        with patch('threading.Thread.start', side_effect=AssertionError('runtime thread start')):
            await self.host.start()
            result = await self.host.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
                idempotency_key='threads', time_window=self.case['time_window'])
            async with asyncio.timeout(5):
                while (await self.host.view(result['task_id'], 'p'))['execution_status'] == 'running':
                    await asyncio.sleep(.01)
            await self.host.close()
            await self.host.close()

    async def test_shutdown_waiter_cancel_does_not_cancel_resource_owner(self):
        await self.host.start()
        entered, release = asyncio.Event(), asyncio.Event()
        close = self.host.engine.shutdown
        async def blocked():
            entered.set()
            await release.wait()
            await close()
        with patch.object(self.host.engine, 'shutdown', side_effect=blocked):
            waiter = asyncio.create_task(self.host.close())
            await entered.wait()
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            self.assertFalse(self.host._closing.cancelled())
            release.set()
            await self.host.close()
        self.assertEqual(self.host.db.close_status['state'], 'CLOSED')

    async def test_fake_model_cannot_invent_causal_report_without_acquired_replay(self):
        from agent_task_platform.models.contracts import ModelResponse, Usage
        from agent_task_platform.domain.types import canonical_json
        import json
        reference = self.host.adapter.complete
        async def forged(request, cancel):
            response = await reference(request, cancel)
            decision = json.loads(response.text)
            if decision['type'] == 'report':
                decision['body']['supported_root_causes'][0]['verification_refs'] = ['f' * 64]
                return ModelResponse(canonical_json(decision), Usage())
            return response
        self.host.adapter.complete = forged
        await self.host.engine.start()
        self.host.accepting = True
        receipt = await self.host.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
            idempotency_key='forged', time_window=self.case['time_window'])
        result = await self.host.engine.run(receipt['task_id'], 'p')
        self.assertEqual(result.execution_status, 'failed')
        self.assertIsNone((await self.host.view(receipt['task_id'], 'p'))['report'])

    async def test_reopen_resumes_saved_result_without_second_model_or_tool_execution(self):
        from agent_task_platform.domain.errors import StorageUnavailable
        host = self.host
        original = host.engine.boundary
        async def pause(name, task):
            if name == 'after_result':
                host.engine._stop.set()
            await original(name, task)
        host.engine.boundary = pause
        await host.engine.start()
        host.accepting = True
        receipt = await host.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
            idempotency_key='recover', time_window=self.case['time_window'])
        task = receipt['task_id']
        result = await host.engine.run(task, 'p')
        self.assertEqual(result.execution_status, 'running')
        self.assertEqual(host.adapter.calls, 1)
        await host.close()
        new = preloop(lambda: ProductHost(self.config, adapter=ReferencePolicy(), counter=ReferenceCounter(), offline=True))()
        self.addAsyncCleanup(new.close)
        await new.start()
        async with asyncio.timeout(5):
            while True:
                view = await new.view(task, 'p')
                if view['execution_status'] == 'completed':
                    break
                self.assertIsNone(new._error)
                await asyncio.sleep(.01)
        self.assertEqual(new.adapter.calls, 3)  # Saved plan response was reused.
        self.assertEqual(len(view['models']), 4)
        self.assertEqual(len(view['tools']), 6)
        again = await new.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
            idempotency_key='recover', time_window=self.case['time_window'])
        self.assertEqual(again['task_id'], task)

    async def test_model_intent_without_result_is_not_replayed_on_reopen(self):
        host = self.host
        async def pause(name, task):
            if name == 'after_intent':
                host.engine._stop.set()
                host.engine.io.stop_accepting()
        host.engine._boundary_hook = pause
        await host.engine.start()
        host.accepting = True
        receipt = await host.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
            idempotency_key='unknown', time_window=self.case['time_window'])
        task = receipt['task_id']
        await host.engine.run(task, 'p')
        self.assertEqual(host.adapter.calls, 0)
        await host.close()
        new = preloop(lambda: ProductHost(self.config, adapter=ReferencePolicy(), counter=ReferenceCounter(), offline=True))()
        self.addAsyncCleanup(new.close)
        await new.start()
        async with asyncio.timeout(5):
            while True:
                view = await new.view(task, 'p')
                if view['execution_status'] not in ('running', 'queued'):
                    break
                await asyncio.sleep(.01)
        self.assertEqual(new.adapter.calls, 0)
        self.assertNotEqual(view['execution_status'], 'completed')

    async def test_cancel_active_model_preserves_terminal_and_joins_request(self):
        host = self.host
        entered, ended = asyncio.Event(), asyncio.Event()
        async def block(request, cancel):
            entered.set()
            try:
                await asyncio.Future()
            finally:
                ended.set()
        host.adapter.complete = block
        await host.start()
        receipt = await host.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
            idempotency_key='cancel-active', time_window=self.case['time_window'])
        await asyncio.wait_for(entered.wait(), 3)
        await host.cancel(receipt['task_id'], 'p')
        async with asyncio.timeout(5):
            while True:
                view = await host.view(receipt['task_id'], 'p')
                if view['execution_status'] == 'cancelled' and ended.is_set():
                    break
                await asyncio.sleep(.01)
        self.assertIsNone(view['report'])
        self.assertEqual(len(view['models']), 1)

    async def test_real_profile_missing_usage_retains_input_and_output_reservations(self):
        from agent_task_platform.models.contracts import ModelResponse, Usage
        await self.host.close()
        reference = ReferencePolicy()
        adapter = type('ProviderDouble', (), {})()
        async def complete(request, cancel):
            response = await reference.complete(request, cancel)
            return ModelResponse(response.text, Usage(source='unknown'))
        adapter.complete = complete
        host = preloop(lambda: ProductHost(self.config, adapter=adapter, counter=ReferenceCounter(), offline=False))()
        self.addAsyncCleanup(host.close)
        await host.engine.start()
        host.accepting = True
        receipt = await host.submit(project_id='p', snapshot='incident', incident=self.case['incident'],
            idempotency_key='missing-usage', time_window=self.case['time_window'])
        result = await host.engine.run(receipt['task_id'], 'p')
        self.assertEqual(result.execution_status, 'completed')
        budget = {row['resource']: row for row in (await host.view(receipt['task_id'], 'p'))['budget']}
        for resource in ('input_tokens', 'output_tokens'):
            self.assertEqual(budget[resource]['settled_amount'], 0)
            self.assertGreater(budget[resource]['outstanding_reserved'], 0)


class MaintenanceTests(unittest.TestCase):
    def test_backup_restore_and_running_instance_refusal(self):
        from agent_task_platform.product.maintenance import backup, restore
        from agent_task_platform.persistence.database import Database
        from agent_task_platform.persistence.repositories import TaskRepository
        from agent_task_platform.domain.errors import InstanceLocked, InvalidInput
        import os
        with TemporaryDirectory() as root:
            root = Path(root)
            data = root / 'data'
            db = Database(data / 'runtime.db')
            TaskRepository(db).register_project('project', 'p')
            try:
                with self.assertRaises(InstanceLocked):
                    backup(data, root / 'live.zip')
            finally:
                db.close()
            result = backup(data, root / 'backup.zip')
            self.assertFalse(result['credentials_included'])
            os.rename(data, root / 'original')
            self.assertTrue(restore(root / 'backup.zip', data)['restored'])
            recovered = Database(data / 'runtime.db')
            try:
                with recovered.read() as conn:
                    self.assertEqual(conn.execute('SELECT project_id FROM projects').fetchone()[0], 'p')
            finally:
                recovered.close()
            with self.assertRaises(InvalidInput):
                restore(root / 'backup.zip', data)

    def test_deployment_directories_cannot_be_selected(self):
        from agent_task_platform.product.config import local_path
        from agent_task_platform.domain.errors import InvalidInput
        for path in ('/opt/atp', '/var/lib/atp/data', '/run/atp/channel'):
            with self.assertRaises(InvalidInput):
                local_path(path)

