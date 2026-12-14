"""One API-to-SQLite contract: concurrent replay, scope, reopen, conflict.

Uses the real API, database and task dispatcher; provider and tools are fixtures.
Project scoping here is not multi-principal authorization (one operator token).
"""
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import httpx
from agent_task_platform.evaluation.cases import CASES, generate
from agent_task_platform.evaluation.reference import ReferenceCounter, ReferencePolicy
from agent_task_platform.evaluation.simulation import SimulatedTools
from agent_task_platform.product.api import create_app
from agent_task_platform.product.config import ProductConfig, SnapshotConfig
from agent_task_platform.product.host import ProductHost
from runtime_bootstrap import preloop


class TaskIntakeContract(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = TemporaryDirectory(prefix='atp-task-contract-')
        self.addCleanup(tmp.cleanup)
        self.enterContext(SimulatedTools())
        root = Path(tmp.name)
        self.case = generate(CASES[0], root / 'case')
        self.config = ProductConfig(root / 'runtime', tuple(
            SnapshotConfig(f'snapshot-{project}', project, self.case['public'], self.case['files'], True)
            for project in ('alpha', 'beta')), api_token='offline-test-token-not-a-real-secret')

    def app(self):
        host = preloop(ProductHost)(self.config, adapter=ReferencePolicy(), counter=ReferenceCounter(), offline=True)
        return create_app(host), host

    def client(self, app):
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
            headers={'Authorization': 'Bearer ' + self.config.api_token})

    def event(self, project):
        return dict(project_id=project, snapshot=f'snapshot-{project}', incident=self.case['incident'],
                    idempotency_key='same-key-in-both-projects', time_window=self.case['time_window'])

    async def completed(self, client, project, task):
        async with asyncio.timeout(12):
            while True:
                response = await client.get(f'/tasks/{task}', params={'project_id': project})
                self.assertEqual(response.status_code, 200, response.text)
                view = response.json()
                if view['execution_status'] != 'running':
                    self.assertEqual(view['execution_status'], 'completed', view.get('error_code'))
                    self.assertIsNotNone(view['report'])
                    return view['report']['hash']
                await asyncio.sleep(.025)

    async def test_concurrent_replay_scope_and_reopen(self):
        app, first_host = self.app()
        receipts = {}
        report_hashes = {}
        projects = ('alpha', 'beta')
        async with app.router.lifespan_context(app), self.client(app) as client:
            async with asyncio.timeout(12):
                batch = await asyncio.gather(*(client.post('/events', json=self.event(project))
                                               for project in projects for _ in range(6)))
            for index, project in enumerate(projects):
                replies = batch[index*6:(index+1)*6]
                self.assertEqual([r.status_code for r in replies], [202]*6, [r.text for r in replies])
                views = [r.json() for r in replies]
                self.assertEqual(len({r['task_id'] for r in views}), 1)
                self.assertEqual(sum(r['duplicate'] is False for r in views), 1)
                receipts[project] = views[0]['task_id']
            self.assertNotEqual(receipts['alpha'], receipts['beta'])
            task = receipts['alpha']
            for method, suffix in (('GET', ''), ('GET', '/report'), ('POST', '/cancel')):
                resp = await client.request(method, f'/tasks/{task}{suffix}', params={'project_id': 'beta'})
                self.assertEqual(resp.status_code, 404, resp.text)
            for project in projects:
                report_hashes[project] = await self.completed(client, project, receipts[project])
            self.assertEqual(first_host.adapter.calls, 8)

        reopened, second_host = self.app()
        async with reopened.router.lifespan_context(reopened), self.client(reopened) as client:
            for project in projects:
                original = self.event(project)
                replay = await client.post('/events', json=original)
                self.assertEqual(replay.status_code, 202, replay.text)
                self.assertEqual(replay.json(), {'task_id': receipts[project], 'duplicate': True})
                changed = await client.post('/events', json={**original, 'incident': 'changed content'})
                self.assertEqual(changed.status_code, 409, changed.text)
                history = await client.get('/tasks', params={'project_id': project})
                self.assertEqual(history.status_code, 200, history.text)
                self.assertEqual([row['task_id'] for row in history.json()], [receipts[project]])
                saved_hash = await self.completed(client, project, receipts[project])
                self.assertEqual(saved_hash, report_hashes[project])
            self.assertEqual(second_host.adapter.calls, 0, 'completed work was dispatched after restart')
