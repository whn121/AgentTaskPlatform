"""UI boundary and real API flow, with explicitly synthetic execution fixtures."""
import asyncio
import json
import unittest
import httpx
import test_product as product


class UITests(unittest.IsolatedAsyncioTestCase):
    setUp = product.ProductTests.setUp

    async def test_public_shell_keeps_all_business_endpoints_authenticated(self):
        from agent_task_platform.product.api import create_app
        app = create_app(self.host)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
                for path in ('/ui', '/ui/app.js', '/ui/style.css'):
                    result = await client.get(path)
                    self.assertEqual(result.status_code, 200)
                    self.assertIn("default-src 'none'", result.headers['content-security-policy'])
                    self.assertNotIn(self.config.api_token, result.text)
                for path in ('/system', '/health', '/snapshots', '/tasks?project_id=p', '/openapi.json'):
                    self.assertEqual((await client.get(path)).status_code, 401)
                self.assertEqual((await client.post('/ui')).status_code, 401)
                client.headers['Authorization'] = 'Bearer '+self.config.api_token
                system = (await client.get('/system')).json()
                self.assertFalse(system['model']['verified'])
                self.assertEqual(len(system['sources']), 5)
                self.assertTrue(all(s['connection'] == 'unverified' for s in system['sources']))
                self.assertNotIn(self.config.api_token, json.dumps(system))
                receipt = await client.post('/events', json=dict(project_id='p', snapshot='incident',
                    incident=self.case['incident'], idempotency_key='ui-flow', time_window=self.case['time_window'],
                    incident_scope=dict(service='sample')))
                self.assertEqual(receipt.status_code, 202)
                task = receipt.json()['task_id']
                async with asyncio.timeout(10):
                    while True:
                        view = (await client.get('/tasks/'+task, params={'project_id':'p'})).json()
                        if view['execution_status'] not in ('queued','running'):
                            break
                        await asyncio.sleep(.01)
                self.assertEqual(view['execution_status'], 'completed')
                self.assertTrue(view['evidence'])
                self.assertTrue(view['report']['body']['body']['supported_root_causes'])
                self.assertIn('Source-supported cause', (await client.get('/tasks/'+task+'/report', params={'project_id':'p'})).text)
                self.assertEqual((await client.get('/tasks', params={'project_id':'p'})).json()[0]['task_id'], task)
                self.assertEqual((await client.get('/tasks/'+task, params={'project_id':'other'})).status_code, 404)
