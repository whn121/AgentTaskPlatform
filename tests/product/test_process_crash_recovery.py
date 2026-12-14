"""Real process death, real SQLite and recovery; simulated provider and tools."""
import asyncio
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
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

# The fixture forbids tool signals. Keep the real call only for this child's self-kill.
_SELF_KILL = os.kill


def fixture(root, *, setup=False):
    case_root = root / 'case'
    manifest = root / 'fixture.json'
    if setup:
        generated = generate(CASES[0], case_root)
        manifest.write_text(json.dumps({key: generated[key] for key in ('files', 'incident', 'time_window')}))
    case = json.loads(manifest.read_text())
    config = ProductConfig(root / 'runtime',
        (SnapshotConfig('incident', 'p', case_root / 'public', case['files'], True),),
        api_token='offline-test-token-not-a-real-secret')
    return config, dict(project_id='p', snapshot='incident', incident=case['incident'],
        time_window=case['time_window'], idempotency_key='same-event')


class ObservedProvider(ReferencePolicy):
    def __init__(self, path):
        super().__init__()
        self.path = path

    async def complete(self, request, cancel):
        # Append an observation outside SQLite. This is not a real provider charge;
        # it records the simulated external call with a different durability boundary.
        with self.path.open('a', encoding='utf-8') as file:
            file.write(request.attempt_id + '\n')
            file.flush()
            os.fsync(file.fileno())
        return await super().complete(request, cancel)


def cut(label):
    print('durable-boundary:' + label, flush=True)
    _SELF_KILL(os.getpid(), signal.SIGKILL)


def crash_child(root, window):
    config, event = fixture(root)
    with SimulatedTools():
        host = ProductHost(config, offline=True, adapter=ObservedProvider(root / 'observed'), counter=ReferenceCounter())

        async def run():
            if window == 'lost_receipt':
                # Do not let the dispatcher start a model call before the single targeted cut.
                await host.engine.start()
                host.accepting = True
                app = create_app(host)

                async def before_reply(scope, receive, send):
                    async def intercept(message):
                        if message['type'] == 'http.response.start' and message['status'] == 202:
                            cut(window)
                        await send(message)
                    await app(scope, receive, intercept)

                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=before_reply),
                        base_url='http://test', headers={'Authorization': 'Bearer ' + config.api_token}) as client:
                    await client.post('/events', json=event)
            else:
                async def stop(label, _):
                    if label == window:
                        cut(label)
                host.engine._boundary_hook = stop
                await host.start()
                await host.submit(**event)
                await asyncio.sleep(10)
            raise AssertionError('crash boundary was not reached: ' + window)

        asyncio.run(run())


@unittest.skipUnless(sys.platform == 'linux', 'uses real SIGKILL and Linux SQLite host locking')
class ProcessCrashRecovery(unittest.IsolatedAsyncioTestCase):
    async def check_window(self, window, before_calls, after_calls, expected):
        with TemporaryDirectory(prefix='atp-process-crash-') as name:
            root = Path(name)
            config, event = fixture(root, setup=True)
            command = [sys.executable, '-B', str(Path(__file__).resolve()), '--crash', name, window]
            repo = Path(__file__).resolve().parents[2]
            env = dict(os.environ, PYTHONPATH=os.pathsep.join(map(str, (repo, repo / 'tests/control'))))
            child = await asyncio.to_thread(subprocess.run, command, cwd=repo, env=env,
                                            capture_output=True, text=True, timeout=18)
            self.assertEqual(child.returncode, -signal.SIGKILL, (child.stdout, child.stderr))
            self.assertIn('durable-boundary:' + window, child.stdout)
            path = root / 'observed'
            observed = lambda: path.read_text().splitlines() if path.exists() else []
            prior = observed()
            self.assertEqual(len(prior), before_calls)
            with sqlite3.connect(config.data_dir / 'runtime.db') as conn:
                [(task,)] = conn.execute('SELECT task_id FROM tasks').fetchall()

            self.enterContext(SimulatedTools())
            adapter = ObservedProvider(path)
            host = preloop(ProductHost)(config, offline=True, adapter=adapter, counter=ReferenceCounter())
            try:
                await host.start()
                duplicate = await host.submit(**event)
                self.assertEqual(duplicate, dict(task_id=task, duplicate=True))
                async with asyncio.timeout(12):
                    while True:
                        view = await host.view(task, 'p')
                        if view['execution_status'] not in ('running', 'queued'):
                            break
                        self.assertIsNone(host._error)
                        await asyncio.sleep(.025)
                self.assertEqual(view['execution_status'], expected, view)
                self.assertEqual(len(observed()), after_calls)
                self.assertEqual(len(set(observed())), after_calls, 'an observed attempt was replayed')
                if expected == 'completed':
                    self.assertIsNotNone(view['report'])
                    if window == 'lost_receipt':
                        self.assertEqual(sum(row['event_type'] == 'runtime_claim_recovered' for row in view['events']), 1)
                else:
                    self.assertIsNone(view['report'])
                    self.assertEqual(view['error_code'], 'MODEL_RESULT_UNKNOWN')
                    self.assertEqual([(row['dispatch_state'], row['completion_state']) for row in view['models']],
                                     [('unknown', 'interrupted')])
            finally:
                await host.close()

    async def test_lost_receipt_keeps_original_task(self):
        await self.check_window('lost_receipt', 0, 4, 'completed')

    async def test_durable_intent_is_not_permission_to_replay(self):
        await self.check_window('after_intent', 0, 0, 'failed')

    async def test_external_call_without_result_is_not_replayed(self):
        await self.check_window('after_adapter', 1, 1, 'failed')

    async def test_durable_result_is_reused_after_process_death(self):
        await self.check_window('after_result', 1, 4, 'completed')


if __name__ == '__main__':
    if len(sys.argv) == 4 and sys.argv[1] == '--crash':
        crash_child(Path(sys.argv[2]), sys.argv[3])
    else:
        unittest.main()
