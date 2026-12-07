import asyncio
import json
import os
from pathlib import Path
import selectors
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from loop_support import LoopControl, response, PLAN, REPORT


class LoopCrashTests(unittest.TestCase):
    def run_window(self, boundary):
        for repeat in range(10):
            with self.subTest(boundary=boundary, repeat=repeat), TemporaryDirectory() as root:
                child = subprocess.Popen([sys.executable, '-B', 'tests/control/loop_crash_child.py', root, boundary],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    env=os.environ | {'PYTHONPATH': str(Path.cwd())})
                try:
                    with selectors.DefaultSelector() as selector:
                        selector.register(child.stdout, selectors.EVENT_READ)
                        ready = selector.select(10)
                    if not ready or child.stdout.readline().decode().strip() != 'at-boundary':
                        child.kill()
                        _, stderr = child.communicate(timeout=5)
                        self.fail('missing barrier: ' + stderr.decode())
                    child.kill()
                    child.communicate(timeout=5)
                    self.assertLess(child.returncode, 0)
                    capture = Path(root) / 'capture.jsonl'
                    original = [json.loads(s) for s in capture.read_text().splitlines()] if capture.exists() else []
                    before = 0 if boundary in ('t1_before_begin', 'after_prepare', 'after_intent') else 2 if boundary == 'before_reply' else 1
                    self.assertEqual(len(original), before)
                    # The harness chooses only from persisted phase, never the
                    # observer receipt file, and never resets an in-flight call.
                    c = LoopControl(root, reopen=True)
                    cp = c.repo.snapshot(c.task, 'p')['checkpoint']
                    if cp['plan']['version'] is not None or boundary == 'after_result':
                        c.fake.steps = (response(REPORT),)
                    async def recover():
                        try:
                            result = await c.run()
                            unknown = boundary in ('after_intent', 'after_adapter')
                            self.assertEqual(result.execution_status, 'failed' if unknown else 'completed')
                            self.assertEqual(len(c.fake.receipts), 0 if unknown or boundary == 'before_reply' else 2 - before)
                            self.assertFalse(set(r.attempt_id for r in c.fake.receipts) & set(r['attempt'] for r in original))
                            self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'), 1 if unknown else 2)
                            self.assertEqual(c.scalar('SELECT COUNT(*) FROM plans'), 0 if unknown else 1)
                            self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'), 0 if unknown else 1)
                            if unknown:
                                self.assertEqual(c.scalar('SELECT error_code FROM tasks'), 'MODEL_RESULT_UNKNOWN')
                                self.assertIsNone(c.repo.budget.cost_summary(c.task, 'p')['total_amount'])
                            self.assertEqual(c.repo.tasks.check_invariants(), [])
                            self.assertEqual(c.repo.tasks.slots()[0]['state'], 'free')
                            self.assertEqual(c.repo.snapshot(c.task, 'p')['checkpoint']['round']['allocated_slots'], 1 if unknown else 2)
                            self.assertEqual(len(capture.read_text().splitlines()) if capture.exists() else 0, before)
                        finally:
                            await c.close()
                    asyncio.run(recover())
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.communicate(timeout=5)

    def test_rc01_before_prepare_transaction(self):
        self.run_window('t1_before_begin')

    def test_rc02_reserved_before_dispatch(self):
        self.run_window('after_prepare')

    def test_rc03_intent_before_adapter(self):
        self.run_window('after_intent')

    def test_rc04_returned_before_result(self):
        self.run_window('after_adapter')

    def test_rc05_result_before_acceptance(self):
        self.run_window('after_result')

    def test_rc06_plan_accepted_before_successor(self):
        self.run_window('after_decision')

    def test_rc07_completed_before_reply(self):
        self.run_window('before_reply')
