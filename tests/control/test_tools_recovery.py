import asyncio
import json
import os
from pathlib import Path
import selectors
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from agent_task_platform.tools.process_identity import alive
from agent_task_platform.tools.runner import active_group
from tool_support import ToolControl,step
from test_tools_processes import drive


class ToolRecoveryTests(unittest.TestCase):
    def crash_window(self,boundary):
        for repeat in range(10):
            with self.subTest(boundary=boundary,repeat=repeat),TemporaryDirectory() as root:
                child=subprocess.Popen([sys.executable,'-B','tests/control/tool_runtime_crash_child.py',root,boundary],
                    stdout=subprocess.PIPE,stderr=subprocess.PIPE,stdin=subprocess.PIPE,
                    env=os.environ|{'PYTHONPATH':str(Path.cwd())})
                try:
                    with selectors.DefaultSelector() as selector:
                        selector.register(child.stdout,selectors.EVENT_READ)
                        ready=selector.select(15)
                    if not ready or child.stdout.readline().strip()!=b'at-boundary':
                        child.kill();_,err=child.communicate(timeout=5)
                        self.fail('missing barrier '+err.decode())
                    child.kill();child.communicate(timeout=5)
                    self.assertLess(child.returncode,0)
                    c=ToolControl(root,reopen=True)
                    c.fake.steps=(step(c.report),)
                    async def recover():
                        try:
                            before=c.scalar('SELECT COUNT(*) FROM evidence')
                            self.assertEqual(before,2 if boundary=='tool_after_commit' else 0)
                            result=await drive(c,asyncio.create_task(c.run()))
                            self.assertEqual(result.execution_status,'completed')
                            self.assertEqual(len(c.fake.receipts),1)
                            count=4 if boundary in ('tool_after_intent','tool_after_start','tool_after_return') else 3
                            self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),count)
                            self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
                            self.assertEqual(c.scalar('SELECT COUNT(*) FROM task_evidence'),5)
                            self.assertEqual(c.scalar('SELECT SUM(amount) FROM tool_budget_ledger'),count)
                            self.assertEqual(c.repo.tasks.check_invariants(),[])
                            self.assertTrue(all(s['state']=='free' for s in c.repo.tasks.slots()))
                            for row in c.engine.tools.repo.processes(c.task,'p'):
                                if row['identity_json']:
                                    proc=json.loads(row['identity_json'])
                                    self.assertFalse(alive(proc['worker']))
                                    self.assertFalse(alive(proc['supervisor']))
                                    self.assertFalse(active_group(proc['pgid']))
                        finally:await c.close()
                    asyncio.run(recover())
                finally:
                    if child.poll() is None:child.kill();child.communicate(timeout=5)

    def test_reserved_before_exec_recovers_same_attempt(self):self.crash_window('tool_after_prepare')
    def test_spawn_before_request_lifecycle_lock_closes_crash_gap(self):self.crash_window('tool_after_exec')
    def test_worker_before_identity_commit_cleans_before_reserved_resume(self):self.crash_window('tool_before_identity')
    def test_intent_before_go_new_attempt_preserves_count(self):self.crash_window('tool_after_intent')
    def test_parent_death_during_tool_execution(self):self.crash_window('tool_after_start')
    def test_tool_return_before_transaction_replays_only_uncommitted_action(self):self.crash_window('tool_after_return')
    def test_committed_observation_and_evidence_never_reexecute(self):self.crash_window('tool_after_commit')
