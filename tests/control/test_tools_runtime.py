import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from agent_task_platform.runtime.checkpoints import Checkpoint, CheckpointError
from agent_task_platform.runtime.tool_checkpoints import ToolCheckpoint, decode_checkpoint
from agent_task_platform.tools.contracts import ToolError
from agent_task_platform.domain.types import BudgetLimits
from tool_support import ToolControl, ACTIONS


class ToolLoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_actual_plan_act_three_tools_report(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                result=await asyncio.wait_for(c.run(),15)
                self.assertEqual((result.execution_status,result.investigation_outcome),('completed','insufficient_evidence'))
                self.assertEqual(len(c.fake.receipts),3)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),3)
                self.assertEqual(c.scalar('SELECT SUM(amount) FROM tool_budget_ledger'),3)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM task_evidence'),5)
                self.assertEqual(c.scalar("SELECT COUNT(*) FROM tool_actions WHERE state='completed'"),3)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM context_evidence'),5)
                self.assertEqual(c.scalar("SELECT COUNT(*) FROM tool_attempts WHERE cleanup_state='confirmed'"),3)
                cp=c.repo.snapshot(c.task,'p')['checkpoint']
                self.assertEqual(cp['schema_version'],2)
                self.assertEqual(cp['runtime_phase'],'terminal')
                self.assertEqual(cp['actions'],dict(decision_id=None,next_index=None,pending_ids=[]))
                self.assertEqual(c.repo.tasks.check_invariants(),[])
                self.assertTrue(all(s['state']=='free' for s in c.repo.tasks.slots()))
                with c.db.read() as conn:
                    report=json.loads(conn.execute('SELECT body_json FROM reports').fetchone()[0])
                    self.assertEqual(report['body']['observed_facts'][0]['evidence_refs'],[c.views[0]['evidence_id']])
                    for row in conn.execute('SELECT * FROM evidence'):
                        source=(Path(c.snap['root_ref'])/row['source_path']).read_bytes().splitlines(keepends=True)[row['start_line']-1]
                        self.assertEqual(source[row['start_byte']:row['end_byte']].decode(),row['content'])
            finally:await c.close()

    async def test_complete_batch_rejected_before_any_tool(self):
        bad=[dict(tool_name='read_file',args=dict(path='../private/answer.txt',start_line=1,end_line=1))]
        with TemporaryDirectory() as root:
            c=ToolControl(root,actions=ACTIONS[:1]+bad)
            try:
                self.assertEqual((await c.run()).execution_status,'failed')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),0)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'TOOL_FORBIDDEN')
            finally:await c.close()

    async def test_tool_budget_counts_without_spending_model_attempts(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root,budget=BudgetLimits(tool_attempts=1))
            try:
                self.assertEqual((await c.run()).execution_status,'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'BUDGET_EXCEEDED')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),1)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),2)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM task_evidence'),2)
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_unvalidated_dict_cannot_create_evidence(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                with self.assertRaises(ToolError):
                    c.engine.tools.repo.commit('forged',c.task,'p','fabricated',{'ok':True},cleanup_proof={'confirmed':True})
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
            finally:await c.close()

    async def test_cp_v1_does_not_silently_accept_tool_cursor(self):
        gate=asyncio.Event()
        arrived=asyncio.Event()
        async def hook(name,task):
            if name=='tool_after_prepare':
                arrived.set()
                await gate.wait()
        with TemporaryDirectory() as root:
            c=ToolControl(root,hook=hook)
            try:
                op=asyncio.create_task(c.run())
                await asyncio.wait_for(arrived.wait(),5)
                cp=c.repo.snapshot(c.task,'p')['checkpoint']
                self.assertEqual(decode_checkpoint(json.dumps(cp)).payload,cp)
                with self.assertRaises(CheckpointError):Checkpoint(cp)
                invalid=json.loads(json.dumps(cp));invalid['actions']['pending_ids']=[]
                with self.assertRaises(CheckpointError):ToolCheckpoint(invalid)
                gate.set()
                self.assertEqual((await op).execution_status,'completed')
            finally:
                gate.set();await c.close()
