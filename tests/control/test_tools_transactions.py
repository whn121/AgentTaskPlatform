import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from agent_task_platform.domain.errors import CommitUnknown,Conflict
from runtime_bootstrap import prepared_engine as RuntimeEngine
from agent_task_platform.models.contracts import FakeTokenCounter
from agent_task_platform.tools.contracts import ToolError
from tool_support import ToolControl,step,PLAN
from test_tools_processes import drive


class ToolTransactionTests(unittest.IsolatedAsyncioTestCase):
    async def test_observation_evidence_checkpoint_atomic_rollback_and_lost_receipt(self):
        for phase in ('before_commit','after_commit_before_receipt'):
            with self.subTest(phase=phase),TemporaryDirectory() as root:
                c=None;command=None
                async def hook(name,task):
                    nonlocal command
                    if name=='tool_after_return' and command is None:
                        current=c.engine.tools.repo.current(task,'p')
                        command=c.engine.tools.command(current['attempt']['attempt_id'],'observation')
                        def fault(point,cmd):
                            if point==phase and cmd==command:raise RuntimeError('synthetic tool commit failure')
                        c.db.fault_hook=fault
                c=ToolControl(root,hook=hook)
                try:
                    with self.assertRaises((RuntimeError,CommitUnknown)):await c.run()
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0 if phase=='before_commit' else 2)
                    self.assertEqual(c.scalar("SELECT COUNT(*) FROM tool_actions WHERE state='completed'"),0 if phase=='before_commit' else 1)
                    c.db.fault_hook=None
                    receipt=c.db.reconcile(command)
                    self.assertEqual(receipt is not None,phase=='after_commit_before_receipt')
                    await c.engine.shutdown()
                    c.engine=RuntimeEngine(c.repo,c.gateway)
                    c.engine._boundary_hook=None
                    await c.engine.start()
                    result=await drive(c,asyncio.create_task(c.engine.run(c.task,'p')))
                    self.assertEqual(result.execution_status,'completed')
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),4 if phase=='before_commit' else 3)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
                    self.assertEqual(c.repo.tasks.check_invariants(),[])
                finally:
                    c.db.fault_hook=None;await c.close()

    async def test_duplicate_invocation_and_result_have_no_second_execution_or_acquisition(self):
        c=None;prepare=None;verified=None
        async def hook(name,task):
            nonlocal prepare,verified
            if name=='tool_after_prepare' and prepare is None:
                current=c.engine.tools.repo.current(task,'p')
                attempt=current['attempt']
                prepare=dict(command_id=c.engine.tools.command(attempt['invocation_id'],'prepare'),task_id=task,project_id='p',
                    action_id=current['action']['action_id'],expected_version=c.repo.tasks.get(task,'p').version-1,invocation_id=attempt['invocation_id'])
                self.assertTrue((await c.engine.io.call(c.engine.tools.repo.prepare, **prepare)).replayed)
        with TemporaryDirectory() as root:
            c=ToolControl(root,hook=hook)
            original=c.engine.tools.repo.commit
            work=c.engine.io._work
            captured=[]
            def capture(owner,fn,args,kwargs):
                if fn==original:captured.append((args,kwargs))
                return work(owner,fn,args,kwargs)
            try:
                with patch.object(c.engine.io,'_work',side_effect=capture):
                    self.assertEqual((await c.run()).execution_status,'completed')
                cp=c.repo.snapshot(c.task,'p')['checkpoint']
                # Replay persistence after the Runtime releases Database ownership.
                await c.engine.shutdown()
                for args,kwargs in captured[:]:
                    self.assertTrue(original(*args,**kwargs).replayed)
                    different=('duplicate-'+args[3],)+args[1:]
                    self.assertTrue(original(*different,**kwargs).result['replayed_result'])
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),3)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM task_evidence'),5)
                self.assertEqual(c.repo.snapshot(c.task,'p')['checkpoint'],cp)
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_cancel_before_observation_commit_rejects_all_late_evidence(self):
        c=None;cancelled=False
        async def hook(name,task):
            nonlocal cancelled
            if name=='tool_after_return' and not cancelled:
                cancelled=True;c.repo.tasks.request_cancel('cancel',task,'p')
        with TemporaryDirectory() as root:
            c=ToolControl(root,hook=hook)
            try:
                self.assertEqual((await c.run()).execution_status,'cancelled')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),1)
                cp=c.repo.snapshot(c.task,'p')['checkpoint']
                self.assertEqual(cp['terminal']['execution_status'],'cancelled')
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_forged_report_reference_rejected_even_if_valid_shape(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            report=json.loads(c.report);report['body']['observed_facts'][0]['evidence_refs']=['f'*64]
            bad=json.dumps(report,separators=(',',':'))
            old=c.counter
            # Same frozen input fixtures, adding only a private output fixture.
            from agent_task_platform.tools.context import build_tool_input
            from tool_support import SCOPE
            inputs=[build_tool_input(SCOPE,None,c.snapshot,[],[]),build_tool_input(SCOPE,json.loads(PLAN),c.snapshot,[],[]),
                    build_tool_input(SCOPE,json.loads(PLAN),c.snapshot,c.views,['inspect'])]
            c.counter=c.gateway.counter=FakeTokenCounter(tuple((i,100) for i in inputs),((PLAN,100),(c.act,100),(bad,100)))
            c.fake.steps=(step(PLAN),step(c.act),step(bad))
            try:
                self.assertEqual((await c.run()).execution_status,'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'REPORT_VALIDATION_FAILED')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_hash_replacement_after_import_refuses_source_without_evidence(self):
        c=None;changed=False
        async def hook(name,task):
            nonlocal changed
            if name=='tool_after_prepare' and not changed:
                changed=True
                from pathlib import Path
                path=Path(c.snap['root_ref'])/'code/gateway.cpp'
                path.chmod(0o600);path.write_text('replacement with same authorized name\n');path.chmod(0o400)
        with TemporaryDirectory() as root:
            c=ToolControl(root,hook=hook)
            try:
                self.assertEqual((await c.run()).execution_status,'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'SOURCE_CHANGED')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
            finally:await c.close()

    async def test_path_replacement_symlink_never_reads_external_canary(self):
        c=None;changed=False
        async def hook(name,task):
            nonlocal changed
            if name=='tool_after_prepare' and not changed:
                changed=True
                path=Path(c.snap['root_ref'])/'code/gateway.cpp'
                path.parent.chmod(0o700)
                path.unlink()
                path.symlink_to(Path(root)/'private_external.txt')
        with TemporaryDirectory() as root:
            (Path(root)/'private_external.txt').write_text('ATP_PRIVATE_CANARY_OUTSIDE')
            c=ToolControl(root,hook=hook)
            try:
                self.assertEqual((await c.run()).execution_status,'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'SOURCE_UNAVAILABLE')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),1)
                for event in c.repo.tasks.events(c.task,'p',limit=500):self.assertNotIn('ATP_PRIVATE_CANARY',event['payload_json'])
            finally:await c.close()
