import asyncio
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from agent_task_platform.domain.errors import Conflict,SchemaError,NotFound
from agent_task_platform.domain.types import TaskInput,canonical_json
from agent_task_platform.persistence.database import Database
from agent_task_platform.tools.snapshots import SnapshotRepository
from agent_task_platform.tools.contracts import ToolError
from runtime_bootstrap import prepared_engine as RuntimeEngine
from agent_task_platform.runtime.decisions import validate_decision,DecisionError
from tool_support import ToolControl,step,PLAN
from test_tools_processes import drive


class ToolIntegrityTests(unittest.IsolatedAsyncioTestCase):
    async def test_source_evidence_and_context_are_immutable_and_cross_task_refs_refused(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                await c.run()
                await c.engine.shutdown()  # Independent persistence integrity phase.
                for table in ('evidence','task_evidence','context_evidence','tool_budget_ledger'):
                    def change(conn):conn.execute('UPDATE '+table+' SET '+ ('content=\'changed\'' if table=='evidence' else 'task_id=\'missing\''));return {}
                    with self.subTest(table=table),self.assertRaises(Conflict):c.db.command('tamper-'+table,'test_immutable',{},change)
                other=c.repo.tasks.submit('submit-other',TaskInput('p','other','Unrelated task')).result['task_id']
                evidence=c.scalar('SELECT evidence_id FROM evidence LIMIT 1')
                attempt=c.scalar('SELECT attempt_id FROM tool_attempts LIMIT 1')
                def steal(conn):conn.execute('INSERT INTO task_evidence VALUES(?,?,?,0)',(other,evidence,attempt));return {}
                with self.assertRaises(Conflict):c.db.command('steal','test_fk',{},steal)
                with self.assertRaises(NotFound):SnapshotRepository(c.db).get(c.snapshot,'other')
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_snapshot_identity_stable_and_acquisition_is_task_specific(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                await c.run()
                await c.engine.shutdown()  # Independent snapshot repository phase.
                snap=SnapshotRepository(c.db).import_snapshot('duplicate-import','p',Path(root)/'source',Path(root)/'store',
                    {'code/gateway.cpp':'code','config/service.yaml':'config','logs/app.jsonl':'log'},reviewed=True)
                self.assertEqual(snap.result['snapshot_id'],c.snapshot)
                other=c.repo.tasks.submit('other',TaskInput('p','other','Another investigation',snapshot_refs=(c.snapshot,))).result['task_id']
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM task_evidence WHERE task_id=?',(other,)),0)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
            finally:await c.close()

    async def test_report_reference_wrong_type_and_full_shape_are_strict(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                report=json.loads(c.report)
                for bad in ([{}],['not-hash'],[],[True]):
                    report['body']['observed_facts'][0]['evidence_refs']=bad
                    with self.subTest(refs=bad),self.assertRaises(DecisionError):validate_decision(canonical_json(report),has_plan=True,scope=report['body']['scope'],tool_enabled=True)
            finally:await c.close()

    async def test_model_sensitive_body_not_saved_or_forwarded(self):
        from agent_task_platform.models.contracts import FakeTokenCounter
        from agent_task_platform.tools.context import build_tool_input
        from tool_support import SCOPE
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            bad='ATP_PRIVATE_CANARY_DO_NOT_EXPORT'
            initial=build_tool_input(SCOPE,None,c.snapshot,[],[])
            c.gateway.counter=c.counter=FakeTokenCounter(((initial,100),),((bad,100),))
            c.fake.steps=(step(bad),)
            try:
                self.assertEqual((await c.run()).execution_status,'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'SENSITIVE_CONTENT_REJECTED')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM runtime_results'),0)
                self.assertIsNone(c.repo.budget.cost_summary(c.task,'p')['total_amount'])
                with c.db.read() as conn:
                    for row in conn.execute('SELECT payload_json FROM events'):
                        self.assertNotIn(bad,row[0])
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_whole_batch_invalid_second_action_is_persistently_rejected(self):
        from tool_support import ACTIONS
        actions=ACTIONS[:1]+[dict(tool_name='read_config',args=dict(path='code/gateway.cpp',start_line=1,end_line=2))]
        with TemporaryDirectory() as root:
            c=ToolControl(root,actions=actions)
            try:
                self.assertEqual((await c.run()).execution_status,'failed')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_rejections'),2)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),0)
                self.assertEqual(c.scalar('SELECT SUM(amount) FROM tool_budget_ledger'),None)
                self.assertEqual(c.scalar("SELECT COUNT(*) FROM tool_rejections WHERE state='rejected'"),2)
            finally:await c.close()

    async def test_task_time_window_and_log_read_bypass_are_enforced(self):
        from tool_support import ACTIONS
        for label,actions,window in (
            ('window',ACTIONS,(90,110)),
            ('generic-reader',[dict(tool_name='read_file',args=dict(path='logs/app.jsonl',start_line=1,end_line=1))],None)):
            with self.subTest(case=label),TemporaryDirectory() as root:
                c=ToolControl(root,actions=actions,time_window=window)
                try:
                    self.assertEqual((await c.run()).execution_status,'failed')
                    self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'TOOL_FORBIDDEN')
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),0)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
                finally:await c.close()

    async def test_shutdown_tool_wait_is_not_user_cancel_and_can_recover(self):
        from test_tools_processes import probe_launch
        c=None
        async def hook(name,task):
            if name=='tool_after_start':c.engine._stop.set()
        with TemporaryDirectory() as root:
            c=ToolControl(root,hook=hook)
            try:
                with probe_launch('hang',first_only=True):
                    result=await asyncio.wait_for(c.run(),10)
                self.assertEqual(result.execution_status,'running')
                self.assertIsNone(result.cancel_requested_at_us)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
                await c.engine.shutdown()
                c.engine=RuntimeEngine(c.repo,c.gateway)
                await c.engine.start()
                self.assertEqual((await drive(c,asyncio.create_task(c.engine.run(c.task,'p')))).execution_status,'completed')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),4)
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()


class ToolMigrationTests(unittest.TestCase):
    def test_003_to_004_atomic_upgrade_checksums_and_foreign_keys(self):
        for interrupt in (False,True):
            with self.subTest(interrupt=interrupt),TemporaryDirectory() as root:
                path=Path(root)/'migrate.db';checks=[]
                with sqlite3.connect(path) as conn:
                    for version,name in enumerate(('001_control.sql','002_runtime.sql','003_runtime_loop.sql'),1):
                        text=(Path('agent_task_platform/persistence/migrations')/name).read_text()
                        check=hashlib.sha256(text.encode()).hexdigest();checks.append(check)
                        conn.executescript(text);conn.execute('INSERT INTO schema_version VALUES(?,?,0)',(version,check));conn.commit()
                def fault(phase,version):
                    if interrupt and phase=='before_migration_commit' and version=='4':raise RuntimeError('interrupt 004')
                if interrupt:
                    with self.assertRaises(RuntimeError):Database(path,fault_hook=fault)
                    with sqlite3.connect(path) as conn:
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM schema_version').fetchone()[0],3)
                        self.assertIsNone(conn.execute("SELECT 1 FROM sqlite_master WHERE name='evidence'").fetchone())
                db=Database(path)
                try:
                    with db.read() as conn:
                        self.assertEqual([r[0] for r in conn.execute('SELECT migration_hash FROM schema_version WHERE version<=3 ORDER BY version')],checks)
                        self.assertEqual([r[0] for r in conn.execute('SELECT version FROM schema_version ORDER BY version')],[1,2,3,4,5,6,7,8])
                        self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
                        self.assertEqual(conn.execute('PRAGMA integrity_check').fetchone()[0],'ok')
                    def invalid(conn):conn.execute("INSERT INTO task_tool_policy VALUES('missing','other','missing',12)");return {}
                    with self.assertRaises(Conflict):db.command('invalid','test_foreign_key',{},invalid)
                finally:db.close()
