import hashlib
import json
import os
from pathlib import Path
import selectors
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent_task_platform.clock import ManualClock
from agent_task_platform.domain.errors import Conflict,SchemaError
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.investigation.context_repository import EvidenceContextRepository
from evidence_context_support import ContextControl


class EvidenceContextMigrationTests(unittest.TestCase):
    def old_schema(self,path):
        root=Path('agent_task_platform/persistence/migrations')
        names=('001_control.sql','002_runtime.sql','003_runtime_loop.sql','004_tools_evidence.sql','005_investigation.sql')
        hashes=[]
        with sqlite3.connect(path) as conn:
            for number,name in enumerate(names,1):
                source=(root/name).read_text();check=hashlib.sha256(source.encode()).hexdigest()
                conn.executescript(source)
                conn.execute('INSERT INTO schema_version VALUES(?,?,0)',(number,check));conn.commit();hashes.append(check)
        return hashes

    def test_005_to_006_preserves_old_migrations_and_foreign_keys(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'old.db';hashes=self.old_schema(path)
            with Database(path) as db:
                with db.read() as conn:
                    self.assertEqual([r[0] for r in conn.execute('SELECT version FROM schema_version ORDER BY version')],[1,2,3,4,5,6,7,8])
                    self.assertEqual([r[0] for r in conn.execute('SELECT migration_hash FROM schema_version WHERE version<=5 ORDER BY version')],hashes)
                    self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
                    self.assertEqual(conn.execute('PRAGMA integrity_check').fetchone()[0],'ok')

    def test_006_failure_rolls_back_every_new_table_and_version(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'old.db';self.old_schema(path)
            def fault(phase,version):
                if phase=='before_migration_commit' and version=='6':raise RuntimeError('006 rollback')
            with self.assertRaises(RuntimeError):Database(path,fault_hook=fault)
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute('SELECT MAX(version) FROM schema_version').fetchone()[0],5)
                self.assertIsNone(conn.execute("SELECT 1 FROM sqlite_master WHERE name='evidence_context_selections'").fetchone())
            Database(path).close()

    def test_006_checksum_tampering_is_rejected(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'db';Database(path).close()
            with sqlite3.connect(path) as conn:conn.execute("UPDATE schema_version SET migration_hash='tampered' WHERE version=6")
            with self.assertRaises(SchemaError):Database(path)

    def test_cross_task_binding_and_unknown_acquisition_fail_foreign_keys(self):
        with TemporaryDirectory() as root:
            c=ContextControl(root)
            try:
                c.collected(last_call=False);c.query();sid=c.selection().result['selection_id']
                statements=[("INSERT INTO evidence_context_bindings VALUES(?,?,?,?)",(c.task,999,sid,'a'*64)),
                            ("INSERT INTO evidence_context_views VALUES(?,?,?,?,?,?)",(sid,c.task,'f'*64,'index_only','{}','a'*64))]
                for n,(sql,args) in enumerate(statements):
                    with self.subTest(n=n),self.assertRaises(Conflict):
                        c.db.command(f'bad-fk:{n}','test_only',{},lambda conn,sql=sql,args=args:(conn.execute(sql,args),{})[1])
                with c.db.read() as conn:self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
            finally:c.close()


class EvidenceContextCrashTests(unittest.TestCase):
    def kill_at(self,root,mode,phase):
        child=subprocess.Popen([sys.executable,'-B',str(Path(__file__).with_name('evidence_context_crash_child.py')),root,mode,phase],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1'))
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout,selectors.EVENT_READ)
                self.assertTrue(selector.select(15),'child did not reach transaction barrier')
            line=child.stdout.readline()
            if not line:self.fail('child failed before barrier: '+child.stderr.read().decode()[-2000:])
            self.assertEqual(json.loads(line)['barrier'],phase)
            child.kill();child.wait(timeout=5);self.assertEqual(child.returncode,-9)
        finally:
            if child.poll() is None:child.kill();child.wait(timeout=5)
            for pipe in (child.stdin,child.stdout,child.stderr):pipe.close()

    def test_context_save_crash_before_after_commit_ten_each(self):
        for phase in ('before_commit','after_commit_before_receipt'):
            for repeat in range(10):
                with self.subTest(phase=phase,repeat=repeat),TemporaryDirectory() as root:
                    c=ContextControl(root);c.collected(last_call=False);c.query();task=c.task
                    c.export_counter(Path(root)/'counter.json');counter=c.counter;profile=c.profile;c.close()
                    self.kill_at(root,'selection',phase)
                    with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
                        runtime=RuntimeRepository(db);contexts=EvidenceContextRepository(db)
                        receipt=db.reconcile('save-selection')
                        self.assertEqual(receipt is None,phase=='before_commit')
                        with db.read() as conn:
                            count=conn.execute('SELECT COUNT(*) FROM evidence_context_selections').fetchone()[0]
                            self.assertEqual(count,0 if phase=='before_commit' else 1)
                            if not count:self.assertEqual(conn.execute('SELECT COUNT(*) FROM evidence_context_views').fetchone()[0],0)
                            query=conn.execute('SELECT query_id FROM evidence_queries').fetchone()[0]
                        runtime.recover_owner('parent-owner',task,'p',expected_version=runtime.tasks.get(task,'p').version)
                        if receipt is None:
                            receipt=contexts.create('finish-selection',task,'p',query,profile=profile,counter=counter)
                        with patch('agent_task_platform.investigation.query.rank',side_effect=AssertionError('no reranking recovery')):
                            saved=contexts.restore(task,'p',receipt.result['selection_id'])
                        self.assertEqual(saved['body']['mode'],'summary:0')
                        with db.read() as conn:
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM evidence_context_selections').fetchone()[0],1)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0],2)
                            self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])

    def test_reservation_binding_crash_before_after_commit_ten_each(self):
        for phase in ('before_commit','after_commit_before_receipt'):
            for repeat in range(10):
                with self.subTest(phase=phase,repeat=repeat),TemporaryDirectory() as root:
                    c=ContextControl(root);c.collected(last_call=False);c.query();sid=c.selection().result['selection_id'];task=c.task
                    c.export_counter(Path(root)/'counter.json');counter=c.counter;profile=c.profile
                    expected=EvidenceContextRepository(c.db).restore(task,'p',sid)['request'];c.close()
                    self.kill_at(root,'reservation',phase)
                    with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
                        runtime=RuntimeRepository(db);contexts=EvidenceContextRepository(db)
                        receipt=db.reconcile('prepare-selected')
                        with db.read() as conn:
                            n=conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0]
                            self.assertEqual(n,2 if phase=='before_commit' else 3)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM evidence_context_bindings').fetchone()[0],n-2)
                        runtime.recover_owner('parent-owner',task,'p',expected_version=runtime.tasks.get(task,'p').version)
                        if receipt is None:
                            receipt=runtime.prepare('finish-reservation',task,'p',expected_version=runtime.tasks.get(task,'p').version,
                                invocation_id='prepare-selected',model_input=contexts.restore(task,'p',sid)['model_input'],profile=profile,counter=counter)
                        attempt=receipt.result['attempt_id']
                        saved=runtime.invocation(attempt,'p')
                        self.assertEqual(json.loads(saved['invocation']['request_json']),expected)
                        self.assertEqual(saved['attempt']['dispatch_state'],'reserved')
                        self.assertEqual(runtime.recovery_view(task,'p')['action'],'resume_reserved')
                        with db.read() as conn:
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0],3)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM evidence_context_bindings').fetchone()[0],1)
                            self.assertEqual(conn.execute("SELECT settled_amount FROM budget_balances WHERE resource='model_attempts'").fetchone()[0],3)
                            self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
                        self.assertEqual(runtime.tasks.check_invariants(),[])
