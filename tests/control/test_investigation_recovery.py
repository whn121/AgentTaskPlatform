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

from agent_task_platform.clock import ManualClock
from agent_task_platform.domain.errors import Conflict, SchemaError
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.investigation.repository import InvestigationRepository
from investigation_support import InvestigationControl
from runtime_support import Control


MIGRATIONS=Path('agent_task_platform/persistence/migrations')
OLD=('001_control.sql','002_runtime.sql','003_runtime_loop.sql','004_tools_evidence.sql')


def version_four(path):
    with sqlite3.connect(path) as conn:
        for version,name in enumerate(OLD,1):
            source=(MIGRATIONS/name).read_text()
            conn.executescript(source)
            conn.execute('INSERT INTO schema_version VALUES(?,?,0)',(version,hashlib.sha256(source.encode()).hexdigest()))
            conn.commit()


def remove_only_005_test_schema(path):
    # Produce an actual v4 database containing old tasks, not a mocked upgrade.
    with sqlite3.connect(':memory:') as base:
        for name in OLD:base.executescript((MIGRATIONS/name).read_text())
        old={r[0] for r in base.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        old_objects={r[0] for r in base.execute("SELECT name FROM sqlite_master WHERE type IN('index','trigger')")}
    with sqlite3.connect(path) as conn:
        conn.execute('PRAGMA foreign_keys=OFF')
        additions=[(r[0],r[1]) for r in conn.execute("SELECT type,name FROM sqlite_master WHERE type IN('index','trigger') AND sql IS NOT NULL") if r[1] not in old_objects]
        for kind,name in additions:conn.execute(f'DROP {kind} "{name}"')
        tables=[r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'") if r[0] not in old]
        for table in tables:conn.execute(f'DROP TABLE {table}')
        conn.execute('DELETE FROM schema_version WHERE version>=5')


class InvestigationMigrationTests(unittest.TestCase):
    def test_004_to_005_preserves_all_old_hashes_and_foreign_keys(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'old.db';version_four(path)
            with Database(path) as db:
                with db.read() as conn:
                    self.assertEqual([r[0] for r in conn.execute('SELECT version FROM schema_version ORDER BY version')],[1,2,3,4,5,6,7,8])
                    self.assertEqual([r[0] for r in conn.execute('SELECT migration_hash FROM schema_version WHERE version<=4 ORDER BY version')],
                                     [hashlib.sha256((MIGRATIONS/name).read_bytes()).hexdigest() for name in OLD])
                    self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM execution_slots').fetchone()[0],2)

    def test_005_migration_rollback_has_no_partial_tables_or_version(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'old.db';version_four(path)
            def fault(phase,version):
                if phase=='before_migration_commit' and version=='5':raise RuntimeError('005 rollback')
            with self.assertRaises(RuntimeError):Database(path,fault_hook=fault)
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute('SELECT MAX(version) FROM schema_version').fetchone()[0],4)
                self.assertIsNone(conn.execute("SELECT name FROM sqlite_master WHERE name='investigation_tasks'").fetchone())
                self.assertEqual(conn.execute('PRAGMA integrity_check').fetchone()[0],'ok')
            Database(path).close()

    def test_005_checksum_tampering_is_rejected(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'db';Database(path).close()
            with sqlite3.connect(path) as conn:conn.execute("UPDATE schema_version SET migration_hash='changed' WHERE version=5")
            with self.assertRaises(SchemaError):Database(path)

    def test_real_cp1_cp2_tasks_survive_004_upgrade_without_config_rewrite(self):
        for kind in (1,2):
            with self.subTest(kind=kind),TemporaryDirectory() as root:
                c=Control(root) if kind==1 else InvestigationControl(root,enable=False)
                repo=c.runtime if kind==1 else c.repo
                task=c.task
                with c.db.read() as conn:
                    before=tuple(conn.execute('SELECT config_ref,config_hash,body_json FROM runtime_configs').fetchone())
                    cp=conn.execute('SELECT payload_json FROM checkpoints WHERE task_id=? ORDER BY revision DESC LIMIT 1',(task,)).fetchone()[0]
                path=c.db.path;c.db.close();remove_only_005_test_schema(path)
                with Database(path,clock=ManualClock()) as db:
                    r=RuntimeRepository(db)
                    self.assertEqual(r.snapshot(task,'p')['checkpoint']['schema_version'],kind)
                    with db.read() as conn:
                        self.assertEqual(tuple(conn.execute('SELECT config_ref,config_hash,body_json FROM runtime_configs').fetchone()),before)
                        self.assertEqual(conn.execute('SELECT payload_json FROM checkpoints WHERE task_id=? ORDER BY revision DESC LIMIT 1',(task,)).fetchone()[0],cp)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_tasks').fetchone()[0],0)
                        self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])

    def test_database_foreign_keys_reject_run_request_and_claim_scope_mismatch(self):
        with TemporaryDirectory() as root:
            c=InvestigationControl(root)
            try:
                a=c.collected();c.record(a)
                case=c.bundle.case_id
                statements=[("INSERT INTO case_requests VALUES(?,?,?,?,?)",(case,'absent','new','logical_new','a'*64)),
                    ("INSERT INTO case_time_observations VALUES(?,?,?,?,?,?,?,?,?,?)",(case,'o1','run_01','run_02_request_01','gateway','read_start','clock',300,'synthetic_simulation','observations/run_01.json')),
                    ("INSERT INTO investigation_hypotheses SELECT task_id,revision,'h2','supported',semantic_status,unverified_premises_json,next_validation,payload_json FROM investigation_hypotheses",()),
                    ("INSERT INTO investigation_claims SELECT task_id,revision,'c2',state,semantic_status,evidence_id,source_origin,case_id,'build_01','config_02','run_01',NULL,payload_json FROM investigation_claims",())]
                for index,(sql,params) in enumerate(statements):
                    with self.subTest(index=index),self.assertRaises(Conflict):
                        c.db.command(f'bad-fk:{index}','test_only',{},lambda conn,sql=sql,params=params:(conn.execute(sql,params),{})[1])
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_claims'),1)
                with c.db.read() as conn:self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
            finally:c.close()


class InvestigationCrashTests(unittest.TestCase):
    def kill_at(self,root,mode,phase):
        env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1')
        child=subprocess.Popen([sys.executable,'-B',str(Path(__file__).with_name('investigation_crash_child.py')),root,mode,phase],
                               stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout,selectors.EVENT_READ)
                self.assertTrue(selector.select(15),'child did not reach persistent barrier')
            line=child.stdout.readline()
            if not line:
                self.fail('crash child exited before barrier: '+child.stderr.read().decode()[-1000:])
            self.assertEqual(json.loads(line)['barrier'],phase)
            child.kill();child.wait(timeout=5)
            self.assertEqual(child.returncode,-9)
        finally:
            if child.poll() is None:child.kill();child.wait(timeout=5)
            for stream in (child.stdin,child.stdout,child.stderr):stream.close()

    def test_attach_before_and_after_commit_kill_ten_each(self):
        for phase in ('before_commit','after_commit_before_receipt'):
            for repeat in range(10):
                with self.subTest(phase=phase,repeat=repeat),TemporaryDirectory() as root:
                    self.kill_at(root,'attach',phase)
                    with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
                        with db.read() as conn:
                            task=conn.execute('SELECT task_id FROM tasks').fetchone()[0]
                            expected=0 if phase=='before_commit' else 1
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_tasks').fetchone()[0],expected)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM runtime_configs').fetchone()[0],expected)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_revisions').fetchone()[0],expected)
                            self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
                        if expected:
                            state=InvestigationRepository(db).get(task,'p')
                            self.assertEqual(state['revision'],0)
                        self.assertEqual(RuntimeRepository(db).tasks.check_invariants(),[])

    def test_revision_before_and_after_commit_kill_ten_each(self):
        for phase in ('before_commit','after_commit_before_receipt'):
            for repeat in range(10):
                with self.subTest(phase=phase,repeat=repeat),TemporaryDirectory() as root:
                    c=InvestigationControl(root);task=c.task;source=c.collected();c.close()
                    self.kill_at(root,'revision',phase)
                    with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
                        repo=RuntimeRepository(db);investigation=InvestigationRepository(db)
                        state=investigation.get(task,'p')
                        self.assertEqual(state['revision'],0 if phase=='before_commit' else 1)
                        receipt=db.reconcile('record')
                        self.assertEqual(receipt is None,phase=='before_commit')
                        repo.recover_owner('recover',task,'p',expected_version=repo.tasks.get(task,'p').version)
                        investigation.record_proposal('finish-recovery',task,'p',expected_version=repo.tasks.get(task,'p').version,expected_revision=0,source_attempt_id=source)
                        self.assertEqual(investigation.get(task,'p')['revision'],1)
                        with db.read() as conn:
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_revisions').fetchone()[0],2)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_claims').fetchone()[0],1)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_checks').fetchone()[0],1)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0],3)
                            self.assertEqual(conn.execute('SELECT COUNT(*) FROM tool_attempts').fetchone()[0],2)
                            self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
                        self.assertEqual(repo.tasks.check_invariants(),[])
