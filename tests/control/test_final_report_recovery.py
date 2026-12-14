import asyncio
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
from agent_task_platform.investigation.report_repository import FinalReportRepository
from agent_task_platform.runtime.checkpoints import CheckpointError
from final_report_support import ReportControl


class FinalReportMigrationTests(unittest.TestCase):
    def v7(self,path):
        scripts=sorted(Path('agent_task_platform/persistence/migrations').glob('00[1-7]_*.sql'))
        hashes=[]
        with sqlite3.connect(path) as conn:
            for number,script in enumerate(scripts,1):
                raw=script.read_text();check=hashlib.sha256(raw.encode()).hexdigest();hashes.append(check)
                conn.executescript(raw);conn.execute('INSERT INTO schema_version VALUES(?,?,0)',(number,check));conn.commit()
        return hashes

    def test_008_upgrade_keeps_old_checksums_and_foreign_keys(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'upgrade.db';hashes=self.v7(path)
            with Database(path) as db:
                with db.read() as conn:
                    self.assertEqual([r[0] for r in conn.execute('SELECT version FROM schema_version ORDER BY version')],list(range(1,9)))
                    self.assertEqual([r[0] for r in conn.execute('SELECT migration_hash FROM schema_version WHERE version<=7 ORDER BY version')],hashes)
                    self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])

    def test_008_failure_rolls_back_tables_triggers_indexes_and_version(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'upgrade';self.v7(path)
            def fault(phase,version):
                if phase=='before_migration_commit' and version=='8':raise RuntimeError('008 rollback')
            with self.assertRaises(RuntimeError):Database(path,fault_hook=fault)
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute('SELECT MAX(version) FROM schema_version').fetchone()[0],7)
                self.assertEqual(conn.execute("SELECT name FROM sqlite_master WHERE name LIKE 'final_report_%' OR name='final_gate_one_accepted_report'").fetchall(),[])
            Database(path).close()

    def test_008_checksum_tampering_fails_closed(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'db';Database(path).close()
            with sqlite3.connect(path) as conn:conn.execute("UPDATE schema_version SET migration_hash='tampered' WHERE version=8")
            with self.assertRaises(SchemaError):Database(path)

    def test_gate_index_does_not_change_legacy_report_storage(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'legacy';self.v7(path)
            with sqlite3.connect(path) as conn:
                conn.execute("INSERT INTO projects VALUES('p','legacy',1)")
                conn.execute("INSERT INTO tasks(task_id,project_id,idempotency_key,request_hash,execution_status,accepted_at,deadline_at,accepted_monotonic,accepted_epoch,last_seen_utc) VALUES('t','p','k','h','running',1,100,1,'legacy',1)")
                for version in (1,2):conn.execute("INSERT INTO reports VALUES('t',?,NULL,'accepted','insufficient_evidence','{}','{}','legacy')",(version,))
            with Database(path) as db:
                with db.read() as conn:
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM reports').fetchone()[0],2)
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM final_report_policies').fetchone()[0],0)
                    self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])


class FinalReportCrashTests(unittest.TestCase):
    child=Path(__file__).with_name('final_report_crash_child.py')

    def kill_at(self,root,phase):
        child=subprocess.Popen([sys.executable,'-B',str(self.child),root,phase],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
            env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1'))
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout,selectors.EVENT_READ)
                self.assertTrue(selector.select(20),'child did not reach report boundary')
            line=child.stdout.readline()
            if not line:self.fail('child exited before barrier: '+child.stderr.read().decode()[-2500:])
            self.assertEqual(json.loads(line)['barrier'],phase)
            child.kill();child.wait(timeout=5);self.assertEqual(child.returncode,-9)
        finally:
            if child.poll() is None:child.kill();child.wait(timeout=5)
            for stream in (child.stdin,child.stdout,child.stderr):stream.close()

    def scenario(self,phase,*,direct=False,stage=False):
        for repeat in range(10):
            with self.subTest(phase=phase,repeat=repeat),TemporaryDirectory() as root:
                c=ReportControl(root);task=c.task
                c.export(Path(root)/'loop-registry.json')
                async def prepare():
                    try:
                        if direct:
                            await c.run()
                        if stage:
                            # The crash child tests the standalone repository, not an
                            # unowned write while the runtime still owns the database.
                            await c.engine.shutdown()
                            c.generate()
                    finally:
                        await c.close_loop()
                asyncio.run(prepare())
                self.kill_at(root,phase)
                with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
                    runtime=RuntimeRepository(db);cp=runtime.snapshot(task,'p')['checkpoint']
                    with db.read() as conn:
                        candidates=conn.execute('SELECT COUNT(*) FROM final_report_candidates').fetchone()[0]
                        accepted=conn.execute('SELECT COUNT(*) FROM reports').fetchone()[0]
                        validations=conn.execute('SELECT COUNT(*) FROM final_report_validations').fetchone()[0]
                        commits=conn.execute('SELECT COUNT(*) FROM final_report_commits').fetchone()[0]
                        self.assertEqual(validations,accepted);self.assertEqual(commits,accepted)
                        self.assertEqual(accepted,int(phase in ('submit_after','after_report_submit','before_cleanup')))
                        if phase=='generate_before':self.assertEqual(candidates,0)
                        if phase=='generate_after':self.assertEqual(candidates,1)
                        if accepted:self.assertEqual(conn.execute("SELECT state FROM execution_slots WHERE owner_task_id=?",(task,)).fetchone()[0],'draining')
                    if phase.startswith('submit_'):self.assertEqual(db.reconcile('crash-submit') is not None,phase=='submit_after')
                    if phase.startswith('generate_'):self.assertEqual(db.reconcile('crash-generate') is not None,phase=='generate_after')
                resumed=subprocess.run([sys.executable,'-B',str(self.child),root,'resume'],capture_output=True,text=True,timeout=25,
                    env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1'))
                self.assertEqual(resumed.returncode,0,resumed.stderr[-3000:])
                with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
                    runtime=RuntimeRepository(db)
                    self.assertEqual(runtime.tasks.get(task,'p').execution_status,'completed')
                    cp=runtime.snapshot(task,'p')['checkpoint'];self.assertEqual(cp['report_gate']['state'],'accepted')
                    self.assertTrue(all(s['state']=='free' for s in runtime.tasks.slots()))
                    with db.read() as conn:
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM reports').fetchone()[0],1)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM final_report_candidates').fetchone()[0],1)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM final_report_validations').fetchone()[0],1)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0],3)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM tool_attempts').fetchone()[0],2)
                        self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
                    self.assertEqual(runtime.tasks.check_invariants(),[])
                path=Path(root)/'report-model-receipts.jsonl'
                receipts=[json.loads(v) for v in path.read_text().splitlines()] if path.exists() else []
                self.assertEqual(len(receipts),0 if direct else 3)
                self.assertEqual(len({v['attempt'] for v in receipts}),len(receipts))

    def test_generation_before_commit_ten_times(self):self.scenario('generate_before',direct=True)
    def test_generation_commit_before_receipt_ten_times(self):self.scenario('generate_after',direct=True)
    def test_candidate_saved_before_validation_ten_times(self):self.scenario('after_report_candidate')
    def test_final_submit_before_atomic_commit_ten_times(self):self.scenario('submit_before',direct=True,stage=True)
    def test_final_submit_commit_before_receipt_ten_times(self):self.scenario('submit_after',direct=True,stage=True)
    def test_final_commit_before_cleanup_ten_times(self):self.scenario('before_cleanup')
