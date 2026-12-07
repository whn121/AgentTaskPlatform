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

from agent_task_platform.clock import ManualClock
from agent_task_platform.domain.errors import Conflict,SchemaError
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.investigation.execution_repository import InvestigationExecutionRepository
from investigation_loop_support import InvestigationLoopControl


class InvestigationLoopMigrationTests(unittest.TestCase):
    def v6(self,path):
        scripts=sorted(Path('agent_task_platform/persistence/migrations').glob('00[1-6]_*.sql'))
        with sqlite3.connect(path) as conn:
            for n,script in enumerate(scripts,1):
                raw=script.read_text();conn.executescript(raw)
                conn.execute('INSERT INTO schema_version VALUES(?,?,0)',(n,hashlib.sha256(raw.encode()).hexdigest()));conn.commit()
        return [hashlib.sha256(p.read_bytes()).hexdigest() for p in scripts]

    def test_007_upgrade_preserves_previous_checksums_and_foreign_keys(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'upgrade';checks=self.v6(path)
            with Database(path) as db:
                with db.read() as conn:
                    self.assertEqual([r[0] for r in conn.execute('SELECT version FROM schema_version ORDER BY version')],list(range(1,9)))
                    self.assertEqual([r[0] for r in conn.execute('SELECT migration_hash FROM schema_version WHERE version<=6 ORDER BY version')],checks)
                    self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])

    def test_007_rollback_leaves_v6_without_partial_tables(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'upgrade';self.v6(path)
            def fail(phase,version):
                if phase=='before_migration_commit' and version=='7':raise RuntimeError('007 rollback')
            with self.assertRaises(RuntimeError):Database(path,fault_hook=fail)
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute('SELECT MAX(version) FROM schema_version').fetchone()[0],6)
                self.assertIsNone(conn.execute("SELECT 1 FROM sqlite_master WHERE name='investigation_execution'").fetchone())
            Database(path).close()

    def test_007_checksum_mismatch_is_not_adopted(self):
        with TemporaryDirectory() as root:
            path=Path(root)/'db';Database(path).close()
            with sqlite3.connect(path) as conn:conn.execute("UPDATE schema_version SET migration_hash='bad' WHERE version=7")
            with self.assertRaises(SchemaError):Database(path)


class InvestigationLoopCrashTests(unittest.TestCase):
    child=Path(__file__).with_name('investigation_loop_crash_child.py')

    def kill_at(self,root,phase):
        child=subprocess.Popen([sys.executable,'-B',str(self.child),root,phase],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
            env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1'))
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(child.stdout,selectors.EVENT_READ)
                self.assertTrue(selector.select(20),'child did not reach investigation barrier')
            line=child.stdout.readline()
            if not line:self.fail('child exited: '+child.stderr.read().decode()[-3000:])
            self.assertEqual(json.loads(line)['barrier'],phase)
            child.kill();child.wait(timeout=5);self.assertEqual(child.returncode,-9)
        finally:
            if child.poll() is None:child.kill();child.wait(timeout=5)
            for p in (child.stdin,child.stdout,child.stderr):p.close()

    def scenario(self,phase):
        for repeat in range(10):
            with self.subTest(phase=phase,repeat=repeat),TemporaryDirectory() as root:
                c=InvestigationLoopControl(root);task=c.task;c.export(Path(root)/'loop-registry.json')
                asyncio.run(c.close_loop())
                self.kill_at(root,phase)
                with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
                    repo=RuntimeRepository(db);cp=repo.snapshot(task,'p')['checkpoint']
                    if phase=='saved_result':
                        self.assertEqual(cp['runtime_phase'],'validate_result');self.assertEqual(cp['investigation']['revision'],0)
                    elif phase=='accepted_revision':
                        self.assertEqual(cp['runtime_phase'],'execute_actions');self.assertEqual(cp['investigation']['revision'],1)
                    elif phase=='tool_committed':
                        self.assertEqual(cp['runtime_phase'],'need_decision');self.assertEqual(cp['investigation']['revision'],1)
                    elif phase=='context_saved':
                        self.assertEqual(cp['runtime_phase'],'need_plan')
                        with db.read() as conn:self.assertEqual(conn.execute('SELECT COUNT(*) FROM evidence_context_selections').fetchone()[0],1)
                    elif phase=='pending_snapshot':self.assertEqual(cp['runtime_phase'],'awaiting_report')
                resumed=subprocess.run([sys.executable,'-B',str(self.child),root,'resume'],capture_output=True,text=True,timeout=25,
                    env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1'))
                self.assertEqual(resumed.returncode,0,resumed.stderr[-3000:])
                records=[json.loads(v) for v in (Path(root)/'model-receipts.jsonl').read_text().splitlines()]
                self.assertEqual(len(records),3)
                self.assertEqual(len({r['attempt_id'] for r in records}),3)
                with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
                    repo=RuntimeRepository(db);cp=repo.snapshot(task,'p')['checkpoint']
                    self.assertEqual(cp['runtime_phase'],'awaiting_report')
                    self.assertEqual(cp['execution']['revision'],3)
                    self.assertEqual(repo.tasks.get(task,'p').execution_status,'running')
                    self.assertIsNotNone(InvestigationExecutionRepository(db).pending_snapshot(task,'p'))
                    with db.read() as conn:
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM tool_attempts').fetchone()[0],2)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_execution_revisions').fetchone()[0],3)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM evidence_context_selections').fetchone()[0],3)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM attempts').fetchone()[0],3)
                        self.assertEqual(conn.execute('SELECT COUNT(*) FROM reports').fetchone()[0],0)
                        self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
                    self.assertEqual(repo.tasks.check_invariants(),[])

    def test_saved_model_result_before_investigation_commit_ten_times(self):self.scenario('saved_result')
    def test_committed_investigation_before_tool_dispatch_ten_times(self):self.scenario('accepted_revision')
    def test_tool_commit_before_next_model_ten_times(self):self.scenario('tool_committed')
    def test_frozen_context_before_reservation_survives_owner_recovery_ten_times(self):self.scenario('context_saved')
    def test_awaiting_report_snapshot_recovery_never_reopens_loop_ten_times(self):self.scenario('pending_snapshot')
