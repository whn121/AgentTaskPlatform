import asyncio
import copy
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

from agent_task_platform.domain.errors import Conflict, InvalidInput, InvalidState, NotFound
from agent_task_platform.domain.types import canonical_json
from agent_task_platform.investigation.case_bundle import CaseBundle
from agent_task_platform.investigation.repository import InvestigationRepository
from agent_task_platform.models.contracts import ModelFailure, ErrorCode, ResultState
from agent_task_platform.models.gateway import ModelGateway
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.checkpoints import CheckpointError
from runtime_bootstrap import prepared_engine as RuntimeEngine
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.runtime.tool_checkpoints import decode_checkpoint, ToolCheckpoint
from investigation_support import InvestigationControl, PUBLIC
from runtime_support import Control


class InvestigationPersistenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.c=InvestigationControl(self.tmp.name);self.addCleanup(lambda:self.c.close())

    def assert_integrity(self):
        self.assertEqual(self.c.repo.tasks.check_invariants(),[])
        with self.c.db.read() as conn:
            self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
            self.assertEqual(conn.execute('PRAGMA integrity_check').fetchone()[0],'ok')

    def test_explicit_opt_in_initializes_cp3_and_empty_revision_atomically(self):
        c=self.c;cp=c.repo.snapshot(c.task,'p')['checkpoint']
        self.assertEqual(cp['schema_version'],3)
        self.assertEqual(cp['investigation']['revision'],0)
        self.assertEqual(c.investigation.get(c.task,'p')['proposal']['claims'],[])
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM case_requests'),40)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM case_time_observations'),0)
        self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'),0)
        self.assertEqual(decode_checkpoint(canonical_json(cp)).payload,cp)
        with self.assertRaises(CheckpointError):ToolCheckpoint(cp)
        self.assert_integrity()

    def test_actual_tools_result_proposal_checks_and_cp_are_linked(self):
        c=self.c;a=c.collected();before=c.scalar('SELECT checkpoint_revision FROM tasks')
        receipt=c.record(a);state=c.investigation.get(c.task,'p')
        self.assertEqual(receipt.result['revision'],1)
        self.assertEqual(state['checks'][0]['result'],'pass')
        self.assertEqual(state['checks'][0]['semantic_status'],'not_reviewed')
        self.assertEqual(c.scalar('SELECT state FROM investigation_claims'),'proposed')
        self.assertEqual(c.scalar('SELECT source_origin FROM investigation_claims'),'fixture_parameter')
        self.assertEqual(c.scalar('SELECT state FROM investigation_hypotheses'),'proposed')
        self.assertEqual(c.scalar("SELECT COUNT(*) FROM investigation_hypothesis_evidence WHERE role='counter'"),1)
        self.assertEqual(c.scalar('SELECT checkpoint_revision FROM tasks'),before+1)
        self.assertEqual(c.repo.snapshot(c.task,'p')['checkpoint']['investigation']['revision'],1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),2)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM runtime_decisions'),2)
        self.assertEqual(c.scalar('SELECT state FROM runtime_rounds ORDER BY round_seq DESC LIMIT 1'),'open')
        self.assertEqual(c.scalar('SELECT investigation_outcome FROM tasks'),'not_concluded')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
        self.assert_integrity()

    def test_duplicate_source_and_command_do_not_repeat_revision_or_checkpoint(self):
        c=self.c;a=c.collected();v=c.version
        r=c.record(a,expected_version=v)
        cp=c.scalar('SELECT checkpoint_revision FROM tasks')
        self.assertTrue(c.record(a,expected_version=v).replayed)
        self.assertEqual(c.record(a,'another-source-replay').result,r.result)
        self.assertEqual(c.scalar('SELECT checkpoint_revision FROM tasks'),cp)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_revisions'),2)
        with self.assertRaises(Conflict):c.record(a,expected_revision=2)
        self.assert_integrity()

    def test_concurrent_same_source_has_one_effect(self):
        c=self.c;a=c.collected();version=c.version;gate=Barrier(8)
        def record(n):
            gate.wait();return c.record(a,f'concurrent:{n}',expected_version=version).result
        with ThreadPoolExecutor(max_workers=8) as pool:results=list(pool.map(record,range(8)))
        self.assertTrue(all(r==results[0] for r in results))
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_revisions'),2)
        self.assertEqual(c.scalar("SELECT COUNT(*) FROM events WHERE event_type='investigation_revision_recorded'"),1)
        self.assert_integrity()

    def test_cancel_intent_prevents_new_revision(self):
        c=self.c;a=c.collected()
        c.repo.tasks.request_cancel('cancel',c.task,'p')
        with self.assertRaises(InvalidState):c.record(a)
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),0)
        c.repo.stop('stop',c.task,'p',error_code='CONTROL_STOP')
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'cancelled')
        self.assertEqual(c.repo.tasks.slots()[0]['state'],'draining')
        with self.assertRaises(InvalidState):c.record(a,'late')
        self.assert_integrity()

    def test_cancel_races_with_revision_commit_in_transaction_order(self):
        c=self.c;a=c.collected();version=c.version;gate=Barrier(2)
        def record():
            gate.wait()
            try:return c.record(a,expected_version=version).result
            except (InvalidState,Conflict):return None
        def cancel():
            gate.wait();return c.repo.tasks.request_cancel('cancel',c.task,'p')
        with ThreadPoolExecutor(max_workers=2) as pool:
            one=pool.submit(record);two=pool.submit(cancel);result=one.result();two.result()
        revision=c.scalar('SELECT head_revision FROM investigation_tasks')
        self.assertEqual(revision,1 if result else 0)
        if revision:
            with c.db.read() as conn:
                events={r['event_type']:r['seq'] for r in conn.execute('SELECT * FROM events')}
                self.assertLess(events['investigation_revision_recorded'],events['cancel_requested'])
        self.assertEqual(c.scalar('SELECT investigation_outcome FROM tasks'),'not_concluded')
        self.assert_integrity()

    def test_absolute_deadline_and_stale_revision_block_commit(self):
        c=self.c;a=c.collected()
        with self.assertRaises(Conflict):c.record(a,expected_revision=1)
        with self.assertRaises(InvalidInput):c.record(a,expected_revision=True)
        c.clock.advance(180_000_000)
        with self.assertRaises(InvalidState):c.record(a)
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),0)

    def test_unknown_result_cannot_create_revision_or_release_reservation(self):
        c=self.c;a=c.call(0,persist=False)
        reserve=c.scalar('SELECT SUM(outstanding_reserved) FROM budget_balances')
        with self.assertRaises(InvalidState):c.record(a)
        c.repo.store_result('unknown',a,'p',counter=c.counter,failure=ModelFailure(ErrorCode.TIMEOUT,False,ResultState.UNKNOWN))
        with self.assertRaises(InvalidState):c.record(a,'still-unknown')
        self.assertEqual(len(c.fake.receipts),1)
        self.assertGreater(c.scalar('SELECT SUM(outstanding_reserved) FROM budget_balances'),0)
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),0)
        self.assertEqual(c.repo.recovery_view(c.task,'p')['action'],'fail_unknown')

    def test_cross_project_access_fails(self):
        with self.assertRaises(NotFound):self.c.investigation.get(self.c.task,'another-project')

    def test_cp3_does_not_enable_loop_or_legacy_proposal_acceptance(self):
        c=self.c;a=c.collected()
        with self.assertRaises(InvalidState):c.repo.accept('legacy',a,'p',expected_version=c.version)
        async def check():
            gateway=ModelGateway(c.repo.budget,c.fake,c.profile,c.counter,c.clock)
            engine=RuntimeEngine(c.repo,gateway)
            try:
                await engine.start()
                with self.assertRaises(InvalidState):await engine.run(c.task,'p')
            finally:await engine.shutdown()
        asyncio.run(check())
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'running')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)

    def test_unknown_version_or_cp_investigation_mismatch_fails_closed(self):
        cp=self.c.repo.snapshot(self.c.task,'p')['checkpoint']
        for mutate in (lambda p:p.update(schema_version=4),lambda p:p['investigation'].update(protocol='investigation-v2'),
                       lambda p:p['investigation'].update(revision=True),lambda p:p['investigation'].update(payload_hash='x')):
            with self.subTest(mutate=mutate),self.assertRaises(CheckpointError):
                obj=copy.deepcopy(cp);mutate(obj);decode_checkpoint(canonical_json(obj))
        def corrupt(conn):
            conn.execute('DROP TRIGGER runtime_checkpoint_frozen')
            conn.execute("UPDATE checkpoints SET payload_json=json_set(payload_json,'$.investigation.payload_hash',?) WHERE task_id=? AND revision=(SELECT checkpoint_revision FROM tasks WHERE task_id=?)",('a'*64,self.c.task,self.c.task));return {}
        self.c.db.command('corrupt','test_only',{},corrupt)
        with self.assertRaises(CheckpointError):self.c.investigation.get(self.c.task,'p')

    def test_database_rejects_claim_confirmation_hypothesis_promotion_and_case_rebinding(self):
        c=self.c;a=c.collected();c.record(a)
        statements=["UPDATE investigation_claims SET state='confirmed'",
                    "UPDATE investigation_hypotheses SET state='supported'",
                    "UPDATE investigation_tasks SET case_id='"+'a'*64+"'",
                    "DELETE FROM investigation_hypothesis_evidence WHERE role='counter'",
                    "UPDATE investigation_tasks SET head_revision=head_revision+2"]
        for n,sql in enumerate(statements):
            with self.subTest(sql=sql),self.assertRaises(Conflict):
                c.db.command(f'bad:{n}','test_only',{},lambda conn,sql=sql:(conn.execute(sql),{})[1])
        self.assert_integrity()

    def test_recovery_rechecks_normalized_links_and_deterministic_results(self):
        c=self.c;a=c.collected();c.record(a)
        def corrupt(conn):
            conn.execute('DROP TRIGGER investigation_checks_no_update')
            conn.execute("UPDATE investigation_checks SET result='fail'");return {}
        c.db.command('corrupt-check','test_only',{},corrupt)
        with self.assertRaises(CheckpointError):c.investigation.get(c.task,'p')

    def test_no_private_answer_in_model_inputs_snapshot_or_events(self):
        c=self.c;a=c.collected();c.record(a)
        answer=json.loads((PUBLIC.parent/'private/answer.json').read_text())
        canary=answer['canary']
        with c.db.read() as conn:
            for table,column in (('runtime_invocations','request_json'),('events','payload_json'),('snapshots','manifest_json')):
                for r in conn.execute(f'SELECT {column} FROM {table}'):
                    self.assertNotIn(canary,r[0]);self.assertNotIn('required_groups',r[0]);self.assertNotIn('group_roles',r[0])


class InvestigationNegativeProposalTests(unittest.TestCase):
    def run_variant(self,mutate):
        tmp=TemporaryDirectory();self.addCleanup(tmp.cleanup)
        c=InvestigationControl(tmp.name,mutate=mutate);self.addCleanup(c.close)
        return c,c.collected()

    def test_wrong_value_is_failed_field_check_not_confirmed_fact(self):
        c,a=self.run_variant(lambda p,v:p['claims'][0].update(value=999))
        c.record(a)
        self.assertEqual(c.investigation.get(c.task,'p')['checks'][0]['result'],'fail')
        self.assertEqual(c.scalar('SELECT state FROM investigation_claims'),'proposed')
        self.assertEqual(c.scalar('SELECT investigation_outcome FROM tasks'),'not_concluded')

    def test_missing_field_is_unknown_not_zero_or_success(self):
        c,a=self.run_variant(lambda p,v:p['claims'][0].update(pointer='/actual_elapsed_us',value=0))
        c.record(a);self.assertEqual(c.investigation.get(c.task,'p')['checks'][0]['result'],'unknown')

    def test_true_does_not_equal_integer_one(self):
        c,a=self.run_variant(lambda p,v:p['claims'][0].update(pointer='/retry_count',value=False))
        c.record(a);self.assertEqual(c.investigation.get(c.task,'p')['checks'][0]['result'],'fail')

    def test_valid_id_with_unrelated_prose_remains_semantically_unreviewed(self):
        c,a=self.run_variant(lambda p,v:p['claims'][0].update(text='This proves a production root cause'))
        c.record(a)
        state=c.investigation.get(c.task,'p')
        self.assertEqual(state['checks'][0]['result'],'pass')
        self.assertEqual(state['checks'][0]['semantic_status'],'not_reviewed')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)

    def test_wrong_config_scope_or_unacquired_reference_rolls_back_all_effects(self):
        for mutate in (lambda p,v:p['claims'][0]['scope'].update(config_id='config_01'),
                       lambda p,v:p['claims'][0].update(evidence_id='f'*64)):
            with self.subTest(mutate=mutate),TemporaryDirectory() as root:
                c=InvestigationControl(root,mutate=mutate)
                try:
                    a=c.collected();cp=c.scalar('SELECT checkpoint_revision FROM tasks')
                    with self.assertRaises(InvalidInput):c.record(a)
                    self.assertEqual(c.scalar('SELECT checkpoint_revision FROM tasks'),cp)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_revisions'),1)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_claims'),0)
                    self.assertEqual(c.scalar("SELECT COUNT(*) FROM command_results WHERE command_id='record'"),0)
                finally:c.close()

    def test_conflict_is_candidate_only_and_preserves_both_claims(self):
        def mutate(p,views):
            p['claims'].append(dict(p['claims'][0],claim_id='c2',value=301))
            p['conflicts']=[dict(conflict_id='x1',claim_ids=['c1','c2'],reason='Candidate conflicting values; requires review')]
        c,a=self.run_variant(mutate);c.record(a)
        self.assertEqual([r['result'] for r in c.investigation.get(c.task,'p')['checks']],['pass','fail'])
        self.assertEqual(c.scalar('SELECT state FROM investigation_conflicts'),'candidate')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_conflict_claims'),2)


class InvestigationCompatibilityTests(unittest.TestCase):
    def test_old_cp1_cp2_tasks_do_not_acquire_investigation_policy(self):
        with TemporaryDirectory() as root:
            c=Control(root)
            try:
                self.assertEqual(c.runtime.snapshot(c.task,'p')['checkpoint']['schema_version'],1)
                self.assertIsNone(c.db.reconcile('not-created'))
                with c.db.read() as conn:self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_tasks').fetchone()[0],0)
            finally:c.db.close()
        with TemporaryDirectory() as root:
            c=InvestigationControl(root,enable=False)
            try:
                self.assertEqual(c.repo.snapshot(c.task,'p')['checkpoint']['schema_version'],2)
                with self.assertRaises(Conflict):c.repo.attach('upgrade',c.task,'p',expected_version=c.version,profile=c.profile,counter=c.counter,investigation_case=c.bundle)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_tasks'),0)
            finally:c.close()

    def test_unverified_case_cannot_attach_and_transaction_rolls_back(self):
        with TemporaryDirectory() as root:
            with self.assertRaises(InvalidInput):c=InvestigationControl(root,bundle=CaseBundle(CaseBundle.load(PUBLIC).payload))
            with Database(Path(root)/'investigation.db') as db:
                with db.read() as conn:
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM runtime_configs').fetchone()[0],0)
                    self.assertEqual(conn.execute('SELECT COUNT(*) FROM investigation_tasks').fetchone()[0],0)
