import asyncio
import copy
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from agent_task_platform.domain.errors import Conflict,InvalidInput,InvalidState,NotFound,CommitUnknown
from agent_task_platform.domain.types import canonical_json,CleanupProof
from agent_task_platform.investigation.report_contracts import FinalReport,ReportInvalid
from agent_task_platform.investigation.report_repository import FinalReportRepository
from agent_task_platform.runtime.checkpoints import CheckpointError
from final_report_support import ReportControl


class FinalReportGateTests(unittest.IsolatedAsyncioTestCase):
    async def control(self,**kw):
        tmp=TemporaryDirectory();self.addCleanup(tmp.cleanup)
        c=ReportControl(tmp.name,**kw);self.addAsyncCleanup(c.close_loop)
        await asyncio.wait_for(c.run(),15)
        # These tests exercise the standalone report repository after Runtime
        # execution, not an unowned write into a live managed Database.
        await c.engine.shutdown()
        return c

    def assert_consistent(self,c):
        self.assertEqual(c.repo.tasks.check_invariants(),[])
        with c.db.read() as conn:
            self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
            self.assertEqual(conn.execute('PRAGMA integrity_check').fetchone()[0],'ok')

    def assert_rejected(self,c,payload,reason=None):
        candidate=c.stage(payload).result['candidate_id']
        result=c.submit(candidate).result
        self.assertEqual(result['status'],'rejected')
        if reason:self.assertEqual(result['reason'],reason)
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'running')
        self.assertEqual(c.scalar('SELECT investigation_outcome FROM tasks'),'not_concluded')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_commits'),0)
        self.assertEqual(c.repo.tasks.slots()[0]['state'],'active')
        self.assertEqual(c.scalar('SELECT reason FROM final_report_validations'),result['reason'])
        return candidate,result

    async def test_runtime_generates_valid_report_and_completes_after_independent_gate(self):
        c=await self.control(manual=False)
        self.assertEqual(c.repo.tasks.get(c.task,'p').execution_status,'completed')
        self.assertEqual(c.scalar('SELECT investigation_outcome FROM tasks'),'insufficient_evidence')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_validations WHERE valid=1'),1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_commits'),1)
        self.assertEqual(c.repo.tasks.slots()[0]['state'],'free')
        self.assertEqual(len(c.fake.receipts),3)
        self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'),3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),2)
        cp=c.repo.snapshot(c.task,'p')['checkpoint']
        self.assertEqual(cp['report_gate']['state'],'accepted');self.assertEqual(cp['runtime_phase'],'terminal')
        report=c.gate().get(c.task,'p',cp['report_gate']['candidate_id'])
        self.assertFalse(report['validation']['causal_confirmation'])
        self.assertEqual(report['candidate']['conclusion']['confirmed_root_causes'],[])
        self.assert_consistent(c)

    async def test_facts_contain_only_source_field_observations_not_model_prose(self):
        c=await self.control();body=c.candidate()
        self.assertEqual(len(body['facts']),2)
        for fact in body['facts']:
            self.assertEqual(fact['kind'],'source_field_observation');self.assertNotIn('text',fact)
        self.assertTrue(all(v['semantic_status']=='not_reviewed' for v in body['claim_proposals']))
        self.assertEqual(body['conclusion']['semantic_review'],'not_performed')
        c.submit(c.generate().result['candidate_id'])
        self.assertEqual(c.scalar('SELECT state FROM investigation_claims LIMIT 1'),'proposed')

    async def test_invalid_evidence_reference_is_rejected(self):
        c=await self.control();body=c.candidate();body['facts'][0]['evidence_refs']=['f'*64]
        self.assert_rejected(c,body,'REPORT_CLAIM_EVIDENCE_RELATION_INVALID')

    async def test_unknown_evidence_in_report_set_is_rejected(self):
        c=await self.control();body=c.candidate();body['evidence'][0]['evidence_id']='f'*64
        self.assert_rejected(c,body,'REPORT_EVIDENCE_SET_INVALID')

    async def test_evidence_hash_mismatch_is_rejected(self):
        c=await self.control();body=c.candidate();body['evidence'][0]['view_hash']='f'*64
        self.assert_rejected(c,body,'REPORT_EVIDENCE_HASH_MISMATCH')

    async def test_evidence_range_mismatch_is_rejected(self):
        c=await self.control();body=c.candidate();body['evidence'][0]['end_byte']+=1
        self.assert_rejected(c,body,'REPORT_EVIDENCE_RANGE_MISMATCH')

    async def test_evidence_content_and_source_path_mismatch_is_rejected(self):
        for field,value in (('content','forged observation'),('source_path','config/other.json')):
            with self.subTest(field=field):
                c=await self.control();body=c.candidate();body['evidence'][0][field]=value
                self.assert_rejected(c,body,'REPORT_EVIDENCE_SOURCE_MISMATCH')

    async def test_claim_missing_evidence_relation_is_rejected(self):
        c=await self.control();body=c.candidate();body['facts'][0]['evidence_refs']=[]
        self.assert_rejected(c,body,'REPORT_CLAIM_EVIDENCE_RELATION_INVALID')

    async def test_claim_pointer_value_or_scope_mismatch_is_rejected(self):
        for field,value in (('pointer','/actual_latency_ms'),('value',999),('source_scope',dict(build_id=None,config_id='other',run_id=None,request_id=None))):
            with self.subTest(field=field):
                c=await self.control();body=c.candidate();body['facts'][0][field]=value
                self.assert_rejected(c,body,'REPORT_FIELD_RELATION_INVALID')

    async def test_fact_cannot_be_omitted_duplicated_or_invented(self):
        for mutate in (lambda b:b['facts'].pop(),lambda b:b['facts'].append(copy.deepcopy(b['facts'][0])),
                       lambda b:b['facts'][0].update(claim_id='invented')):
            with self.subTest(mutate=mutate):
                c=await self.control();body=c.candidate();mutate(body)
                self.assert_rejected(c,body)

    async def test_counterevidence_omission_or_role_swap_is_rejected(self):
        for mutate in (lambda h:h.update(counter_refs=[]),lambda h:h.update(support_refs=h['counter_refs'],counter_refs=h['support_refs'])):
            with self.subTest(mutate=mutate):
                c=await self.control();body=c.candidate();mutate(body['hypotheses'][0]['proposal'])
                self.assert_rejected(c,body,'REPORT_SUPPORT_COUNTER_RELATION_INVALID')

    async def test_missing_hypothesis_or_proposed_claim_is_rejected(self):
        for name in ('hypotheses','claim_proposals'):
            with self.subTest(name=name):
                c=await self.control();body=c.candidate();body[name]=[]
                self.assert_rejected(c,body)

    async def test_hypothesis_premises_and_next_validation_cannot_be_removed(self):
        for mutate in (lambda h:h.update(unverified_premises=[]),lambda h:h.update(next_validation='Nothing else needed'),
                       lambda h:h.pop('next_validation')):
            with self.subTest(mutate=mutate):
                c=await self.control();body=c.candidate();mutate(body['hypotheses'][0]['proposal'])
                self.assert_rejected(c,body)

    async def test_model_confidence_or_root_confirmation_cannot_cross_gate(self):
        for mutate in (lambda b:b['conclusion'].update(confirmed_root_causes=['timeout confirmed']),
                       lambda b:b['conclusion'].update(confidence=100),
                       lambda b:b['hypotheses'][0].update(evidence_status='confirmed_root_cause'),
                       lambda b:b['facts'][0].update(kind='confirmed_fact')):
            with self.subTest(mutate=mutate):
                c=await self.control();body=c.candidate();mutate(body)
                self.assert_rejected(c,body)

    async def test_correct_insufficient_report_preserves_specific_gaps_and_uncertainty(self):
        c=await self.control();candidate=c.generate().result['candidate_id']
        body=c.gate().get(c.task,'p',candidate)['candidate']
        self.assertEqual(body['conclusion']['kind'],'insufficient_evidence')
        self.assertTrue(body['unresolved_questions']);self.assertTrue(body['uncertainty'])
        self.assertEqual(body['hypotheses'][0]['evidence_status'],'mixed_links_recorded')
        self.assertEqual(c.submit(candidate).result['status'],'accepted')

    async def test_support_only_and_counter_only_are_link_status_not_semantic_approval(self):
        for mode,status in (('support','support_links_recorded'),('counter','counter_links_recorded')):
            with self.subTest(mode=mode):
                c=await self.control(mode=mode);body=c.candidate()
                self.assertEqual(body['hypotheses'][0]['evidence_status'],status)
                self.assertEqual(body['hypotheses'][0]['semantic_status'],'not_reviewed')
                self.assertEqual(c.submit(c.generate().result['candidate_id']).result['status'],'accepted')

    async def test_failed_field_extraction_never_becomes_a_fact(self):
        def script(bodies,c):
            for b in bodies[1:]:b['proposals']['claims'][0]['value']=999
            return bodies
        c=await self.control(script=script);body=c.candidate()
        self.assertEqual(len(body['facts']),1)
        self.assertEqual(body['claim_proposals'][0]['field_check'],'fail')
        body['facts'].append(dict(body['facts'][0],claim_id='c1'))
        self.assert_rejected(c,body,'REPORT_FACT_COVERAGE_MISMATCH')

    async def test_undetermined_does_not_claim_successful_root_cause_investigation(self):
        def script(bodies,c):
            # Immediate neutral snapshot without claims, hypotheses or field checks.
            body=bodies[0];body['plan'].update(actions=[],execute_keys=[],stop_reason='verification_ready',missing_evidence=[])
            return [body]
        c=await self.control(script=script);body=c.candidate()
        self.assertEqual(body['conclusion']['kind'],'undetermined')
        self.assertEqual(c.submit(c.generate(revision=1).result['candidate_id'],revision=1).result['status'],'accepted')
        self.assertEqual(c.scalar('SELECT investigation_outcome FROM tasks'),'insufficient_evidence')

    async def test_old_payload_revision_is_a_durable_rejection(self):
        c=await self.control();body=c.candidate();body['investigation_revision']=2
        self.assert_rejected(c,body,'REPORT_STALE_REVISION')

    async def test_wrong_submit_revision_is_a_conflict_without_partial_effects(self):
        c=await self.control();candidate=c.generate().result['candidate_id']
        with self.assertRaises(Conflict):c.submit(candidate,revision=2)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_validations'),0)
        with self.assertRaises(Conflict):c.generate('stale-generate',revision=2)

    async def test_scope_and_snapshot_identity_must_match(self):
        for mutate in (lambda b:b['scope'].update(prompt='Different task'),lambda b:b['scope'].update(snapshot_id='f'*64),
                       lambda b:b.update(snapshot_hash='f'*64)):
            with self.subTest(mutate=mutate):
                c=await self.control();body=c.candidate();mutate(body);self.assert_rejected(c,body)

    async def test_rejected_candidate_can_be_corrected_once_by_system_projection(self):
        c=await self.control();body=c.candidate();body['hypotheses'][0]['proposal']['counter_refs']=[]
        rejected,_=self.assert_rejected(c,body)
        corrected=c.generate('correct').result['candidate_id'];self.assertNotEqual(corrected,rejected)
        self.assertEqual(c.submit(corrected,'submit-correction').result['status'],'accepted')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_candidates'),2)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_validations'),2)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),3)
        self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'),3)
        self.assert_consistent(c)

    async def test_second_failed_correction_cannot_get_unlimited_attempts(self):
        c=await self.control();body=c.candidate();body['facts'][0]['evidence_refs']=[]
        self.assert_rejected(c,body)
        another=c.candidate();another['unresolved_questions']=[]
        candidate=c.stage(another,'correction').result['candidate_id']
        self.assertEqual(c.submit(candidate,'reject-correction').result['status'],'rejected')
        with self.assertRaisesRegex(InvalidState,'REPORT_CORRECTION_EXHAUSTED'):c.generate('third')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)

    async def test_duplicate_generate_submit_and_recovery_do_not_regenerate(self):
        c=await self.control();candidate=c.generate().result['candidate_id']
        self.assertTrue(c.generate().replayed)
        accepted=c.submit(candidate)
        self.assertTrue(c.submit(candidate).replayed)
        cp=c.repo.snapshot(c.task,'p')['checkpoint']
        with patch('agent_task_platform.investigation.report_repository.build',side_effect=AssertionError('no regeneration')):
            self.assertTrue(c.generate('after-commit').result['already_committed'])
            self.assertTrue(c.submit(candidate,'duplicate-commit').result['already_committed'])
        self.assertEqual(c.repo.snapshot(c.task,'p')['checkpoint'],cp)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),1)

    async def test_parallel_submissions_have_one_report_terminal_and_checkpoint(self):
        c=await self.control();candidate=c.generate().result['candidate_id'];before=c.scalar('SELECT checkpoint_revision FROM tasks');barrier=Barrier(8)
        def submit(n):barrier.wait();return c.submit(candidate,f'parallel:{n}').result
        with ThreadPoolExecutor(max_workers=8) as pool:results=list(pool.map(submit,range(8)))
        self.assertTrue(all(r['status']=='accepted' for r in results))
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_validations'),1)
        self.assertEqual(c.scalar('SELECT checkpoint_revision FROM tasks'),before+1)
        self.assertEqual(c.scalar("SELECT COUNT(*) FROM events WHERE event_type='task_terminal'"),1)
        self.assert_consistent(c)

    async def test_cancel_intent_before_submit_prevents_report_commit(self):
        c=await self.control();candidate=c.generate().result['candidate_id']
        c.repo.tasks.request_cancel('cancel',c.task,'p')
        with self.assertRaises(InvalidState):c.submit(candidate)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_validations'),0)
        c.repo.stop('close-cancel',c.task,'p',error_code='CANCELLED')
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'cancelled')

    async def test_submit_before_cancel_preserves_original_terminal_and_report(self):
        c=await self.control();candidate=c.generate().result['candidate_id'];c.submit(candidate)
        before=c.gate().get(c.task,'p',candidate);cp=c.repo.snapshot(c.task,'p')['checkpoint']
        c.repo.tasks.request_cancel('late-cancel',c.task,'p')
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'completed')
        self.assertEqual(c.gate().get(c.task,'p',candidate),before)
        self.assertEqual(c.repo.snapshot(c.task,'p')['checkpoint'],cp)

    async def test_cancel_and_report_concurrent_transactions_have_one_winner(self):
        c=await self.control();candidate=c.generate().result['candidate_id'];barrier=Barrier(2)
        def submit():
            barrier.wait()
            try:return c.submit(candidate).result
            except InvalidState:return None
        def cancel():barrier.wait();return c.repo.tasks.request_cancel('race-cancel',c.task,'p')
        with ThreadPoolExecutor(max_workers=2) as pool:
            one=pool.submit(submit);two=pool.submit(cancel);result=one.result();two.result()
        if result:
            self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'completed')
            self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),1)
        else:
            c.repo.stop('stop-cancel',c.task,'p',error_code='CONTROL_STOP')
            self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'cancelled')
            self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
        self.assert_consistent(c)

    async def test_deadline_before_report_submit_prevents_completion(self):
        c=await self.control();candidate=c.generate().result['candidate_id'];c.clock.advance(180_000_000)
        with self.assertRaises(InvalidState):c.submit(candidate)
        c.repo.stop('deadline',c.task,'p',error_code='DEADLINE_EXCEEDED')
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'timed_out')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)

    async def test_success_keeps_slot_draining_until_explicit_cleanup_proof(self):
        c=await self.control();candidate=c.generate().result['candidate_id'];c.submit(candidate)
        slot=c.repo.tasks.slots()[0];self.assertEqual(slot['state'],'draining')
        with self.assertRaises(InvalidState):c.repo.tasks.confirm_cleanup('early','p',CleanupProof(c.task,slot['slot_version'],slot['executor_epoch'],1,False))
        c.repo.tasks.confirm_cleanup('clean','p',CleanupProof(c.task,slot['slot_version'],slot['executor_epoch'],0,True))
        self.assertEqual(c.repo.tasks.slots()[0]['state'],'free')

    async def test_source_corruption_records_rejection_without_accepting_report(self):
        c=await self.control();candidate=c.generate().result['candidate_id']
        def corrupt(conn):
            conn.execute('DROP TRIGGER evidence_frozen');conn.execute("UPDATE evidence SET end_byte=end_byte+1");return {}
        c.db.command('corrupt','test_only',{},corrupt)
        result=c.submit(candidate).result
        self.assertEqual(result['status'],'rejected');self.assertEqual(result['reason'],'REPORT_SOURCE_INTEGRITY_INVALID')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'running')

    async def test_validation_is_independent_of_generator_and_never_calls_a_model_judge(self):
        c=await self.control();body=c.candidate();body['facts'][0]['value']=999
        with patch('agent_task_platform.investigation.report_repository.build',return_value=FinalReport(body)):
            candidate=c.generate().result['candidate_id']
        result=c.submit(candidate).result
        self.assertEqual(result['status'],'rejected');self.assertEqual(len(c.fake.receipts),3)

    async def test_cross_project_candidate_access_and_replacement_are_forbidden(self):
        c=await self.control();candidate=c.generate().result['candidate_id']
        with self.assertRaises(NotFound):c.gate().get(c.task,'another-project',candidate)
        c.submit(candidate);body=c.candidate();body['unresolved_questions']=[]
        with self.assertRaises(Conflict):c.stage(body,'replace')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),1)

    async def test_conflict_cannot_be_omitted_or_declared_resolved(self):
        def script(bodies,c):
            bodies[-1]['proposals']['conflicts']=[dict(conflict_id='x1',claim_ids=['c1','c2'],reason='Candidate discrepancy requires scope and semantic review')]
            return bodies
        for mutate in (lambda b:b.update(conflicts=[]),lambda b:b['conflicts'][0].update(status='resolved')):
            with self.subTest(mutate=mutate):
                c=await self.control(script=script);body=c.candidate();mutate(body);self.assert_rejected(c,body)

    async def test_unresolved_questions_and_uncertainty_cannot_be_erased(self):
        for name in ('unresolved_questions','uncertainty'):
            with self.subTest(name=name):
                c=await self.control();body=c.candidate();body[name]=[];self.assert_rejected(c,body)

    async def test_report_validation_does_not_use_support_count_as_causal_proof(self):
        c=await self.control(mode='support');body=c.candidate()
        self.assertEqual(len(body['hypotheses'][0]['proposal']['support_refs']),2)
        self.assertEqual(body['hypotheses'][0]['evidence_status'],'support_links_recorded')
        self.assertEqual(body['conclusion']['confirmed_root_causes'],[])
        body['conclusion']['kind']='root_cause_supported'
        self.assert_rejected(c,body,'REPORT_ROOT_CAUSE_CONFIRMATION_FORBIDDEN')

    async def test_rejected_report_is_idempotent_and_keeps_original_snapshot(self):
        c=await self.control();snapshot=c.scalar('SELECT payload_json FROM investigation_report_snapshots')
        body=c.candidate();body['facts'][0]['evidence_refs']=[]
        candidate,result=self.assert_rejected(c,body)
        before=c.scalar('SELECT checkpoint_revision FROM tasks')
        self.assertTrue(c.submit(candidate).replayed)
        repeated=c.submit(candidate,'reject-again').result
        self.assertEqual(repeated['reason'],result['reason'])
        self.assertEqual(c.scalar('SELECT checkpoint_revision FROM tasks'),before)
        self.assertEqual(c.scalar('SELECT payload_json FROM investigation_report_snapshots'),snapshot)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_validations'),1)

    async def test_report_gate_records_are_immutable_and_cannot_bypass_completion(self):
        c=await self.control();candidate=c.generate().result['candidate_id']
        attempts=["UPDATE tasks SET execution_status='completed',investigation_outcome='insufficient_evidence'",
                  "DELETE FROM final_report_candidates", "UPDATE final_report_candidates SET payload_hash='tampered'",
                  "INSERT INTO final_report_commits VALUES('missing','missing','missing',1,3,'hash',999,'missing')"]
        for n,sql in enumerate(attempts):
            with self.subTest(n=n),self.assertRaises(Conflict):
                c.db.command(f'forbidden:{n}','test_only',{},lambda conn,sql=sql:(conn.execute(sql),{})[1])
        c.submit(candidate)
        for n,sql in enumerate(("UPDATE reports SET body_json='{}'","DELETE FROM reports","DELETE FROM final_report_validations","DELETE FROM final_report_commits")):
            with self.subTest(n=n),self.assertRaises(Conflict):
                c.db.command(f'forbidden-accepted:{n}','test_only',{},lambda conn,sql=sql:(conn.execute(sql),{})[1])
        self.assert_consistent(c)

    async def test_atomic_submit_rollback_and_lost_receipt_preserve_exactly_one_effect(self):
        for phase in ('before_commit','after_commit_before_receipt'):
            with self.subTest(phase=phase):
                c=await self.control();candidate=c.generate().result['candidate_id']
                def fault(current,command):
                    if command=='fault-submit' and current==phase:raise RuntimeError('controlled final gate fault')
                c.db.fault_hook=fault
                try:
                    with self.assertRaises(CommitUnknown if phase=='after_commit_before_receipt' else RuntimeError):c.submit(candidate,'fault-submit')
                finally:c.db.fault_hook=None
                receipt=c.db.reconcile('fault-submit')
                committed=phase=='after_commit_before_receipt'
                self.assertEqual(receipt is not None,committed)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_validations'),int(committed))
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_commits'),int(committed))
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),int(committed))
                self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'completed' if committed else 'running')
                c.submit(candidate,'finish-submit')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),1)
                self.assert_consistent(c)

    async def test_report_validator_and_candidate_changes_are_detected_on_recovery(self):
        for target in ('candidate','validation','report'):
            with self.subTest(target=target):
                c=await self.control();candidate=c.generate().result['candidate_id'];c.submit(candidate)
                def corrupt(conn):
                    if target=='candidate':
                        conn.execute('DROP TRIGGER final_report_candidates_no_update')
                        conn.execute("UPDATE final_report_candidates SET payload_json=json_set(payload_json,'$.conclusion.kind','undetermined')")
                    elif target=='validation':
                        conn.execute('DROP TRIGGER final_report_validations_no_update')
                        conn.execute("UPDATE final_report_validations SET payload_json=json_set(payload_json,'$.causal_confirmation',true)")
                    else:
                        conn.execute('DROP TRIGGER gated_reports_no_update')
                        conn.execute("UPDATE reports SET body_json='{}'")
                    return {}
                c.db.command('corruption','test_only',{},corrupt)
                with self.assertRaises(CheckpointError):c.repo.snapshot(c.task,'p')

    async def test_old_execution_task_is_not_auto_enrolled_in_report_gate(self):
        from investigation_loop_support import InvestigationLoopControl
        tmp=TemporaryDirectory();self.addCleanup(tmp.cleanup)
        c=InvestigationLoopControl(tmp.name);self.addAsyncCleanup(c.close_loop)
        result=await c.run()
        self.assertEqual(result.execution_status,'running')
        self.assertNotIn('report_gate',c.repo.snapshot(c.task,'p')['checkpoint'])
        await c.engine.shutdown()  # Standalone legacy-policy validation.
        with self.assertRaises(InvalidState):FinalReportRepository(c.db).generate('no-gate',c.task,'p',expected_revision=3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_policies'),0)

    async def test_report_payload_is_defensively_copied_and_unknown_fields_rejected(self):
        c=await self.control();body=c.candidate();value=FinalReport(body)
        body['facts'].clear();self.assertEqual(len(value.payload['facts']),2)
        other=value.payload;other['facts'].clear();self.assertEqual(len(value.payload['facts']),2)
        obj=value.payload;obj['model_certified']=True
        with self.assertRaises(ReportInvalid):FinalReport(obj)

    async def test_report_rejection_then_deadline_or_cancel_still_uses_original_limits(self):
        for cause in ('cancel','deadline'):
            with self.subTest(cause=cause):
                c=await self.control();body=c.candidate();body['facts'][0]['evidence_refs']=[]
                self.assert_rejected(c,body)
                if cause=='cancel':c.repo.tasks.request_cancel('cancel-after-rejection',c.task,'p')
                else:c.clock.advance(180_000_000)
                with self.assertRaises(InvalidState):c.generate('late-correction')
                c.repo.stop('control-stop',c.task,'p',error_code='CONTROL_STOP')
                self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'cancelled' if cause=='cancel' else 'timed_out')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)

    async def test_deadline_crossed_during_validation_cannot_commit_completion(self):
        c=await self.control();candidate=c.generate().result['candidate_id']
        import agent_task_platform.investigation.report_repository as module
        original=module.validate;calls=0
        def delayed(*args,**kw):
            nonlocal calls
            checked=original(*args,**kw);calls+=1
            if calls==2:c.clock.advance(180_000_000)
            return checked
        with patch.object(module,'validate',side_effect=delayed),self.assertRaises(InvalidState):c.submit(candidate)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM final_report_validations'),0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
        self.assertEqual(c.scalar('SELECT execution_status FROM tasks'),'running')
