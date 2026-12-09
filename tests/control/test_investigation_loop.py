import asyncio
import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from concurrent.futures import ThreadPoolExecutor
import unittest
from unittest.mock import patch

from agent_task_platform.domain.errors import Conflict,InvalidInput,InvalidState
from agent_task_platform.domain.types import BudgetLimits,canonical_json,content_hash
from agent_task_platform.investigation.execution_contracts import InvestigationDecision
from agent_task_platform.investigation.execution_repository import InvestigationExecutionRepository
from agent_task_platform.investigation.execution_state import action_identity
from agent_task_platform.models.contracts import ModelResponse,Usage,ModelFailure,ErrorCode,ResultState
from agent_task_platform.models.scripted import FakeStep,Fault
from agent_task_platform.runtime.decisions import DecisionError
from investigation_loop_support import InvestigationLoopControl,action,decision,empty


class InvestigationLoopTests(unittest.IsolatedAsyncioTestCase):
    async def control(self,**kw):
        tmp=TemporaryDirectory();self.addCleanup(tmp.cleanup)
        c=InvestigationLoopControl(tmp.name,**kw);self.addAsyncCleanup(c.close_loop)
        return c

    async def assert_pending(self,c,expected_calls=3,tools=2):
        result=await asyncio.wait_for(c.run(),20)
        self.assertEqual((result.execution_status,result.investigation_outcome),('running','not_concluded'))
        cp=c.repo.snapshot(c.task,'p')['checkpoint']
        self.assertEqual(cp['runtime_phase'],'awaiting_report')
        self.assertEqual(cp['execution']['status'],'awaiting_report')
        self.assertEqual(len(c.fake.receipts),expected_calls)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),tools)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
        self.assertEqual(c.repo.tasks.slots()[0]['state'],'active')
        self.assertEqual(c.repo.tasks.check_invariants(),[])
        with c.db.read() as conn:self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])
        return InvestigationExecutionRepository(c.db).pending_snapshot(c.task,'p')

    async def test_full_loop_uses_existing_engine_and_persisted_contexts(self):
        c=await self.control();snapshot=await self.assert_pending(c)
        self.assertFalse(snapshot['report_validated'])
        self.assertEqual(snapshot['reason'],'evidence_exhausted')
        self.assertTrue(snapshot['plan']['missing_evidence'])
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_execution_revisions'),3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_bindings'),3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_selections'),3)
        self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'),3)
        self.assertEqual(c.scalar("SELECT COUNT(*) FROM investigation_claims WHERE state!='proposed'"),0)
        self.assertTrue(all(v['semantic_status']=='not_reviewed' for v in snapshot['checks']))

    async def test_hypothesis_with_support_is_preserved_as_proposal(self):
        c=await self.control(mode='support');snapshot=await self.assert_pending(c)
        h=snapshot['proposals']['hypotheses'][0]
        self.assertEqual(len(h['support_refs']),2);self.assertEqual(h['counter_refs'],[])
        self.assertEqual(c.scalar('SELECT state FROM investigation_hypotheses LIMIT 1'),'proposed')

    async def test_hypothesis_with_counterevidence_is_not_silently_promoted(self):
        c=await self.control(mode='counter');snapshot=await self.assert_pending(c)
        h=snapshot['proposals']['hypotheses'][0]
        self.assertEqual(h['support_refs'],[]);self.assertEqual(len(h['counter_refs']),2)
        self.assertTrue(h['unverified_premises']);self.assertTrue(h['next_validation'])

    async def test_support_and_counterevidence_both_enter_next_model_context(self):
        c=await self.control();snapshot=await self.assert_pending(c)
        hypothesis=snapshot['proposals']['hypotheses'][0]
        self.assertTrue(hypothesis['support_refs']);self.assertTrue(hypothesis['counter_refs'])
        with c.db.read() as conn:
            # Support was known before the final model call; newly proposed
            # counterevidence was acquired exactly in that final context.
            refs={r[0] for r in conn.execute('SELECT evidence_id FROM context_evidence WHERE task_id=? AND context_version=3',(c.task,))}
        self.assertTrue(set(hypothesis['support_refs']+hypothesis['counter_refs'])<=refs)

    async def test_evidence_gap_causes_real_second_tool_then_next_decision(self):
        events=[]
        def hook(name,task):
            if name in ('after_decision','tool_after_commit'):events.append(name)
        c=await self.control(hook=hook);await self.assert_pending(c)
        self.assertEqual(events,['after_decision','tool_after_commit','after_decision','tool_after_commit','after_decision'])
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),2)

    async def test_duplicate_action_same_key_does_not_execute_twice(self):
        def script(bodies,c):
            duplicate=copy.deepcopy(bodies[1]);duplicate['plan']['execute_keys']=['inspect_short']
            follow=copy.deepcopy(bodies[1]);follow['base_revision']=2
            end=copy.deepcopy(bodies[2]);end['base_revision']=3
            return [bodies[0],duplicate,follow,end]
        c=await self.control(script=script);await self.assert_pending(c,4)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_action_keys'),2)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_batches'),2)

    async def test_alias_and_explicit_default_share_stable_action_id(self):
        def script(bodies,c):
            alias=copy.deepcopy(bodies[1]['plan']['actions'][0]);alias['key']='same_read_alias';alias['args']['start_byte']=0
            duplicate=copy.deepcopy(bodies[1]);duplicate['plan']['actions'].append(alias);duplicate['plan']['execute_keys']=['same_read_alias']
            follow=copy.deepcopy(bodies[1]);follow['base_revision']=2;follow['plan']['actions'].append(alias)
            end=copy.deepcopy(bodies[2]);end['base_revision']=3;end['plan']['actions'].append(alias)
            return [bodies[0],duplicate,follow,end]
        c=await self.control(script=script);await self.assert_pending(c,4)
        with c.db.read() as conn:
            rows=conn.execute('SELECT action_key,action_id FROM investigation_action_keys ORDER BY action_key').fetchall()
        mapping=dict(rows)
        self.assertEqual(mapping['inspect_short'],mapping['same_read_alias'])
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_actions'),2)

    async def test_unselected_plan_action_can_be_revised(self):
        def script(bodies,c):
            bodies[0]['plan']['actions'][1]['objective']='Old never-executed objective'
            bodies[0]['plan']['actions'][1]['args']['path']='config/config_02.json'
            # The next decision updates only pending work; no old execution exists.
            return bodies
        c=await self.control(script=script);await self.assert_pending(c)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM plans'),3)

    async def test_executed_definition_cannot_be_changed(self):
        def script(bodies,c):
            bodies[1]['plan']['actions'][0]['args']['path']='config/config_01.json'
            return bodies
        c=await self.control(script=script);result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'PLAN_EXECUTED_ACTION_CONFLICT')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),1)
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_report_snapshots'),0)

    async def test_executed_action_cannot_be_removed_from_plan(self):
        def script(bodies,c):bodies[1]['plan']['actions']=bodies[1]['plan']['actions'][1:];return bodies
        c=await self.control(script=script);result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'PLAN_EXECUTED_ACTION_CONFLICT')

    async def test_uncompleted_dependency_blocks_tool_dispatch(self):
        def script(bodies,c):
            bodies[0]['plan']['actions'][0]['depends_on']=['inspect_other'];return bodies
        c=await self.control(script=script);result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'PLAN_DEPENDENCY_NOT_COMPLETED')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),0)

    async def test_completed_dependency_allows_the_next_batch(self):
        def script(bodies,c):
            for b in bodies:b['plan']['actions'][1]['depends_on']=['inspect_short']
            return bodies
        c=await self.control(script=script);await self.assert_pending(c)

    async def test_old_revision_cannot_advance_another_round(self):
        def script(bodies,c):bodies[1]['base_revision']=0;return bodies
        c=await self.control(script=script);result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'STALE_INVESTIGATION_REVISION')
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),1)

    async def test_model_cannot_confirm_hypothesis_claim_or_root_cause(self):
        mutations=[lambda b:b['proposals'].update(supported_root_causes=['guessed']),
                   lambda b:b['proposals']['claims'][0].update(state='confirmed'),
                   lambda b:b['proposals']['hypotheses'][0].update(state='supported')]
        for mutate in mutations:
            with self.subTest(mutate=mutate):
                def script(bodies,c):mutate(bodies[1]);return bodies
                c=await self.control(script=script);result=await c.run()
                self.assertEqual(result.execution_status,'failed')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
                self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),1)

    async def test_counterevidence_cannot_be_dropped_by_later_revision(self):
        def script(bodies,c):
            bodies[1]['proposals']['hypotheses'][0]['counter_refs']=bodies[1]['proposals']['hypotheses'][0].pop('support_refs')
            bodies[1]['proposals']['hypotheses'][0]['support_refs']=[]
            # Last proposal omits the existing counter reference.
            return bodies
        c=await self.control(script=script);result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'INVESTIGATION_HISTORY_CONFLICT')
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),2)

    async def test_stop_snapshot_is_idempotent_and_cannot_be_completed_without_report_gate(self):
        c=await self.control();before=await self.assert_pending(c)
        again=await c.run()
        self.assertEqual(again.execution_status,'running');self.assertEqual(len(c.fake.receipts),3)
        self.assertEqual(InvestigationExecutionRepository(c.db).pending_snapshot(c.task,'p'),before)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)
        self.assertEqual(c.repo.tasks.slots()[0]['state'],'active')

    async def test_verification_ready_is_unreviewed_snapshot_not_a_root_cause(self):
        def script(bodies,c):bodies[-1]['plan']['stop_reason']='verification_ready';return bodies
        c=await self.control(script=script);snapshot=await self.assert_pending(c)
        self.assertEqual(snapshot['reason'],'verification_ready');self.assertFalse(snapshot['report_validated'])
        self.assertEqual(snapshot['investigation_outcome'],'not_concluded')

    async def test_model_and_tool_budget_exhaustion_do_not_generate_insufficient_report(self):
        for budget,error in ((BudgetLimits(model_attempts=2),'BUDGET_EXCEEDED'),(BudgetLimits(max_rounds=2),'BUDGET_EXCEEDED'),
                             (BudgetLimits(tool_attempts=1),'BUDGET_EXCEEDED')):
            with self.subTest(budget=budget):
                c=await self.control(budget=budget);result=await c.run()
                self.assertEqual((result.execution_status,result.investigation_outcome),('failed','not_concluded'))
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'),error)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_report_snapshots'),0)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)

    async def test_deadline_at_model_result_and_at_awaiting_report_is_enforced(self):
        fired=False
        def hook(name,task):
            nonlocal fired
            if name=='after_result' and not fired:fired=True;c.clock.advance(180_000_000)
        c=await self.control(hook=hook);result=await c.run()
        self.assertEqual(result.execution_status,'timed_out')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_execution_revisions'),0)
        c2=await self.control();await self.assert_pending(c2);c2.clock.advance(180_000_000)
        result=await c2.run();self.assertEqual(result.execution_status,'timed_out')

    async def test_cancel_intent_at_saved_result_wins_over_investigation_acceptance(self):
        def hook(name,task):
            if name=='after_result':c.repo.tasks.request_cancel('cancel',task,'p')
        c=await self.control(hook=hook);result=await c.run()
        self.assertEqual(result.execution_status,'cancelled')
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),0)

    async def test_unknown_model_result_never_redispatches_or_releases_budget(self):
        c=await self.control()
        from agent_task_platform.models.scripted import FakeModel
        c.fake=FakeModel(c.clock,(FakeStep(fault=Fault.TRANSPORT),))
        c.gateway.adapter=c.fake
        result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'MODEL_RESULT_UNKNOWN')
        self.assertEqual(len(c.fake.receipts),1)
        self.assertGreater(c.scalar('SELECT SUM(outstanding_reserved) FROM budget_balances'),0)
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),0)

    async def test_duplicate_engine_wakes_share_one_investigation(self):
        c=await self.control();await c.engine.start()
        results=await asyncio.gather(*(c.engine.run(c.task,'p') for _ in range(12)))
        self.assertTrue(all(r.execution_status=='running' for r in results))
        self.assertEqual(len(c.fake.receipts),3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_execution_revisions'),3)

    async def test_parallel_direct_accept_same_result_has_one_effect(self):
        arrived=asyncio.Event();release=asyncio.Event()
        async def hook(name,task):
            if name=='after_result' and c.scalar('SELECT rounds_used FROM tasks')==1:
                arrived.set();await release.wait()
        c=await self.control(hook=hook);running=asyncio.create_task(c.run())
        try:
            await asyncio.wait_for(arrived.wait(),5)
            attempt=c.scalar('SELECT attempt_id FROM runtime_results LIMIT 1');version=c.version;gate=Barrier(2)
            work=c.engine.io._work
            def at_gate(owner,fn,args,kwargs):
                if fn==c.repo.accept:gate.wait()
                return work(owner,fn,args,kwargs)
            async def accept(n):
                async with c.engine.io.scope(c.task,'p',issuer=c.engine._io_issuer):
                    await c.engine.io.call(c.repo.snapshot,c.task,'p')
                    return await c.engine.io.call(c.repo.accept,f'direct:{n}',attempt,'p',expected_version=version)
            with patch.object(c.engine.io,'_work',side_effect=at_gate):
                results=await asyncio.gather(*(accept(n) for n in range(8)))
            self.assertEqual(len({r.result['decision_id'] for r in results}),1)
            self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),1)
            release.set();await asyncio.wait_for(running,15)
            self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),3)
        finally:release.set();await asyncio.gather(running,return_exceptions=True)

    async def test_one_syntax_correction_consumes_attempt_not_new_round(self):
        c=await self.control(syntax_errors=1);await self.assert_pending(c,4)
        self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'),3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),4)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_bindings'),4)
        self.assertEqual(c.scalar("SELECT COUNT(*) FROM runtime_decisions WHERE disposition='syntax_rejected'"),1)

    async def test_second_syntax_failure_is_terminal_without_tools(self):
        c=await self.control(syntax_errors=2);result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(len(c.fake.receipts),2)
        self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'),1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),0)
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),0)

    async def test_known_429_retry_uses_same_context_and_original_budget(self):
        c=await self.control(known_retry=True)
        async def drive():
            while c.engine.state!='closed':
                await asyncio.sleep(.01)
                c.clock.advance(100_000)
        ticking=asyncio.create_task(drive())
        try:
            await self.assert_pending(c,4)
            self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'),3)
            with c.db.read() as conn:
                requests=[r[0] for r in conn.execute('SELECT request_json FROM runtime_invocations ORDER BY context_version LIMIT 2')]
            self.assertEqual(requests[0],requests[1])
        finally:ticking.cancel();await asyncio.gather(ticking,return_exceptions=True)

    async def test_cancel_and_direct_revision_acceptance_obey_transaction_order(self):
        arrived=asyncio.Event();release=asyncio.Event()
        async def hook(name,task):
            if name=='after_result':arrived.set();await release.wait()
        c=await self.control(hook=hook);running=asyncio.create_task(c.run())
        try:
            await asyncio.wait_for(arrived.wait(),5)
            attempt=c.scalar('SELECT attempt_id FROM runtime_results LIMIT 1');version=c.version;gate=Barrier(2)
            work=c.engine.io._work
            def at_gate(owner,fn,args,kwargs):
                if fn==c.repo.accept:gate.wait()
                return work(owner,fn,args,kwargs)
            def cancel():gate.wait();return c.repo.tasks.request_cancel('race-cancel',c.task,'p')
            async with c.engine.io.scope(c.task,'p',issuer=c.engine._io_issuer):
                await c.engine.io.call(c.repo.snapshot,c.task,'p')
                with ThreadPoolExecutor(max_workers=1) as pool,patch.object(c.engine.io,'_work',side_effect=at_gate):
                    two=pool.submit(cancel)
                    try:accepted=(await c.engine.io.call(c.repo.accept,'race-accept',attempt,'p',expected_version=version)).result
                    except (InvalidState,Conflict):accepted=None
                    two.result()
            self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),1 if accepted else 0)
            if accepted:
                with c.db.read() as conn:
                    events={r['event_type']:r['seq'] for r in conn.execute('SELECT * FROM events')}
                    self.assertLess(events['investigation_revision_accepted'],events['cancel_requested'])
            release.set();result=await asyncio.wait_for(running,10)
            self.assertEqual(result.execution_status,'cancelled')
            self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),0)
        finally:release.set();await asyncio.gather(running,return_exceptions=True)

    async def test_false_field_check_remains_failed_and_does_not_confirm_hypothesis(self):
        def script(bodies,c):
            for b in bodies[1:]:b['proposals']['claims'][0]['value']=999
            return bodies
        # Registering control contexts includes their expected deterministic results.
        c=await self.control(script=script)
        snapshot=await self.assert_pending(c)
        check=next(v for v in snapshot['checks'] if v['claim_id']=='c1')
        self.assertEqual(check['result'],'fail');self.assertEqual(check['semantic_status'],'not_reviewed')

    async def test_independent_two_action_batch_executes_once_each(self):
        def script(bodies,c):
            bodies[0]['plan']['execute_keys']=['inspect_short','inspect_other']
            # The second decision requests an already completed action, which is a no-op.
            return bodies
        c=await self.control(script=script);await self.assert_pending(c)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_batches'),1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_actions'),2)

    async def test_unauthorized_tool_plan_is_rejected_before_any_tool_execution(self):
        def script(bodies,c):
            bodies[0]['plan']['actions'][0]['args']['path']='../private/answer.json'
            return bodies
        # No illegal source is read by the private registry builder because it
        # stops enumerating future contexts at an intentionally invalid plan.
        c=await self.control(script=script);result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)

    async def test_pending_snapshot_deadline_and_cancel_keep_control_supervision(self):
        for cause in ('deadline','cancel'):
            with self.subTest(cause=cause):
                c=await self.control();await self.assert_pending(c)
                monitor=c.engine._pending_report_controls[('p',c.task)]
                if cause=='cancel':c.repo.tasks.request_cancel('cancel-pending',c.task,'p')
                c.clock.advance(180_000_000 if cause=='deadline' else 250_000)
                await asyncio.wait_for(asyncio.shield(monitor),5)
                self.assertEqual(c.repo.tasks.get(c.task,'p').execution_status,'timed_out' if cause=='deadline' else 'cancelled')
                self.assertEqual(c.repo.tasks.slots()[0]['state'],'free')
                self.assertEqual(len(c.fake.receipts),3)

    async def test_investigation_acceptance_rollback_and_lost_receipt_are_atomic(self):
        from agent_task_platform.domain.errors import CommitUnknown
        for phase in ('before_commit','after_commit_before_receipt'):
            with self.subTest(phase=phase):
                fired=False
                async def hook(name,task):
                    nonlocal fired
                    if name!='after_result' or fired:return
                    fired=True
                    attempt=c.scalar('SELECT attempt_id FROM runtime_results LIMIT 1');version=c.version
                    def fault(current,command):
                        if current==phase and command=='fault-accept':raise RuntimeError('controlled transaction fault')
                    c.db.fault_hook=fault
                    try:
                        with self.assertRaises(CommitUnknown if phase=='after_commit_before_receipt' else RuntimeError):
                            await c.engine.io.call(c.repo.accept,'fault-accept',attempt,'p',expected_version=version)
                    finally:c.db.fault_hook=None
                    receipt=c.db.reconcile('fault-accept')
                    self.assertEqual(receipt is None,phase=='before_commit')
                    self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),0 if phase=='before_commit' else 1)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_actions'),0 if phase=='before_commit' else 1)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_execution_revisions'),0 if phase=='before_commit' else 1)
                c=await self.control(hook=hook);await self.assert_pending(c)

    async def test_forged_source_reference_rejects_whole_revision_without_tools(self):
        def script(bodies,c):
            bodies[1]['proposals']['claims'][0]['evidence_id']='f'*64
            return bodies
        c=await self.control(script=script);result=await c.run()
        self.assertEqual(result.execution_status,'failed')
        self.assertEqual(c.scalar('SELECT head_revision FROM investigation_tasks'),1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),1)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM investigation_claims'),0)

    async def test_conflict_proposal_is_persisted_without_self_validation(self):
        def script(bodies,c):
            final=bodies[2]['proposals']
            final['conflicts']=[dict(conflict_id='x1',claim_ids=['c1','c2'],reason='Different fixture values need scope review; not automatically a contradiction')]
            return bodies
        c=await self.control(script=script);snapshot=await self.assert_pending(c)
        self.assertEqual(len(snapshot['proposals']['conflicts']),1)
        self.assertEqual(c.scalar('SELECT state FROM investigation_conflicts'),'candidate')
        self.assertEqual(c.scalar('SELECT semantic_status FROM investigation_conflicts'),'not_reviewed')

    async def test_execution_cannot_bypass_frozen_context_through_legacy_prepare_port(self):
        c=await self.control()
        await c.engine.start()
        async with c.engine.io.scope(c.task,'p',issuer=c.engine._io_issuer):
            with self.assertRaisesRegex(InvalidInput,'INVESTIGATION_CONTEXT_REQUIRED'):
                await c.engine.io.call(c.repo.prepare,'unbound-input',c.task,'p',expected_version=c.version,invocation_id='unbound-input',
                    model_input=c.inputs[0],profile=c.profile,counter=c.counter)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM contexts'),0)
        await self.assert_pending(c)


class InvestigationDecisionTests(unittest.TestCase):
    def test_protocol_rejects_reports_checks_statuses_unknown_fields_and_bad_graph(self):
        a=action('one','config/config_02.json')
        valid=decision(0,empty(),[a],['one'])
        self.assertEqual(InvestigationDecision.loads(canonical_json(valid)).payload,valid)
        changes=[lambda v:v.update(root_cause='guessed'),lambda v:v.update(base_revision=True),
                 lambda v:v['plan'].update(stop_reason='root_cause_supported'),lambda v:v['proposals'].update(checks=[]),
                 lambda v:v['plan']['actions'][0]['depends_on'].append('one'),
                 lambda v:v['plan'].update(execute_keys=['absent']),lambda v:v['plan']['actions'][0].update(tool_name='shell'),
                 lambda v:v['plan'].update(execute_keys=[],stop_reason='evidence_exhausted',missing_evidence=[])]
        for mutate in changes:
            with self.subTest(mutate=mutate),self.assertRaises(DecisionError):
                obj=copy.deepcopy(valid);mutate(obj);InvestigationDecision(obj)

    def test_decision_bounds_and_duplicate_keys(self):
        for count in (9,):
            actions=[action(f'a{i}','config/config_02.json') for i in range(count)]
            with self.assertRaises(DecisionError):InvestigationDecision(decision(0,empty(),actions,['a0']))
        with self.assertRaises(DecisionError):InvestigationDecision.loads('{"protocol":"x","protocol":"x"}')
        with self.assertRaises(DecisionError) as error:InvestigationDecision.loads('{')
        self.assertTrue(error.exception.syntax)
