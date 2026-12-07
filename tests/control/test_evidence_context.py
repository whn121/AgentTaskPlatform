import asyncio
import copy
import hashlib
import json
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from agent_task_platform.domain.errors import BudgetExceeded,Conflict,InvalidInput,InvalidState,NotFound
from agent_task_platform.domain.types import canonical_json,content_hash
from agent_task_platform.investigation.context import prefix
from agent_task_platform.investigation.context_repository import EvidenceContextRepository
from agent_task_platform.investigation.query import EvidenceQueryRepository,InvestigationFocus,EvidenceFilter
from agent_task_platform.models.contracts import ModelInput,Message,ModelRequest,FakeTokenCounter
from agent_task_platform.runtime.checkpoints import CheckpointError
from agent_task_platform.runtime.context import restore_input
from evidence_context_support import ContextControl


class EvidenceContextTests(unittest.TestCase):
    def control(self,*,collect=True,**kw):
        tmp=TemporaryDirectory();self.addCleanup(tmp.cleanup)
        c=ContextControl(tmp.name,**kw);self.addCleanup(c.close)
        if collect:c.collected(last_call=c.fixture_revision==1)
        if collect and c.fixture_revision==1:
            a=c.scalar('SELECT attempt_id FROM runtime_results ORDER BY rowid DESC LIMIT 1');c.record(a)
        return c,EvidenceContextRepository(c.db)

    def select(self,c):
        c.query();return c.selection().result['selection_id']

    def test_below_threshold_keeps_full_originals_and_records_exact_views(self):
        c,repo=self.control(mode='full');sid=self.select(c);saved=repo.restore(c.task,'p',sid)
        self.assertEqual(saved['body']['mode'],'full:0')
        self.assertTrue(all(v['visibility']=='full_excerpt' for v in saved['mapping']))
        self.assertEqual(saved['body']['pre_hash'],saved['body']['post_hash'])
        self.assertEqual(saved['body']['input_tokens'],100)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),2)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_bindings'),0)

    def test_eighty_percent_triggers_deterministic_derived_prefix_summary(self):
        c,repo=self.control();sid=self.select(c);saved=repo.restore(c.task,'p',sid)
        packet=json.loads(saved['model_input'].messages[1].content)['evidence_context']
        self.assertEqual(saved['body']['mode'],'summary:0')
        self.assertNotEqual(saved['body']['pre_hash'],saved['body']['post_hash'])
        for v in packet['views']:
            self.assertEqual(v['visibility'],'summary');self.assertNotIn('content',v)
            summary=v['derived_summary']
            self.assertEqual(summary['parent_evidence_id'],v['evidence_id'])
            self.assertFalse(summary['complete'])
            self.assertEqual(hashlib.sha256(summary['quote'].encode()).hexdigest(),summary['quote_hash'])
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),2)

    def test_index_only_projection_cannot_masquerade_as_original(self):
        c,repo=self.control(mode='index');sid=self.select(c)
        saved=repo.restore(c.task,'p',sid)
        self.assertTrue(all(v['visibility']=='index_only' for v in saved['mapping']))
        c.prepare_selection(sid)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM context_evidence WHERE context_version=3'),0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_bindings'),1)
        with c.db.read() as conn:
            from agent_task_platform.investigation.state import evidence
            with self.assertRaises(InvalidInput):evidence(conn,c.task,3,c.views[0]['evidence_id'],c.bundle)

    def test_refetch_rehashes_original_and_rehydrate_creates_new_version(self):
        c,repo=self.control();sid=self.select(c);before=repo.restore(c.task,'p',sid)['request']
        ref=c.fixture_reload_refs[0]
        original=repo.refetch('refetch',c.task,'p',sid,ref).result
        self.assertEqual(original['evidence_id'],ref)
        self.assertEqual(hashlib.sha256(original['content'].encode()).hexdigest(),original['view_hash'])
        hydrated=repo.rehydrate('rehydrate',c.task,'p',sid,(ref,),profile=c.profile,counter=c.counter).result
        new=repo.restore(c.task,'p',hydrated['selection_id'])
        self.assertEqual(hydrated['selection_version'],2)
        item=next(v for v in new['mapping'] if v['evidence_id']==ref)
        self.assertEqual(item['visibility'],'full_excerpt');self.assertTrue(item['reloaded'])
        self.assertEqual(repo.restore(c.task,'p',sid)['request'],before)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),2)
        c.prepare_selection(hydrated['selection_id'])
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM context_evidence WHERE context_version=3'),1)
        self.assertGreaterEqual(c.scalar("SELECT COUNT(*) FROM events WHERE event_type='evidence_refetched'"),2)

    def test_refetch_does_not_read_latest_source_file_or_external_corpus(self):
        c,repo=self.control();sid=self.select(c)
        ref=c.views[0]['evidence_id'];original_text=c.views[0]['content']
        # Already acquired immutable DB evidence remains the source of a refetch.
        path=Path(c.root)/'public'/c.views[0]['path'];path.write_text('{}')
        with patch('agent_task_platform.tools.snapshots.read_raw',side_effect=AssertionError('no external source read')):
            self.assertEqual(repo.refetch('reload',c.task,'p',sid,ref).result['content'],original_text)
        with self.assertRaises(NotFound):repo.refetch('missing',c.task,'p',sid,'f'*64)

    def test_hash_corruption_blocks_refetch_without_publishing_a_new_context(self):
        c,repo=self.control();sid=self.select(c)
        def corrupt(conn):
            conn.execute('DROP TRIGGER evidence_frozen');conn.execute("UPDATE evidence SET content='changed'");return {}
        c.db.command('corrupt','test_only',{},corrupt)
        with self.assertRaises(CheckpointError):repo.refetch('reload',c.task,'p',sid,c.views[0]['evidence_id'])
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_selections'),1)

    def test_all_hypothesis_counterevidence_and_current_support_remain_exact(self):
        c,repo=self.control(revision=1);sid=self.select(c);saved=repo.restore(c.task,'p',sid)
        self.assertTrue(all(v['visibility']=='full_excerpt' and v['mandatory'] for v in saved['mapping']))
        self.assertTrue(any('counter' in v['roles'] for v in saved['mapping']))
        self.assertTrue(any('support' in v['roles'] for v in saved['mapping']))
        data=json.loads(saved['model_input'].messages[1].content)
        self.assertEqual(data['investigation_proposals']['hypotheses'][0]['unverified_premises'],json.loads(c.proposal)['hypotheses'][0]['unverified_premises'])
        self.assertEqual(data['budget_limits']['max_rounds'],8)
        self.assertEqual(data['budget_limits']['tool_attempts'],12)

    def test_required_evidence_can_be_kept_outside_filter_without_being_mislabeled(self):
        # Freeze the filter before constructing registered candidate inputs.
        c,repo=self.control(collect=False)
        # A separate correctly registered fixture uses a configuration filter.
        c.close()
        tmp=TemporaryDirectory();self.addCleanup(tmp.cleanup)
        from investigation_support import PUBLIC
        from agent_task_platform.investigation.case_bundle import CaseBundle
        from agent_task_platform.domain.types import content_hash
        bundle=CaseBundle.load(PUBLIC)
        snapshot=content_hash(dict(project='p',manifest=dict(version='snapshot-v1',policy='reviewed-redacted-v1',files=bundle.snapshot_entries)))
        second=ContextControl(tmp.name,revision=1,filters=EvidenceFilter('p',snapshot,config_id='config_02'))
        self.addCleanup(second.close);a=second.collected();second.record(a)
        second.query();sid=second.selection().result['selection_id']
        mapping=EvidenceContextRepository(second.db).restore(second.task,'p',sid)['mapping']
        self.assertEqual(len(mapping),2)
        outside=[v for v in mapping if v['outside_query_filter']]
        self.assertEqual(len(outside),1);self.assertIn('counter',outside[0]['roles']);self.assertEqual(outside[0]['visibility'],'full_excerpt')

    def test_conflict_claim_evidence_is_protected(self):
        def mutate(p,views):
            p['claims'].append(dict(p['claims'][0],claim_id='c2',value=301))
            p['conflicts']=[dict(conflict_id='x1',claim_ids=['c1','c2'],reason='Needs independent review')]
        c,repo=self.control(revision=1,mutate=mutate);sid=self.select(c)
        self.assertTrue(any('conflict' in m['roles'] and m['visibility']=='full_excerpt' for m in repo.restore(c.task,'p',sid)['mapping']))

    def test_mandatory_evidence_over_window_fails_without_silent_omission(self):
        c,repo=self.control(revision=1,counts=lambda candidate:7000)
        c.query();before=c.scalar('SELECT COUNT(*) FROM attempts')
        with self.assertRaisesRegex(InvalidInput,'CONTEXT_BUDGET_EXCEEDED'):c.selection()
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_selections'),0)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),before)

    def test_optional_omission_has_explicit_mapping_and_is_deterministic(self):
        c,repo=self.control(counts=lambda candidate:100 if candidate.mode=='index:2' else 7000)
        sid=self.select(c);saved=repo.restore(c.task,'p',sid)
        self.assertEqual(saved['body']['mode'],'index:2')
        self.assertTrue(all(v['visibility']=='omitted' and v['reason']=='optional_budget_omission' for v in saved['mapping']))
        self.assertEqual(json.loads(saved['model_input'].messages[1].content)['evidence_context']['views'],[])

    def test_threshold_equality_and_hard_window_equality(self):
        for full,compact,expected in ((4915,100,'full:0'),(4916,100,'summary:0'),(7000,6144,'summary:0')):
            with self.subTest(full=full,compact=compact):
                c,repo=self.control(counts=lambda candidate,full=full,compact=compact:full if candidate.mode=='full:0' else compact)
                sid=self.select(c);self.assertEqual(repo.restore(c.task,'p',sid)['body']['mode'],expected)

    def test_frozen_counter_and_profile_must_match_no_character_token_fallback(self):
        c,repo=self.control();c.query()
        wrong=FakeTokenCounter((),())
        with self.assertRaises(Conflict):repo.create('wrong-counter',c.task,'p',c.fixture_query_id,profile=c.profile,counter=wrong)
        with self.assertRaises(Conflict):repo.create('wrong-profile',c.task,'p',c.fixture_query_id,profile=replace(c.profile,input_soft_limit=100),counter=c.counter)
        with patch.object(c.counter,'count_input',side_effect=InvalidInput('STUB_INPUT_UNRECOGNIZED')):
            with self.assertRaisesRegex(InvalidInput,'STUB_INPUT_UNRECOGNIZED'):c.selection()
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_selections'),0)

    def test_context_creation_is_not_budget_reservation_but_prepare_is(self):
        c,repo=self.control();c.query()
        before=c.scalar('SELECT SUM(outstanding_reserved) FROM budget_balances')
        sid=c.selection().result['selection_id']
        self.assertEqual(c.scalar('SELECT SUM(outstanding_reserved) FROM budget_balances'),before)
        receipt=c.prepare_selection(sid);attempt=receipt.result['attempt_id']
        self.assertEqual(c.scalar("SELECT input_tokens FROM contexts WHERE context_version=3"),100)
        self.assertGreater(c.scalar('SELECT SUM(outstanding_reserved) FROM budget_balances'),before)
        self.assertEqual(c.scalar("SELECT dispatch_state FROM attempts WHERE attempt_id=?",(attempt,)),'reserved')
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_bindings'),1)

    def test_remaining_input_token_byte_and_fee_limits_are_enforced(self):
        # Test-only lower ceilings preserve settled usage, ledger balances and consistency.
        for resource in ('input_tokens','input_bytes','output_tokens','output_bytes','cost_nano_usd','model_attempts'):
            with self.subTest(resource=resource):
                c,repo=self.control();c.query()
                def lower(conn):
                    conn.execute('UPDATE budget_balances SET limit_amount=settled_amount+outstanding_reserved WHERE task_id=? AND resource=?',(c.task,resource));return {}
                c.db.command('lower','test_only',{},lower)
                with self.assertRaises(BudgetExceeded):c.selection()
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_selections'),0)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),2)

    def test_deadline_cancel_and_budget_change_after_selection_block_prepare(self):
        for change in ('deadline','cancel','budget'):
            with self.subTest(change=change):
                c,repo=self.control();sid=self.select(c)
                if change=='deadline':c.clock.advance(180_000_000)
                elif change=='cancel':c.repo.tasks.request_cancel('cancel',c.task,'p')
                else:
                    c.db.command('lower','test_only',{},lambda conn:(conn.execute("UPDATE budget_balances SET limit_amount=settled_amount WHERE resource='model_attempts'"),{})[1])
                with self.assertRaises((InvalidState,BudgetExceeded)):c.prepare_selection(sid)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_bindings'),0)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),2)

    def test_original_and_hydrated_inputs_are_frozen_across_restore_without_sorting(self):
        c,repo=self.control();sid=self.select(c);old=repo.restore(c.task,'p',sid)['request']
        with (patch('agent_task_platform.investigation.query.rank',side_effect=AssertionError('no historical ranking')),
              patch('agent_task_platform.investigation.context.candidates',side_effect=AssertionError('no historical recompilation'))):
            saved=repo.restore(c.task,'p',sid)
            self.assertEqual(saved['request'],old)
            c.prepare_selection(sid)
            self.assertEqual(c.repo.invocation(c.scalar('SELECT attempt_id FROM runtime_invocations WHERE context_version=3'),'p')['invocation']['request_json'],canonical_json(old))

    def test_changed_projection_or_unpersisted_selection_rolls_back_reservation(self):
        c,repo=self.control();sid=self.select(c)
        saved=repo.restore(c.task,'p',sid)['request'];data=json.loads(saved['messages'][1]['content'])
        data['evidence_context']['views'][0]['derived_summary']['quote']='forged'
        altered=copy.deepcopy(saved);altered['messages'][1]['content']=canonical_json(data)
        # Use the real reservation transaction with a forged packet; do not mutate a frozen counter.
        from agent_task_platform.domain.types import Reservation
        with self.assertRaises(CheckpointError):
            c.repo.budget.reserve('forged',c.task,'p',expected_version=c.version,logical_action_id='round:3',request_hash='synthetic-forged',
                reservation=Reservation(100,len(canonical_json(altered).encode()),1024,8192,1000,c.profile.price.version),
                runtime_request=dict(invocation_id='forged',model_input=altered,counter_fingerprint=c.counter.fingerprint,input_revision=0,
                                     deadline_at_us=c.clock.now().utc_us+30_000_000))
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),2)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_bindings'),0)

    def test_repeated_create_command_is_idempotent_after_budget_changes(self):
        c,repo=self.control();c.query();one=c.selection()
        c.prepare_selection(one.result['selection_id'])
        replay=c.selection();self.assertTrue(replay.replayed);self.assertEqual(replay.result,one.result)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_selections'),1)

    def test_concurrent_same_selection_command_has_one_effect(self):
        c,repo=self.control();c.query();gate=Barrier(6)
        def save(_):gate.wait();return c.selection().result
        with ThreadPoolExecutor(max_workers=6) as pool:results=list(pool.map(save,range(6)))
        self.assertTrue(all(r==results[0] for r in results))
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_selections'),1)

    def test_real_fake_model_receives_exact_bound_input_and_counts_original_attempt_budget(self):
        c,repo=self.control();sid=self.select(c);attempt=c.prepare_selection(sid).result['attempt_id']
        c.repo.budget.authorize_dispatch('dispatch-selected',attempt,'p')
        self.assertTrue(c.repo.budget.consume_dispatch_permit(attempt,'p'))
        bound=c.repo.invocation(attempt,'p');inv=bound['invocation'];a=bound['attempt']
        request=restore_input(json.loads(inv['request_json']))
        req=ModelRequest(c.task,'p',bound['action'],attempt,a['step_id'],a['context_version'],a['attempt_no'],c.profile.version,
                         inv['request_hash'],request,bound['input_tokens'],inv['deadline_monotonic_us'])
        response=asyncio.run(c.fake.complete(req,asyncio.Event()))
        c.repo.store_result('selected-result',attempt,'p',counter=c.counter,response=response)
        self.assertEqual(request.payload(),repo.restore(c.task,'p',sid)['request'])
        self.assertEqual(len(c.fake.receipts),3)
        self.assertEqual(c.scalar('SELECT rounds_used FROM tasks'),3)
        self.assertEqual(c.scalar("SELECT settled_amount FROM budget_balances WHERE resource='model_attempts'"),3)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM reports'),0)

    def test_context_and_query_records_are_append_only(self):
        c,repo=self.control();sid=self.select(c)
        for n,table in enumerate(('evidence_queries','evidence_query_items','evidence_query_pages','evidence_context_selections','evidence_context_views')):
            with self.subTest(table=table),self.assertRaises(Conflict):
                c.db.command(f'delete:{n}','test_only',{},lambda conn,table=table:(conn.execute(f'DELETE FROM {table}'),{})[1])
        self.assertEqual(repo.restore(c.task,'p',sid)['selection_id'],sid)

    def test_utf8_prefix_range_is_exact_and_summary_is_never_an_evidence(self):
        source='证据🙂'*100
        short=prefix(source)
        self.assertTrue(source.startswith(short));self.assertLessEqual(len(short.encode()),96)
        self.assertEqual(short.encode().decode(),short)

    def test_long_optional_originals_really_reduce_bytes_without_changing_evidence(self):
        import shutil
        from investigation_support import PUBLIC
        tmp=TemporaryDirectory();self.addCleanup(tmp.cleanup)
        public=Path(tmp.name)/'unit-public';shutil.copytree(PUBLIC,public)
        manifest=json.loads((public/'release/case.json').read_text())
        for cfg in manifest['configs']:
            path=public/cfg['path'];data=json.loads(path.read_text());data['unit_test_padding']='x'*800
            raw=(canonical_json(data)+'\n').encode();path.write_bytes(raw)
            artifact=manifest['artifacts'][cfg['path']];artifact.update(hash=hashlib.sha256(raw).hexdigest(),size=len(raw))
            cfg['content_hash']=artifact['hash']
        (public/'release/case.json').write_text(canonical_json(manifest))
        c,repo=self.control(public_root=public)
        hashes={v['evidence_id']:v['view_hash'] for v in c.views}
        sid=self.select(c);saved=repo.restore(c.task,'p',sid)
        self.assertLess(saved['body']['input_bytes'],len(c.fixture_options[0].request_json.encode()))
        with c.db.read() as conn:
            self.assertEqual({r[0]:r[1] for r in conn.execute('SELECT evidence_id,view_hash FROM evidence')},hashes)

    def test_unpersisted_selection_is_rejected_by_real_reservation_transaction(self):
        c,repo=self.control();c.query()
        request=c.fixture_options[1].request.payload()
        from agent_task_platform.domain.types import Reservation
        with self.assertRaises(CheckpointError):
            c.repo.budget.reserve('no-selection',c.task,'p',expected_version=c.version,logical_action_id='round:3',request_hash='synthetic-unpersisted',
                reservation=Reservation(100,len(canonical_json(request).encode()),1024,8192,1000,c.profile.price.version),
                runtime_request=dict(invocation_id='unpersisted',model_input=request,counter_fingerprint=c.counter.fingerprint,input_revision=0,
                                     deadline_at_us=c.clock.now().utc_us+30_000_000))
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM attempts'),2)
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_bindings'),0)

    def test_context_projection_tampering_is_detected_on_recovery(self):
        c,repo=self.control();sid=self.select(c);c.prepare_selection(sid)
        def corrupt(conn):
            conn.execute('DROP TRIGGER evidence_context_views_no_update')
            conn.execute("UPDATE evidence_context_views SET payload_json=json_set(payload_json,'$.mandatory',true)");return {}
        c.db.command('corrupt','test_only',{},corrupt)
        with self.assertRaises(CheckpointError):repo.restore(c.task,'p',sid)
        with self.assertRaises(CheckpointError):c.repo.snapshot(c.task,'p')

    def test_compilation_racing_with_control_or_checkpoint_advancement_is_rejected(self):
        c,repo=self.control();c.query()
        original_count=c.counter.count_input;changed=False
        def count(request):
            nonlocal changed
            if not changed:
                changed=True
                c.repo.recover_owner('owner-noop',c.task,'p',expected_version=c.version)
                # Durable control change wins over the candidate being compiled.
                c.repo.tasks.request_cancel('cancel-during-compile',c.task,'p')
            return original_count(request)
        with patch.object(c.counter,'count_input',side_effect=count),self.assertRaises(InvalidState):c.selection()
        self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence_context_selections'),0)
