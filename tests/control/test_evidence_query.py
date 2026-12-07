import copy
import hashlib
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent_task_platform.domain.errors import InvalidInput,InvalidState,NotFound,Conflict
from agent_task_platform.domain.types import canonical_json
from agent_task_platform.investigation.case_bundle import CaseBundle
from agent_task_platform.investigation.query import (EvidenceFilter,InvestigationFocus,EvidenceQueryRepository,rank)
from investigation_support import InvestigationControl,PUBLIC,PLAN,ACTIONS


def unit_log_case(root):
    """Grammar-only synthetic records, NOT measurements or frozen experiment output."""
    public=Path(root)/'unit-public';shutil.copytree(PUBLIC,public)
    records=[dict(timestamp_us=100,request_id='run_02_request_01',message='synthetic unit record, not experiment output'),
             dict(timestamp_us=200,request_id='run_04_request_01',message='synthetic unit record, not experiment output'),
             dict(timestamp_us=300,request_id='run_02_request_02',message='synthetic unit record, not experiment output')]
    raw=('\n'.join(canonical_json(r) for r in records)+'\n').encode()
    (public/'logs').mkdir();(public/'logs/unit.jsonl').write_bytes(raw)
    manifest=json.loads((public/'release/case.json').read_text())
    manifest['artifacts']['logs/unit.jsonl']=dict(kind='log',size=len(raw),hash=hashlib.sha256(raw).hexdigest(),
        scope=dict(build_id=None,config_id=None,run_id=None,request_id=None),origin='fixture_parameter')
    (public/'release/case.json').write_text(canonical_json(manifest))
    plan=json.loads(PLAN);plan['body']['steps'][0]['proposed_tools'].append('query_logs')
    actions=ACTIONS+[dict(tool_name='query_logs',args=dict(source='logs/unit.jsonl',time_start=0,time_end=1000,limit=100,keyword='synthetic unit record'))]
    return public,canonical_json(plan),actions


class EvidenceQueryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        public,plan,actions=unit_log_case(self.tmp.name)
        self.c=InvestigationControl(Path(self.tmp.name)/'control',public_root=public,plan=plan,actions=actions)
        self.addCleanup(self.c.close);self.c.collected(last_call=False)
        self.queries=EvidenceQueryRepository(self.c.db)
        self.n=0

    def search(self,*,focus=InvestigationFocus(),page_size=20,**filters):
        self.n+=1
        return self.queries.search(f'query:{self.n}',self.c.task,'p',EvidenceFilter('p',self.c.snapshot,**filters),focus=focus,page_size=page_size).result

    def test_project_and_snapshot_scope_cannot_be_bypassed(self):
        for project,snapshot in (('other',self.c.snapshot),('p','f'*64)):
            with self.subTest(project=project,snapshot=snapshot),self.assertRaises(InvalidInput):
                self.queries.search('bad:'+project+snapshot,self.c.task,'p',EvidenceFilter(project,snapshot))
        with self.assertRaises(NotFound):self.queries.search('other-project',self.c.task,'other',EvidenceFilter('other',self.c.snapshot))

    def test_build_config_run_request_and_time_filters(self):
        cases=[(dict(build_id='build_01'),3),(dict(config_id='config_02'),4),(dict(run_id='run_02'),2),
               (dict(request_id='run_02_request_01'),1),
               (dict(time_start_us=100,time_end_us=200,clock_domain='utc'),2),
               (dict(run_id='run_02',time_start_us=100,time_end_us=300,clock_domain='utc'),2)]
        for spec,count in cases:
            with self.subTest(spec=spec):self.assertEqual(self.search(**spec)['coverage']['matched_count'],count)

    def test_missing_metadata_is_not_assumed_to_match(self):
        page=self.search(build_id='build_01')
        self.assertEqual(page['coverage']['metadata_unknown_count'],2)
        self.assertTrue(all(v['metadata']['build_id']=='build_01' for v in page['items']))
        page=self.search(time_start_us=100,time_end_us=300,clock_domain='gateway_monotonic')
        self.assertEqual(page['items'],[])
        self.assertEqual(page['coverage']['metadata_unknown_count'],2)

    def test_no_match_is_only_task_acquired_set_coverage(self):
        page=self.search(request_id='unknown_request')
        self.assertEqual(page['items'],[])
        self.assertTrue(page['coverage']['scan_complete'])
        self.assertEqual(page['coverage']['scope'],'task_acquired_evidence_only')
        self.assertEqual(page['coverage']['source_coverage'],'not_asserted')
        self.assertIsNone(page['coverage']['next_cursor'])

    def test_time_filter_does_not_use_collection_time_or_fixture_delay(self):
        page=self.search(time_start_us=600_000,time_end_us=600_000,clock_domain='utc')
        self.assertEqual(page['items'],[])
        with self.c.db.read() as conn:
            acquired=conn.execute('SELECT acquired_at FROM task_evidence LIMIT 1').fetchone()[0]
        self.assertEqual(self.search(time_start_us=acquired,time_end_us=acquired,clock_domain='utc')['items'],[])

    def test_stable_id_breaks_ties_and_question_terms_rank_deterministically(self):
        plain=self.search();ids=[v['evidence_id'] for v in plain['items']]
        self.assertEqual(ids,sorted(ids))
        focused=self.search(focus=InvestigationFocus(question_terms=('"read_wait_budget_ms":300',)))
        self.assertEqual(focused['items'][0]['source_path'],'config/config_02.json')
        self.assertEqual(focused,self.search(focus=InvestigationFocus(question_terms=('"read_wait_budget_ms":300',))))

    def test_required_and_counter_roles_rank_before_literal_matches(self):
        ids=self.search()['items']
        required=ids[-1]['evidence_id'];counter=ids[0]['evidence_id']
        page=self.search(focus=InvestigationFocus(required_refs=(required,),counter_refs=(counter,),question_terms=('300',)))
        self.assertEqual(page['items'][0]['evidence_id'],counter)
        self.assertIn('counter',page['items'][0]['roles'])
        self.assertLess(next(i for i,v in enumerate(page['items']) if v['evidence_id']==required),2)

    def test_page_records_cursor_scope_and_stable_frozen_order(self):
        page=self.search(page_size=2)
        self.assertTrue(page['coverage']['truncated']);self.assertFalse(page['coverage']['complete'])
        ids=[v['evidence_id'] for v in page['items']]
        with patch('agent_task_platform.investigation.query.rank',side_effect=AssertionError('do not rerank history')):
            while page['coverage']['next_cursor']:
                cursor=page['coverage']['next_cursor']
                page=self.queries.page('page:'+str(cursor['offset']),self.c.task,'p',cursor).result
                ids.extend(v['evidence_id'] for v in page['items'])
        self.assertEqual(ids,sorted(ids));self.assertEqual(len(ids),len(set(ids)))
        self.assertTrue(page['coverage']['complete'])
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM evidence_query_pages'),3)

    def test_cursor_tampering_and_cross_query_reuse_are_rejected(self):
        page=self.search(page_size=1);cursor=page['coverage']['next_cursor']
        for change in (dict(offset=999),dict(result_hash='f'*64),dict(query_id='f'*64),dict(offset=True)):
            with self.subTest(change=change),self.assertRaises((InvalidInput,NotFound)):
                self.queries.page('tamper:'+str(change),self.c.task,'p',dict(cursor,**change))

    def test_acquired_membership_is_frozen_until_an_explicit_new_query(self):
        page=self.search(page_size=2);qid=page['query_id']
        # A query page reuses its stored membership even when later queries have different filters.
        self.search(config_id='config_01')
        final=self.queries.page('old-page',self.c.task,'p',page['coverage']['next_cursor']).result
        self.assertEqual(final['query_id'],qid)
        self.assertEqual(final['coverage']['scanned_count'],5)

    def test_query_is_idempotent_and_records_exact_scanned_ranges(self):
        filt=EvidenceFilter('p',self.c.snapshot)
        one=self.queries.search('once',self.c.task,'p',filt)
        two=self.queries.search('once',self.c.task,'p',filt)
        self.assertTrue(two.replayed);self.assertEqual(one.result,two.result)
        for item in one.result['items']:
            self.assertEqual(item['start_line'],item['end_line'])
            self.assertGreaterEqual(item['end_byte'],item['start_byte'])
            self.assertEqual(len(item['source_hash']),64)
        with self.c.db.read() as conn:self.assertEqual(conn.execute('PRAGMA foreign_key_check').fetchall(),[])

    def test_bad_filter_focus_and_missing_required_references_fail(self):
        invalid=[lambda:EvidenceFilter('p',self.c.snapshot,time_start_us=1),
                 lambda:EvidenceFilter('p',self.c.snapshot,time_start_us=True,time_end_us=2,clock_domain='utc'),
                 lambda:EvidenceFilter('p',self.c.snapshot,time_start_us=3,time_end_us=2,clock_domain='utc'),
                 lambda:InvestigationFocus(question_terms=['term']),
                 lambda:self.search(focus=InvestigationFocus(required_refs=('f'*64,))),
                 lambda:self.search(focus=InvestigationFocus(hypothesis_ids=('absent',)))]
        for factory in invalid:
            with self.subTest(factory=factory),self.assertRaises(InvalidInput):factory()

    def test_scan_limit_is_explicit_and_never_reported_complete(self):
        before=self.c.scalar('SELECT COUNT(*) FROM evidence_queries')
        with patch('agent_task_platform.investigation.query.MAX_SCAN',2),self.assertRaisesRegex(InvalidInput,'EVIDENCE_QUERY_SCAN_LIMIT'):
            self.search()
        self.assertEqual(self.c.scalar('SELECT COUNT(*) FROM evidence_queries'),before)

    def test_corrupt_content_is_rejected_before_results_are_published(self):
        def corrupt(conn):
            conn.execute('DROP TRIGGER evidence_frozen')
            conn.execute("UPDATE evidence SET content='tampered' WHERE source_kind='log'");return {}
        self.c.db.command('corrupt','test_only',{},corrupt)
        from agent_task_platform.runtime.checkpoints import CheckpointError
        with self.assertRaises(CheckpointError):self.search()

    def test_query_after_cancel_is_not_admitted(self):
        self.c.repo.tasks.request_cancel('cancel',self.c.task,'p')
        with self.assertRaises(InvalidState):self.search()
