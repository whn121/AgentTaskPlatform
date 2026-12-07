import copy
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from agent_task_platform.domain.errors import InvalidInput
from agent_task_platform.domain.types import BudgetLimits, canonical_json
from agent_task_platform.investigation.case_bundle import CaseBundle, elapsed_us
from agent_task_platform.investigation.contracts import (InvestigationProposal, ClaimProposal, HypothesisProposal,
    ConflictProposal, CheckResult, InvestigationRevision, HYPOTHESIS_TRANSITIONS)
from agent_task_platform.tools.contracts import REGISTRY, ToolError
from agent_task_platform.tools.snapshots import SnapshotRepository
from investigation_support import PUBLIC


def proposal():
    return dict(protocol='investigation-v1',claims=[dict(claim_id='c1',text='Unreviewed description',
        scope=dict(build_id=None,config_id='config_02',run_id=None,request_id=None),
        evidence_id='a'*64,pointer='/read_wait_budget_ms',value=300)],
        hypotheses=[dict(hypothesis_id='h1',text='A hypothesis, not a root cause',support_refs=['a'*64],counter_refs=['b'*64],
                         unverified_premises=['Effective configuration unknown'],next_validation='Read actual load mapping')],conflicts=[])


class InvestigationContractTests(unittest.TestCase):
    def test_proposals_are_immutable_defensive_copies(self):
        obj=proposal(); value=InvestigationProposal(obj)
        obj['claims'][0]['value']=9
        self.assertEqual(value.payload['claims'][0]['value'],300)
        returned=value.payload;returned['claims'].clear()
        self.assertEqual(len(value.payload['claims']),1)
        self.assertEqual(InvestigationProposal.loads(value.dumps()).payload,value.payload)
        self.assertEqual(ClaimProposal(value.payload['claims'][0]).payload['value'],300)
        self.assertEqual(HypothesisProposal(value.payload['hypotheses'][0]).payload['hypothesis_id'],'h1')

    def test_model_cannot_confirm_claim_or_assess_semantics(self):
        for field,value in (('state','confirmed'),('confirmed',True),('semantic_status','reviewed'),('check_result','pass')):
            with self.subTest(field=field),self.assertRaises(InvalidInput):
                obj=proposal();obj['claims'][0][field]=value;InvestigationProposal(obj)

    def test_model_cannot_promote_hypothesis_or_submit_root_or_checks(self):
        for field,value in (('status','supported'),('state','confirmed_root_cause')):
            with self.subTest(field=field),self.assertRaises(InvalidInput):
                obj=proposal();obj['hypotheses'][0][field]=value;InvestigationProposal(obj)
        for field in ('supported_root_causes','checks','semantic_review'):
            with self.subTest(field=field),self.assertRaises(InvalidInput):
                obj=proposal();obj[field]=[];InvestigationProposal(obj)
        self.assertNotIn('confirmed_root_cause',HYPOTHESIS_TRANSITIONS)
        with self.assertRaises(InvalidInput):CheckResult('c1','a'*64,'pass',semantic_status='reviewed')

    def test_hypothesis_all_four_investigation_fields_are_required(self):
        for field in ('support_refs','counter_refs','unverified_premises','next_validation'):
            with self.subTest(field=field),self.assertRaises(InvalidInput):
                obj=proposal();del obj['hypotheses'][0][field];InvestigationProposal(obj)

    def test_strict_json_and_scalar_types(self):
        for raw in ('{"protocol":"investigation-v1","protocol":"investigation-v1","claims":[],"hypotheses":[],"conflicts":[]}',
                    '{"protocol":NaN}', '[]', '{'):
            with self.subTest(raw=raw),self.assertRaises(InvalidInput):InvestigationProposal.loads(raw)
        for scalar in (1.2,None,{},-1):
            with self.subTest(scalar=scalar),self.assertRaises(InvalidInput):
                obj=proposal();obj['claims'][0]['value']=scalar;InvestigationProposal(obj)

    def test_invalid_references_duplicates_scope_and_pointer(self):
        mutations=[lambda p:p['claims'][0].update(evidence_id='unknown'),
                   lambda p:p['claims'].append(copy.deepcopy(p['claims'][0])),
                   lambda p:p['claims'][0]['scope'].update(request_id='q'),
                   lambda p:p['claims'][0].update(pointer='/bad~2pointer'),
                   lambda p:p['hypotheses'][0]['counter_refs'].append('a'*64)]
        for mutate in mutations:
            with self.subTest(mutate=mutate),self.assertRaises(InvalidInput):
                obj=proposal();mutate(obj);InvestigationProposal(obj)

    def test_conflict_requires_distinct_present_claims(self):
        c=dict(conflict_id='x',claim_ids=['c1','c2'],reason='Candidate discrepancy only')
        self.assertEqual(ConflictProposal(c).payload,c)
        obj=proposal();obj['conflicts']=[c]
        with self.assertRaises(InvalidInput):InvestigationProposal(obj)
        c['claim_ids']=['c1','c1']
        with self.assertRaises(InvalidInput):ConflictProposal(c)

    def test_existing_budget_limits_and_proposal_size_are_not_relaxed(self):
        for limits in (dict(max_rounds=9),dict(tool_attempts=13),dict(model_attempts=13)):
            with self.subTest(limits=limits),self.assertRaises(InvalidInput):BudgetLimits(**limits)
        obj=proposal();obj['claims']=[dict(obj['claims'][0],claim_id=f'c{n}',text='x'*512) for n in range(20)]
        with self.assertRaises(InvalidInput):InvestigationProposal(obj)

    def test_revision_chain_is_explicit(self):
        InvestigationRevision('task',0,None,None,'a'*64)
        InvestigationRevision('task',1,0,'attempt','b'*64)
        for args in ((0,None,'attempt'),(1,None,'attempt'),(2,0,'attempt'),(True,0,'attempt')):
            with self.subTest(args=args),self.assertRaises(InvalidInput):InvestigationRevision('task',*args,'c'*64)


class CaseBundleTests(unittest.TestCase):
    def test_frozen_case_contains_targets_only_and_no_measured_results(self):
        b=CaseBundle.load(PUBLIC);p=b.payload
        self.assertEqual(p['freeze_state'],'parameters_only')
        self.assertEqual(len(p['requests']),40)
        self.assertEqual(p['time_observations'],[])
        self.assertEqual([(r['parameters']['read_wait_budget_ms'],r['parameters']['upstream_ready_delay_ms']) for r in p['runs']],[(1200,600),(300,600),(1200,600),(300,100)])
        self.assertTrue(all(r['status']=='planned' for r in p['runs']))
        self.assertIsNone(p['builds'][0]['source_hash'])
        for path in p['artifacts']:
            if path.startswith('observations/'):
                self.assertIsNone(json.loads((PUBLIC/path).read_text())['measurements'])

    def test_freeze_hashes_include_public_and_private_files(self):
        root=PUBLIC.parent;freeze=json.loads((root/'freeze.json').read_text())
        self.assertEqual(freeze['case_id'],CaseBundle.load(PUBLIC).case_id)
        for path,digest in freeze['files'].items():
            with self.subTest(path=path):self.assertEqual(hashlib.sha256((root/path).read_bytes()).hexdigest(),digest)

    def test_loader_reads_only_explicit_public_files(self):
        import agent_task_platform.investigation.case_bundle as module
        original=module.read_raw;seen=[]
        def capture(fd,path,**kw):
            seen.append(path);return original(fd,path,**kw)
        with patch.object(module,'read_raw',capture):bundle=CaseBundle.load(PUBLIC)
        self.assertEqual(set(seen),set(bundle.snapshot_files))
        self.assertFalse(any('private' in p or 'answer' in p for p in seen))
        canary=json.loads((PUBLIC.parent/'private/answer.json').read_text())['canary']
        self.assertNotIn(canary,canonical_json(bundle.payload))

    def test_private_manifest_entries_unknown_fields_and_guessed_paths_rejected(self):
        base=CaseBundle.load(PUBLIC).payload
        for mutate in (lambda p:p['artifacts'].update({'release/answer.json':next(iter(p['artifacts'].values()))}),
                       lambda p:p.update(expected_root_cause='timeout'),
                       lambda p:p['runs'][0].update(group='baseline')):
            with self.subTest(mutate=mutate),self.assertRaises(InvalidInput):
                obj=copy.deepcopy(base);mutate(obj);CaseBundle(obj)
        for path in ('../private/answer.json','release/answer.json','private/answer.json'):
            with self.subTest(path=path),self.assertRaises(ToolError):
                REGISTRY.validate('read_file',dict(path=path,start_line=1,end_line=1),CaseBundle(base).snapshot_entries)

    def test_artifact_changed_and_symlink_rejected(self):
        import shutil
        for mode in ('changed','symlink','hardlink'):
            with self.subTest(mode=mode),TemporaryDirectory() as root:
                public=Path(root)/'public';shutil.copytree(PUBLIC,public)
                target=public/'config/config_02.json'
                if mode=='changed':target.write_text('{}')
                else:
                    outside=Path(root)/'outside.json';shutil.copyfile(target,outside);target.unlink()
                    if mode=='symlink':target.symlink_to(outside)
                    else:
                        import os
                        os.link(outside,target)
                with self.assertRaises(InvalidInput):CaseBundle.load(public)

    def test_association_mismatch_and_planned_observation_rejected(self):
        base=CaseBundle.load(PUBLIC).payload
        mutations=[lambda p:p['runs'][0].update(config_id='missing'),
                   lambda p:p['requests'][0].update(run_id='missing'),
                   lambda p:p['requests'][1].update(request_id=p['requests'][0]['request_id']),
                   lambda p:p['requests'][10].update(body_hash='f'*64),
                   lambda p:p['artifacts']['observations/run_01.json']['scope'].update(config_id='config_02'),
                   lambda p:p['runs'][0].update(status='recorded')]
        for mutate in mutations:
            with self.subTest(mutate=mutate),self.assertRaises(InvalidInput):
                obj=copy.deepcopy(base);mutate(obj);CaseBundle(obj)

    def test_time_arithmetic_rejects_cross_domains_and_targets(self):
        start=dict(run_id='r',request_id='q',component='gateway',clock_domain='g1',value_us=100,origin='synthetic_simulation')
        self.assertEqual(elapsed_us(start,dict(start,value_us=400)),300)
        for update in (dict(clock_domain='u1'),dict(request_id='q2'),dict(run_id='r2'),dict(component='upstream'),dict(origin='fixture_parameter'),dict(value_us=99),dict(value_us=True)):
            with self.subTest(update=update),self.assertRaises(InvalidInput):elapsed_us(start,dict(start,**update))
