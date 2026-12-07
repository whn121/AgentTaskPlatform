"""Private registered request fixtures; no dynamic tokenizer or fingerprint hacks."""
import json

from agent_task_platform.domain.types import canonical_json,content_hash
from agent_task_platform.investigation.context import candidates
from agent_task_platform.investigation.query import (EvidenceFilter,InvestigationFocus,match,metadata,rank,roles_for)
from agent_task_platform.tools.contracts import REGISTRY
from investigation_support import InvestigationControl,SCOPE


class ContextControl(InvestigationControl):
    def __init__(self,root,*,focus=InvestigationFocus(),filters=None,revision=0,mode='summary',counts=None,page_size=20,**kwargs):
        self.fixture_focus=focus
        self.fixture_spec=filters
        self.fixture_revision=revision
        self.fixture_mode=mode
        self.fixture_counts=counts
        self.fixture_page_size=page_size
        super().__init__(root,counter_inputs=self.register,**kwargs)

    def register(self,c):
        self.fixture_spec=self.fixture_spec or EvidenceFilter('p',self.snapshot)
        proposal=json.loads(self.proposal) if self.fixture_revision else dict(protocol='investigation-v1',claims=[],hypotheses=[],conflicts=[])
        ids=[v['evidence_id'] for v in self.views]
        roles=roles_for(proposal,self.fixture_focus,ids)
        items=[]
        for v in self.views:
            row=dict(v,source_path=v['path'])
            artifact=self.bundle.payload['artifacts'][v['path']]
            meta=metadata(row,artifact,self.bundle.payload)
            r=roles.get(v['evidence_id'],[])
            order=rank(v['evidence_id'],v['content'],r,self.fixture_focus.question_terms)
            disposition=match(meta,self.fixture_spec.payload)
            items.append(dict(row=row,artifact=artifact,metadata=meta,roles=r,rank=order,disposition=disposition))
        qpayload=dict(task=self.task,project='p',filters=self.fixture_spec.payload,focus=self.fixture_focus.payload,page_size=self.fixture_page_size)
        qid=content_hash(dict(qpayload,revision=self.fixture_revision,state_hash=content_hash(proposal),corpus_hash=content_hash(ids)))
        query=dict(filters=self.fixture_spec.payload,scanned_count=len(ids),matched_count=sum(v['disposition']=='matched' for v in items),
            metadata_unknown_count=sum(v['disposition']=='metadata_unknown' for v in items),scope='task_acquired_evidence_only',scan_complete=True,source_coverage='not_asserted')
        with self.db.read() as conn:
            task=conn.execute('SELECT * FROM tasks WHERE task_id=?',(self.task,)).fetchone()
            inp=json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?',(self.task,)).fetchone()[0])
        base=dict(scope=SCOPE,authorized_snapshot=self.snapshot,authorized_time_window=inp['time_window'],budget_limits=inp['budget'],
            deadline_at_us=task['deadline_at'],accepted_plan_proposal=json.loads(self.plan),investigation_proposals=proposal,
            focus=self.fixture_focus.payload,completed_steps=['inspect'],tool_schemas=REGISTRY.definitions(),query_coverage=query)
        entries=[(v['row'],v['artifact'],v['metadata'],v['roles'],v['disposition']!='matched') for v in sorted(items,key=lambda v:v['rank']) if v['disposition']=='matched' or v['roles']]
        first=list(candidates(base,entries,selection_version=1,query_id=qid))
        self.fixture_query_id=qid
        self.fixture_options=first
        chosen=next(v for v in first if v.mode==self.fixture_mode+':0')
        self.fixture_selection_id=content_hash(dict(task=self.task,request_hash=chosen.request_hash,
            mapping_hash=__import__('hashlib').sha256(chosen.mapping_json.encode()).hexdigest()))
        reload=(entries[-1][0]['evidence_id'],) if entries else ()
        self.fixture_reload_refs=reload
        second=list(candidates(base,entries,selection_version=2,query_id=qid,parent_id=self.fixture_selection_id,reload_refs=reload))
        self.fixture_second=second
        plain_second=list(candidates(base,entries,selection_version=2,query_id=qid))
        self.fixture_plain_second=plain_second
        def count(candidate):
            if self.fixture_counts:return self.fixture_counts(candidate)
            if self.fixture_mode=='full':return 100
            if self.fixture_mode=='summary':return 5000 if candidate.mode=='full:0' else 100
            if self.fixture_mode=='index':return 7000 if candidate.mode in ('full:0','summary:0') else 100
            raise AssertionError('unsupported control mode')
        registered={}
        for value in first+second+plain_second:
            if len(value.request_json.encode())<=65536:
                previous=registered.get(value.request_hash)
                registered[value.request_hash]=(value.request,max(count(value),previous[1] if previous else 0))
        return tuple(registered.values())

    def query(self,command='query'):
        from agent_task_platform.investigation.query import EvidenceQueryRepository
        result=EvidenceQueryRepository(self.db).search(command,self.task,'p',self.fixture_spec,
            focus=self.fixture_focus,page_size=self.fixture_page_size)
        assert result.result['query_id']==self.fixture_query_id
        return result

    def selection(self,command='select'):
        from agent_task_platform.investigation.context_repository import EvidenceContextRepository
        return EvidenceContextRepository(self.db).create(command,self.task,'p',self.fixture_query_id,profile=self.profile,counter=self.counter)

    def prepare_selection(self,selection,command='prepare-selected'):
        from agent_task_platform.investigation.context_repository import EvidenceContextRepository
        request=EvidenceContextRepository(self.db).restore(self.task,'p',selection)['model_input']
        return self.repo.prepare(command,self.task,'p',expected_version=self.version,invocation_id=command,
            model_input=request,profile=self.profile,counter=self.counter)

    def export_counter(self,path):
        requests=self.inputs+[v.request for v in self.fixture_options+self.fixture_second+self.fixture_plain_second]
        unique={content_hash(r.payload()):r for r in requests}
        data=dict(inputs=[dict(request=r.payload(),tokens=self.counter.count_input(r)) for r in unique.values()],
                  outputs=[dict(text=s,tokens=self.counter.count_output(s)) for s in (self.plan,self.act,self.proposal)])
        path.write_text(json.dumps(data,sort_keys=True,separators=(',',':'),ensure_ascii=False))
