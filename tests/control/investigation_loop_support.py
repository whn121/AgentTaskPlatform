"""Private exact-hash loop fixtures. Never consulted by investigation business rules."""
import asyncio
import copy
import json
from pathlib import Path

from agent_task_platform.domain.types import canonical_json,content_hash
from agent_task_platform.investigation.context import candidates
from agent_task_platform.investigation.execution_contracts import EXECUTION,WIRE
from agent_task_platform.investigation.execution_state import action_identity
from agent_task_platform.investigation.query import EvidenceFilter,InvestigationFocus,metadata,rank,roles_for
from agent_task_platform.models.contracts import ModelResponse,Usage,FakeTokenCounter
from agent_task_platform.models.scripted import FakeModel,FakeStep,Fault
from agent_task_platform.models.gateway import ModelGateway
from runtime_bootstrap import preloop, prepared_engine as RuntimeEngine
from agent_task_platform.tools.contracts import REGISTRY
from investigation_support import InvestigationControl,SCOPE


def empty():return dict(protocol='investigation-v1',claims=[],hypotheses=[],conflicts=[])


def action(key,path,depends=()):
    return dict(key=key,objective='Read supplied synthetic parameters',done_when='Source acquired without interpreting it as a measurement',
                tool_name='read_config',args=dict(path=path,start_line=1,end_line=1),depends_on=list(depends))


def decision(revision,proposals,actions,execute=(),stop=None):
    return dict(protocol=WIRE,base_revision=revision,proposals=copy.deepcopy(proposals),plan=dict(goal='Investigate synthetic fixture gaps',
        revision_reason='Use acquired evidence and request missing material',actions=copy.deepcopy(actions),execute_keys=list(execute),
        stop_reason=stop,missing_evidence=['Effective runtime configuration, matched timings and causal experiment are not supplied'] if stop else []))


class InvestigationLoopControl(InvestigationControl):
    @preloop
    def __init__(self,root,*,script=None,hook=None,mode='both',budget=None,syntax_errors=0,known_retry=False,final_report_gate=False,isolation_policy=None):
        self.script_factory=script;self.mode=mode
        self.syntax_errors=syntax_errors;self.known_retry=known_retry
        super().__init__(root,execution=True,budget=budget,counter_inputs=self.registry,final_report_gate=final_report_gate,isolation_policy=isolation_policy,
                         counter_outputs=lambda c:tuple((t,100) for t in c.execution_texts+(['{'] if c.syntax_errors else [])))
        steps=[FakeStep(response=ModelResponse('{',Usage(100,100,0))) for _ in range(syntax_errors)]
        if known_retry:
            from agent_task_platform.models.contracts import ModelFailure,ErrorCode,ResultState
            steps.append(FakeStep(fault=Fault.RATE_LIMIT))
        steps.extend(FakeStep(response=ModelResponse(t,Usage(100,100,0))) for t in self.execution_texts)
        self.fake=FakeModel(self.clock,tuple(steps))
        self.gateway=ModelGateway(self.repo.budget,self.fake,self.profile,self.counter,self.clock)
        self.engine=RuntimeEngine(self.repo,self.gateway,boundary_hook=hook)

    def registry(self,c):
        self.by_path={v['path']:v for v in self.views}
        short=self.by_path['config/config_02.json']['evidence_id'];long=self.by_path['config/config_01.json']['evidence_id']
        claim=dict(claim_id='c1',text='Supplied short-wait fixture parameter; not an observed duration',scope=dict(build_id=None,config_id='config_02',run_id=None,request_id=None),
                   evidence_id=short,pointer='/read_wait_budget_ms',value=300)
        hypothesis=dict(hypothesis_id='h1',text='Wait budget may precede response readiness; unverified',support_refs=[short] if self.mode!='counter' else [],
                        counter_refs=[short] if self.mode=='counter' else [],unverified_premises=['Effective configuration and measured timings remain unknown'],
                        next_validation='Read comparison configuration and then acquire actual load/timing observations')
        first=action('inspect_short','config/config_02.json');second=action('inspect_other','config/config_01.json')
        p1=dict(protocol='investigation-v1',claims=[claim],hypotheses=[hypothesis],conflicts=[])
        p2=copy.deepcopy(p1)
        if self.mode in ('both','counter'):p2['hypotheses'][0]['counter_refs'].append(long)
        elif self.mode=='support':p2['hypotheses'][0]['support_refs'].append(long)
        p2['claims'].append(dict(claim,claim_id='c2',evidence_id=long,scope=dict(build_id=None,config_id='config_01',run_id=None,request_id=None),value=1200,text='Other supplied fixture parameter; not proof of success'))
        bodies=[decision(0,empty(),[first,second],['inspect_short']),decision(1,p1,[first,second],['inspect_other']),
                decision(2,p2,[first,second],stop='evidence_exhausted')]
        if self.script_factory:bodies=self.script_factory(copy.deepcopy(bodies),self)
        self.execution_bodies=bodies
        self.execution_texts=[v if isinstance(v,str) else canonical_json(v) for v in bodies]
        self.execution_requests=[];self.execution_candidates=[]
        prior=empty();prior_plan=None;done=[];registry={};acquired=[]
        with self.db.read() as conn:
            inp=json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?',(self.task,)).fetchone()[0])
            task=conn.execute('SELECT * FROM tasks WHERE task_id=?',(self.task,)).fetchone()
        for n,body in enumerate(bodies):
            ids=sorted(v['evidence_id'] for v in acquired)
            focus=InvestigationFocus();filters=EvidenceFilter('p',self.snapshot)
            qpayload=dict(task=self.task,project='p',filters=filters.payload,focus=focus.payload,page_size=20)
            qid=content_hash(dict(qpayload,revision=n,state_hash=content_hash(prior),corpus_hash=content_hash(ids)))
            roles=roles_for(prior,focus,ids)
            ordered=[]
            for v in acquired:
                artifact=self.bundle.payload['artifacts'][v['path']];row=dict(v,source_path=v['path']);meta=metadata(row,artifact,self.bundle.payload)
                r=roles.get(v['evidence_id'],[])
                ordered.append((rank(v['evidence_id'],v['content'],r,()),(row,artifact,meta,r,False)))
            feedback=dict(version=EXECUTION,status='investigating',revision=n,snapshot_hash=None)
            # Decision ids are derived from attempt UUIDs; omit them from the
            # outbound feedback (they remain in CP/Trace).
            feedback['actions']=[dict(action_key=k,action_id=v['aid'],state='completed') for k,v in sorted(registry.items())]
            def expected_check(a):
                source=next(v for v in self.views if v['evidence_id']==a['evidence_id'])
                raw=json.loads(source['content'])
                field=a['pointer'].split('/')[-1]
                if field not in raw:return 'unknown'
                return 'pass' if type(raw[field]) is type(a['value']) and raw[field]==a['value'] else 'fail'
            feedback['field_checks']=[dict(claim_id=a['claim_id'],evidence_id=a['evidence_id'],rule='json-field-v1',result=expected_check(a),semantic_status='not_reviewed') for a in sorted(prior['claims'],key=lambda a:a['claim_id'])]
            feedback['catalog']=[dict(path=p,kind=a['kind'],hash=a['hash']) for p,a in sorted(self.bundle.payload['artifacts'].items())]
            base=dict(scope=SCOPE,authorized_snapshot=self.snapshot,authorized_time_window=inp['time_window'],budget_limits=inp['budget'],deadline_at_us=task['deadline_at'],
                accepted_plan_proposal=prior_plan,investigation_proposals=prior,focus=focus.payload,completed_steps=list(done),tool_schemas=REGISTRY.definitions(),
                query_coverage=dict(filters=filters.payload,scanned_count=len(ids),matched_count=len(ids),metadata_unknown_count=0,scope='task_acquired_evidence_only',scan_complete=True,source_coverage='not_asserted'),
                investigation_execution=feedback)
            options=list(candidates(base,[v for _,v in sorted(ordered)],selection_version=n+1,query_id=qid))
            self.execution_candidates.extend(options)
            self.execution_requests.append(options[0].request)
            if isinstance(body,str):break
            if any(a['args'].get('path') not in self.by_path for a in body['plan']['actions']):break
            if any(a['evidence_id'] not in {v['evidence_id'] for v in self.views} for a in body['proposals']['claims']):break
            prior=body['proposals'];prior_plan=body['plan']
            new=False
            for identity in prior_plan['execute_keys']:
                a=next(v for v in prior_plan['actions'] if v['key']==identity);aid=action_identity(self.task,self.snapshot,a)
                if aid not in {v['aid'] for v in registry.values()}:
                    source=self.by_path[a['args']['path']]
                    if source not in acquired:acquired.append(source)
                    new=True
                registry[identity]=dict(aid=aid,definition=a)
            if new:done.append('investigation')
        registered={v.request_hash:(v.request,100) for v in self.execution_candidates if len(v.request_json.encode())<=65536}
        if self.syntax_errors:
            from agent_task_platform.runtime.context import correction_input
            corrected=correction_input(self.execution_requests[0],'{')
            registered[content_hash(corrected.payload())]=(corrected,100)
        return tuple(registered.values())

    async def run(self):
        if self.engine.state=='new':await self.engine.start()
        return await self.engine.run(self.task,'p')

    async def close_loop(self):
        await self.engine.shutdown();self.db.close()

    def export(self,path):
        requests=self.inputs+[v.request for v in self.execution_candidates]
        unique={content_hash(v.payload()):v for v in requests}
        payload=dict(inputs=[dict(request=v.payload(),tokens=self.counter.count_input(v)) for v in unique.values()],
                     outputs=[dict(text=s,tokens=self.counter.count_output(s)) for s in set([self.plan,self.act,self.proposal]+self.execution_texts)],
                     execution_texts=self.execution_texts)
        path.write_text(json.dumps(payload,sort_keys=True,separators=(',',':'),ensure_ascii=False))
