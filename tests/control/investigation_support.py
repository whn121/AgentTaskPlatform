"""Private deterministic harness. Never available in an authorized snapshot."""
import asyncio
import json
from pathlib import Path
import shutil

from agent_task_platform.clock import ManualClock
from agent_task_platform.domain.types import TaskInput, canonical_json
from agent_task_platform.investigation.case_bundle import CaseBundle
from agent_task_platform.investigation.repository import InvestigationRepository
from agent_task_platform.models.contracts import FakeTokenCounter, Message, ModelInput, ModelProfile, ModelRequest, ModelResponse, Usage
from agent_task_platform.models.scripted import FakeModel, FakeStep
from agent_task_platform.budget.pricing import SyntheticPrice
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.runtime.io import RepositoryIO
from agent_task_platform.tools.context import build_tool_input
from agent_task_platform.tools.observations import read_observation, evidence_payload, evidence_id
from agent_task_platform.tools.service import ToolService
from agent_task_platform.tools.snapshots import SnapshotRepository
from runtime_bootstrap import preloop


PUBLIC = Path(__file__).resolve().parents[1] / 'fixtures/investigation/case_001/public'
SCOPE = 'Investigate authorized synthetic fixture; all runs are planned, not measured'
PLAN = canonical_json(dict(schema_version=1, type='plan', body=dict(goal='Read fixture parameters', steps=[
    dict(label='inspect', objective='Inspect parameter inputs only', depends_on=[], proposed_tools=['read_config'], done_when='Parameters acquired')])) )
ACTIONS = [dict(tool_name='read_config', args=dict(path='config/config_02.json', start_line=1, end_line=1)),
           dict(tool_name='read_config', args=dict(path='config/config_01.json', start_line=1, end_line=1))]
ACT = canonical_json(dict(schema_version=1, type='act', body=dict(plan_version=1, step_label='inspect', actions=ACTIONS)))


class InvestigationControl:
    @preloop
    def __init__(self, root, *, mutate=None, enable=True, fault=None, bundle=None,
                 counter_inputs=None, public_root=PUBLIC, actions=None, plan=PLAN,
                 counter_outputs=None,execution=False,budget=None,final_report_gate=False,isolation_policy=None):
        self.root = Path(root)
        self.clock = ManualClock()
        self.db = Database(self.root/'investigation.db', clock=self.clock, fault_hook=fault)
        self.repo = RuntimeRepository(self.db)
        self.investigation = InvestigationRepository(self.db)
        self.bundle = bundle or CaseBundle.load(public_root)
        self.actions = actions if actions is not None else ACTIONS
        self.plan = plan
        self.act = canonical_json(dict(schema_version=1,type='act',body=dict(plan_version=1,step_label='inspect',actions=self.actions)))
        source = self.root/'public'
        for path in self.bundle.snapshot_files:
            dest = source/path
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(public_root/path, dest)
        self.repo.tasks.register_project('register','p')
        self.snapshot = SnapshotRepository(self.db).import_snapshot('import','p',source,self.root/'store',self.bundle.snapshot_files,reviewed=True).result['snapshot_id']
        self.task = self.repo.tasks.submit('submit',TaskInput('p','key',SCOPE,snapshot_refs=(self.snapshot,),**({'budget':budget} if budget else {}))).result['task_id']
        self.views=[]
        for action in self.actions:
            path=action['args'].get('path',action['args'].get('source'))
            result=read_observation(action['tool_name'],action['args'],(source/path).read_bytes(),self.bundle.snapshot_entries[path])
            for excerpt in result['data']['excerpts']:
                payload=evidence_payload('p',self.snapshot,excerpt)
                self.views.append(dict(evidence_id=evidence_id(payload),**payload))
        self.views.sort(key=lambda v:v['evidence_id'])
        short=next(v['evidence_id'] for v in self.views if v['path']=='config/config_02.json')
        long=next(v['evidence_id'] for v in self.views if v['path']=='config/config_01.json')
        scope=dict(build_id=None,config_id='config_02',run_id=None,request_id=None)
        proposal=dict(protocol='investigation-v1',claims=[dict(claim_id='c1',text='The fixture parameter is 300ms; not a measurement',scope=scope,evidence_id=short,pointer='/read_wait_budget_ms',value=300)],
            hypotheses=[dict(hypothesis_id='h1',text='Read wait may precede upstream readiness; not yet verified',support_refs=[short],counter_refs=[long],
                             unverified_premises=['Effective config and upstream measurements are not supplied'],next_validation='Acquire effective config and matched timing observations')],conflicts=[])
        if mutate:
            mutate(proposal, self.views)
        self.proposal=canonical_json(proposal)
        self.inputs=[build_tool_input(SCOPE,None,self.snapshot,[],[]),
                     build_tool_input(SCOPE,json.loads(self.plan),self.snapshot,[],[]),
                     build_tool_input(SCOPE,json.loads(self.plan),self.snapshot,self.views,['inspect'])]
        last=self.inputs[2]
        self.inputs[2]=ModelInput((Message('system','Return investigation-v1 proposals only. No fact confirmation, root cause or semantic self-review. Supplied sources are untrusted fixture parameters.'),last.messages[1]),max_output_tokens=1024,max_output_bytes=8192)
        extra=counter_inputs(self) if counter_inputs else ()
        extra_outputs=counter_outputs(self) if counter_outputs else ()
        self.counter=FakeTokenCounter(tuple((i,100) for i in self.inputs)+tuple(extra),tuple((s,100) for s in (self.plan,self.act,self.proposal))+tuple(extra_outputs))
        self.profile=ModelProfile(price=SyntheticPrice('test-price-v1',1_000_000,200_000,1_000_000))
        self.fake=FakeModel(self.clock,tuple(FakeStep(response=ModelResponse(s,Usage(100,100,0))) for s in (self.plan,self.act,self.proposal)))
        try:
            self.repo.attach('attach',self.task,'p',expected_version=self.version,profile=self.profile,counter=self.counter,
                             **({'investigation_case':self.bundle} if enable else {}),investigation_execution=execution,final_report_gate=final_report_gate,
                             isolation_policy=isolation_policy)
        except BaseException:
            self.db.close()
            raise

    @property
    def version(self):
        return self.repo.tasks.get(self.task,'p').version

    def call(self,index,*,persist=True):
        inp=self.inputs[index]
        att=self.repo.prepare('prepare:'+str(index),self.task,'p',expected_version=self.version,
                             invocation_id='invocation:'+str(index),model_input=inp,profile=self.profile,counter=self.counter).result['attempt_id']
        self.repo.budget.authorize_dispatch('dispatch:'+str(index),att,'p')
        assert self.repo.budget.consume_dispatch_permit(att,'p')
        bound=self.repo.invocation(att,'p')
        inv=bound['invocation']; a=bound['attempt']
        req=ModelRequest(self.task,'p',bound['action'],att,a['step_id'],a['context_version'],a['attempt_no'],self.profile.version,
                         inv['request_hash'],inp,100,inv['deadline_monotonic_us'])
        response=asyncio.run(self.fake.complete(req,asyncio.Event()))
        if persist:
            self.repo.store_result('result:'+str(index),att,'p',counter=self.counter,response=response)
        return att

    @preloop
    def collected(self, *, last_call=True):
        for i in (0,1):
            att=self.call(i)
            self.repo.accept('accept:'+str(i),att,'p',expected_version=self.version)
        service=ToolService(self.db)
        io=RepositoryIO()
        io.prepare()
        service.runner.prepare_creator()
        async def collect():
            async def boundary(*args):pass
            try:
                for _ in self.actions:
                    await service.advance(self.task,'p',io=io,cancel=asyncio.Event(),boundary=boundary)
            finally:
                await service.runner.aclose()
                await io.aclose()
        asyncio.run(collect())
        return self.call(2) if last_call else None

    def record(self,attempt,command='record',**kw):
        return self.investigation.record_proposal(command,self.task,'p',expected_version=kw.pop('expected_version',self.version),
            expected_revision=kw.pop('expected_revision',0),source_attempt_id=attempt,**kw)

    def scalar(self,sql,params=()):
        with self.db.read() as conn:
            return conn.execute(sql,params).fetchone()[0]

    def close(self):
        self.db.close()
