"""Private synthetic fixtures. Production Runtime never imports this module."""
import json
from pathlib import Path
from agent_task_platform.budget.pricing import SyntheticPrice
from agent_task_platform.clock import ManualClock
from agent_task_platform.domain.types import TaskInput, BudgetLimits, canonical_json
from agent_task_platform.models.contracts import FakeTokenCounter, ModelProfile, ModelResponse, Usage
from agent_task_platform.models.scripted import FakeModel, FakeStep
from agent_task_platform.models.gateway import ModelGateway
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.repository import RuntimeRepository
from runtime_bootstrap import preloop, prepared_engine as RuntimeEngine
from agent_task_platform.tools.snapshots import SnapshotRepository
from agent_task_platform.tools.context import build_tool_input
from agent_task_platform.tools.observations import read_observation, evidence_payload, evidence_id

SCOPE = 'Investigate authorized synthetic request r1'
PLAN = canonical_json({'schema_version':1,'type':'plan','body':{'goal':'Inspect supplied observations', 'steps':[
    {'label':'inspect','objective':'Read available observations','depends_on':[],
     'proposed_tools':['read_file','read_config','query_logs'],'done_when':'Evidence acquired or gaps recorded'}]}})
ACTIONS = [dict(tool_name='read_file',args=dict(path='code/gateway.cpp',start_line=1,end_line=2)),
           dict(tool_name='read_config',args=dict(path='config/service.yaml',start_line=1,end_line=2)),
           dict(tool_name='query_logs',args=dict(source='logs/app.jsonl',time_start=0,time_end=200,request_id='r1',limit=10))]
ACT = canonical_json(dict(schema_version=1,type='act',body=dict(plan_version=1,step_label='inspect',actions=ACTIONS)))


def step(text):
    return FakeStep(response=ModelResponse(text, Usage(100,100,0)))


class ToolControl:
    @preloop
    def __init__(self, root, *, reopen=False, clock=None, budget=None, actions=None, hook=None, script=None, contents=None, time_window=None):
        self.root = Path(root)
        self.clock = clock or ManualClock()
        self.db = Database(self.root / 'tool.db', clock=self.clock)
        self.repo = RuntimeRepository(self.db)
        self.profile = ModelProfile(price=SyntheticPrice('test-price-v1',1_000_000,200_000,1_000_000))
        raw_contents = contents or {'code/gateway.cpp':'// configuration is supplied\nreturn wait_for_response();\n',
            'config/service.yaml':'upstream:\n  read_timeout_ms: 300\n',
            'logs/app.jsonl':canonical_json(dict(timestamp_us=100,request_id='r1',message='read timeout observed'))+'\n'}
        files = {'code/gateway.cpp':'code','config/service.yaml':'config','logs/app.jsonl':'log'}
        if not reopen:
            self.repo.tasks.register_project('register','p')
            source = self.root / 'source'
            for path, text in raw_contents.items():
                dest = source / path
                dest.parent.mkdir(parents=True,exist_ok=True)
                dest.write_text(text)
            self.snapshot = SnapshotRepository(self.db).import_snapshot('import','p',source,self.root/'store',files,reviewed=True).result['snapshot_id']
            self.task = self.repo.tasks.submit('submit', TaskInput('p','key',SCOPE,budget=budget or BudgetLimits(),snapshot_refs=(self.snapshot,),time_window=time_window)).result['task_id']
        else:
            with self.db.read() as conn:
                self.task=conn.execute("SELECT task_id FROM tasks WHERE idempotency_key='key'").fetchone()[0]
                self.snapshot=json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?',(self.task,)).fetchone()[0])['snapshot_refs'][0]
        self.snap = SnapshotRepository(self.db).get(self.snapshot,'p')
        with self.db.read() as conn:
            frozen_window=json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?',(self.task,)).fetchone()[0])['time_window']
        self.actions = actions if actions is not None else ACTIONS
        self.act = canonical_json(dict(schema_version=1,type='act',body=dict(plan_version=1,step_label='inspect',actions=self.actions)))
        self.views = []
        for action in self.actions:
            path=action['args'].get('path',action['args'].get('source'))
            if path not in self.snap['manifest']['files']:
                continue
            try:
                raw=(Path(self.snap['root_ref'])/path).read_bytes()
                observation=read_observation(action['tool_name'],action['args'],raw,self.snap['manifest']['files'][path])
            except Exception:
                continue
            for excerpt in observation['data']['excerpts']:
                payload=evidence_payload('p',self.snapshot,excerpt)
                self.views.append(dict(evidence_id=evidence_id(payload),**payload))
        self.views=sorted({v['evidence_id']:v for v in self.views}.values(),key=lambda v:v['evidence_id'])
        body=dict(scope=SCOPE,outcome='insufficient_evidence',observed_facts=[],hypotheses=[],supported_root_causes=[],
            missing_evidence=['No causal experiment was acquired'],recommendations=[],limitations=['Source provenance does not prove causality'])
        if self.views:
            body['observed_facts']=[dict(claim_id='f1',text='The supplied source contains the quoted observation.',evidence_refs=[self.views[0]['evidence_id']])]
        self.report=canonical_json(dict(schema_version=1,type='report',body=body))
        # Register every deterministic intermediate context without obtaining
        # evidence early in business state. This is PRIVATE counter fixture data.
        inputs=[build_tool_input(SCOPE,None,self.snapshot,[],[],frozen_window),build_tool_input(SCOPE,json.loads(PLAN),self.snapshot,[],[],frozen_window),
                build_tool_input(SCOPE,json.loads(PLAN),self.snapshot,self.views,['inspect'],frozen_window)]
        self.counter=FakeTokenCounter(tuple((i,100) for i in inputs),tuple((s,100) for s in {PLAN,self.act,self.report}))
        self.fake=FakeModel(self.clock,tuple(script or (step(PLAN),step(self.act),step(self.report))))
        self.gateway=ModelGateway(self.repo.budget,self.fake,self.profile,self.counter,self.clock)
        self.engine=RuntimeEngine(self.repo,self.gateway,boundary_hook=hook)

    def scalar(self, sql, params=()):
        with self.db.read() as conn:return conn.execute(sql,params).fetchone()[0]

    async def run(self):
        await self.engine.start()
        return await self.engine.run(self.task,'p')

    async def close(self):
        await self.engine.shutdown()
        self.db.close()
