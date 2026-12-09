"""Test-only crash barriers around deterministic generation and final commit."""
import asyncio
import json
import os
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from agent_task_platform.clock import ManualClock
from agent_task_platform.models.contracts import FakeTokenCounter,ModelProfile,ModelResponse,Usage
from agent_task_platform.models.scripted import FakeModel,FakeStep
from agent_task_platform.models.gateway import ModelGateway
from agent_task_platform.budget.pricing import SyntheticPrice
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.context import restore_input
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.runtime.engine import RuntimeEngine
from agent_task_platform.investigation.report_repository import FinalReportRepository


root,phase=sys.argv[1:];root=Path(root)
spec=json.loads((root/'loop-registry.json').read_text())
clock=ManualClock()
counter=FakeTokenCounter(tuple((restore_input(v['request']),v['tokens']) for v in spec['inputs']),tuple((v['text'],v['tokens']) for v in spec['outputs']))
profile=ModelProfile(price=SyntheticPrice('test-price-v1',1_000_000,200_000,1_000_000))


def barrier(label):
    print(json.dumps(dict(barrier=label)),flush=True)
    sys.stdin.buffer.read(1)
    raise RuntimeError('barrier released without kill')


class CapturedFake(FakeModel):
    async def complete(self,request,cancel):
        with (root/'report-model-receipts.jsonl').open('a') as sink:
            sink.write(json.dumps(dict(attempt=request.attempt_id,request=request.request_hash))+'\n');sink.flush();os.fsync(sink.fileno())
        return await super().complete(request,cancel)


def main():
    with Database(root/'investigation.db',clock=clock) as db:
        runtime=RuntimeRepository(db)
        with db.read() as conn:
            task=conn.execute('SELECT task_id FROM tasks').fetchone()[0]
            count=conn.execute('SELECT COUNT(*) FROM runtime_results').fetchone()[0]
        fake=CapturedFake(clock,tuple(FakeStep(response=ModelResponse(t,Usage(100,100,0))) for t in spec['execution_texts'][count:]))
        engine=RuntimeEngine(runtime,ModelGateway(runtime.budget,fake,profile,counter,clock))
        if phase.startswith(('generate_','submit_')):
            runtime.recover_owner('report-child-owner',task,'p',expected_version=runtime.tasks.get(task,'p').version)
            target='crash-generate' if phase.startswith('generate_') else 'crash-submit'
            wanted='before_commit' if phase.endswith('before') else 'after_commit_before_receipt'
            def fault(current,command):
                if command==target and current==wanted:barrier(phase)
            db.fault_hook=fault
            gate=FinalReportRepository(db)
            if phase.startswith('generate_'):gate.generate(target,task,'p',expected_revision=3)
            else:
                with db.read() as conn:candidate=conn.execute('SELECT candidate_id FROM final_report_candidates').fetchone()[0]
                gate.submit(target,task,'p',candidate,expected_revision=3)
            raise RuntimeError('missing crash barrier')
        async def hook(name,current):
            if name==phase:barrier(phase)
        engine._boundary_hook=hook
        engine.prepare()
        asyncio.run(execute(engine, task, fake))


async def execute(engine, task, fake):
    try:
        await engine.start();result=await engine.run(task,'p')
        print(json.dumps(dict(status=result.execution_status,outcome=result.investigation_outcome,received=len(fake.receipts))),flush=True)
    finally:await engine.shutdown()


main()
