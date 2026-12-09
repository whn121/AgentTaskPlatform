"""Trusted test-only kill barriers; no private fixture data enters model contexts."""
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
from agent_task_platform.runtime.engine import RuntimeEngine
from agent_task_platform.runtime.repository import RuntimeRepository


root,phase=sys.argv[1:];root=Path(root)
spec=json.loads((root/'loop-registry.json').read_text())
clock=ManualClock()
counter=FakeTokenCounter(tuple((restore_input(v['request']),v['tokens']) for v in spec['inputs']),
                         tuple((v['text'],v['tokens']) for v in spec['outputs']))
profile=ModelProfile(price=SyntheticPrice('test-price-v1',1_000_000,200_000,1_000_000))


class CapturedFake(FakeModel):
    async def complete(self,request,cancel):
        with (root/'model-receipts.jsonl').open('a') as sink:
            sink.write(json.dumps(dict(attempt_id=request.attempt_id,request_hash=request.request_hash))+'\n');sink.flush();os.fsync(sink.fileno())
        return await super().complete(request,cancel)


def main():
    with Database(root/'investigation.db',clock=clock) as db:
        repo=RuntimeRepository(db)
        with db.read() as conn:
            task=conn.execute('SELECT task_id FROM tasks').fetchone()[0]
            # Only definite durable results determine which prewritten control
            # response remains. Observer receipts never authorize runtime replay.
            results=conn.execute('SELECT COUNT(*) FROM runtime_results').fetchone()[0]
        fake=CapturedFake(clock,tuple(FakeStep(response=ModelResponse(t,Usage(100,100,0))) for t in spec['execution_texts'][results:]))
        async def barrier(name,task):
            conditions={'saved_result':name=='after_result','accepted_revision':name=='after_decision',
                        'tool_committed':name=='tool_after_commit','context_saved':name=='investigation_context_saved',
                        'pending_snapshot':name=='investigation_awaiting_report'}
            if phase!='resume' and conditions.get(phase):
                print(json.dumps(dict(barrier=phase)),flush=True)
                sys.stdin.buffer.read(1)
                raise RuntimeError('barrier released without kill')
        engine=RuntimeEngine(repo,ModelGateway(repo.budget,fake,profile,counter,clock),boundary_hook=barrier)
        engine.prepare()
        asyncio.run(execute(engine, task, fake))


async def execute(engine, task, fake):
    try:
        await engine.start();result=await engine.run(task,'p')
        print(json.dumps(dict(status=result.execution_status,outcome=result.investigation_outcome,received=len(fake.receipts))),flush=True)
    finally:await engine.shutdown()


main()
