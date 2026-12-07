"""Private real-process barrier; does not instantiate any model or executor."""
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from agent_task_platform.clock import ManualClock
from agent_task_platform.models.contracts import FakeTokenCounter,ModelProfile
from agent_task_platform.budget.pricing import SyntheticPrice
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.context import restore_input
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.investigation.context_repository import EvidenceContextRepository


root,mode,phase=sys.argv[1:]
root=Path(root)
registry=json.loads((root/'counter.json').read_text())
counter=FakeTokenCounter(tuple((restore_input(v['request']),v['tokens']) for v in registry['inputs']),
                         tuple((v['text'],v['tokens']) for v in registry['outputs']))
profile=ModelProfile(price=SyntheticPrice('test-price-v1',1_000_000,200_000,1_000_000))
with Database(root/'investigation.db',clock=ManualClock()) as db:
    runtime=RuntimeRepository(db);contexts=EvidenceContextRepository(db)
    with db.read() as conn:
        task=conn.execute('SELECT task_id FROM tasks').fetchone()[0]
        query=conn.execute('SELECT query_id FROM evidence_queries').fetchone()[0]
    runtime.recover_owner('child-owner',task,'p',expected_version=runtime.tasks.get(task,'p').version)
    def barrier(current,command):
        expected='save-selection' if mode=='selection' else 'prepare-selected'
        if current==phase and command==expected:
            print(json.dumps(dict(barrier=phase,command=command)),flush=True)
            sys.stdin.buffer.read(1)
            raise RuntimeError('barrier released without kill')
    db.fault_hook=barrier
    if mode=='selection':
        contexts.create('save-selection',task,'p',query,profile=profile,counter=counter)
    else:
        with db.read() as conn:sid=conn.execute('SELECT selection_id FROM evidence_context_selections').fetchone()[0]
        request=contexts.restore(task,'p',sid)['model_input']
        runtime.prepare('prepare-selected',task,'p',expected_version=runtime.tasks.get(task,'p').version,invocation_id='prepare-selected',
                        model_input=request,profile=profile,counter=counter)
