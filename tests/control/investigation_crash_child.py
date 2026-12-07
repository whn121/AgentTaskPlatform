"""Private subprocess barriers for actual kill/restart persistence tests."""
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from agent_task_platform.clock import ManualClock
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.investigation.repository import InvestigationRepository
from investigation_support import InvestigationControl


root,mode,phase=sys.argv[1:]
def barrier(current,command):
    expected='attach' if mode=='attach' else 'record'
    if current==phase and command==expected:
        print(json.dumps(dict(barrier=phase,command=command)),flush=True)
        sys.stdin.buffer.read(1)  # Parent must kill us; no time-based crash guessing.
        raise RuntimeError('barrier released without kill')

if mode=='attach':
    c=InvestigationControl(root,fault=barrier)
    c.close()
else:
    with Database(Path(root)/'investigation.db',clock=ManualClock()) as db:
        repo=RuntimeRepository(db)
        with db.read() as conn:
            task=conn.execute('SELECT task_id FROM tasks').fetchone()[0]
            source=conn.execute('SELECT attempt_id FROM runtime_results ORDER BY rowid DESC LIMIT 1').fetchone()[0]
        repo.recover_owner('child-owner',task,'p',expected_version=repo.tasks.get(task,'p').version)
        db.fault_hook=barrier
        InvestigationRepository(db).record_proposal('record',task,'p',expected_version=repo.tasks.get(task,'p').version,
                                                   expected_revision=0,source_attempt_id=source)
