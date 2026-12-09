"""Offline host verification payload; administrator executes it AFTER setpriv.

Imported by verify_isolation_host.py as text, never imported by production.
No private files, rubric, test expectations or answer content are used.
"""
import asyncio
import json
import os
import sys
import uuid

sys.path.insert(0, '/opt/atp/code')
from agent_task_platform.isolation import layout
from agent_task_platform.isolation.adapter import IsolatedFakeModel
from agent_task_platform.isolation.client import BrokerClient
from agent_task_platform.isolation.protocol import MODE, IsolationError, send, receive
from agent_task_platform.clock import SystemClock
from agent_task_platform.domain.types import TaskInput, canonical_json, content_hash
from agent_task_platform.investigation.case_bundle import CaseBundle
from agent_task_platform.models.contracts import ModelProfile, ModelResponse, Usage
from agent_task_platform.models.gateway import ModelGateway
from agent_task_platform.models.scripted import FakeStep, Fault
from agent_task_platform.budget.pricing import SyntheticPrice
from agent_task_platform.persistence.database import Database
from agent_task_platform.runtime.repository import RuntimeRepository
from agent_task_platform.runtime.engine import RuntimeEngine
from agent_task_platform.tools.snapshots import SnapshotRepository


class HostCounter:
    # Deliberately synthetic test counts; not a tokenizer or quality metric.
    fingerprint = 'isolation-host-synthetic-counter-v1'
    def count_input(self, request): return 100
    def count_output(self, text): return 100


def response(base, stop=False):
    action = dict(key='read_public', objective='Read public synthetic input', done_when='Source acquired',
        tool_name='read_config', args=dict(path='config/config_02.json', start_line=1, end_line=1), depends_on=[])
    body = dict(protocol='investigation-execution-v1', base_revision=base,
        proposals=dict(protocol='investigation-v1', claims=[], hypotheses=[], conflicts=[]),
        plan=dict(goal='Check isolation handoff', revision_reason='Acquire a public source before reporting gaps',
            actions=[action], execute_keys=[] if stop else ['read_public'],
            stop_reason='evidence_exhausted' if stop else None,
            missing_evidence=['No measured causal experiment is supplied'] if stop else []))
    return FakeStep(response=ModelResponse(canonical_json(body), Usage(100, 100, 0)))


def recover_task(task):
    clock = SystemClock()
    db = Database(layout.DATABASE, clock=clock)
    repo = RuntimeRepository(db)
    project = 'isolation-host'
    profile = ModelProfile(price=SyntheticPrice('isolation-host-price-v1', 1000000, 200000, 1000000))
    adapter = IsolatedFakeModel(())  # Recovery must not replay a script entry.
    engine = RuntimeEngine(repo, ModelGateway(repo.budget, adapter, profile, HostCounter(), clock))
    engine.prepare()  # All thread startup precedes asyncio.run and admission.
    try:
        asyncio.run(recover_run(engine, task, project))
    finally:
        if engine.state == 'closed':
            db.close()


async def recover_run(engine, task, project):
    db, repo = engine.repo.db, engine.repo
    try:
        await engine.start()
        result = await asyncio.wait_for(engine.run(task, project), 15)
        assert str(result.execution_status) == 'failed'
        assert not any(s['owner_task_id'] == task for s in repo.tasks.slots())
        with db.read() as conn:
            assert conn.execute('SELECT COUNT(*) FROM attempts WHERE task_id=?', (task,)).fetchone()[0] == 1
        print(json.dumps(dict(scenario='recover', task=task, status=str(result.execution_status), no_replay=True)), flush=True)
    finally:
        await engine.shutdown()


def main():
    scenario = sys.argv[1]
    client = BrokerClient()
    checked = client.check()
    if scenario == 'bad_ipc':
        send(client.sock, dict(op='exec', uid=0, command='/bin/sh'))
        rejected = receive(client.sock)
        client.close()
        assert rejected['ok'] is False
        print(json.dumps(dict(scenario=scenario, rejected=True)))
        return
    client.close()
    if scenario == 'recover':
        recover_task(sys.argv[2])
        return
    clock = SystemClock()
    db = Database(layout.DATABASE, clock=clock)
    repo = RuntimeRepository(db)
    unique = uuid.uuid4().hex
    project = 'isolation-host'
    repo.tasks.register_project('register:' + unique, project)
    bundle = CaseBundle.load(layout.PUBLIC)
    snapshot = SnapshotRepository(db).import_snapshot('snapshot:' + unique, project, layout.PUBLIC,
        layout.CONTROL / 'snapshots', bundle.snapshot_files, reviewed=True).result['snapshot_id']
    task = repo.tasks.submit('submit:' + unique, TaskInput(project, unique, 'Check public synthetic sources under UID isolation',
        snapshot_refs=(snapshot,))).result['task_id']
    profile = ModelProfile(price=SyntheticPrice('isolation-host-price-v1', 1000000, 200000, 1000000))
    counter = HostCounter()
    policy = dict(mode=MODE, deployment_digest=checked['digest'])
    repo.attach('attach:' + unique, task, project, expected_version=repo.tasks.get(task, project).version,
        profile=profile, counter=counter, investigation_case=bundle, investigation_execution=True,
        final_report_gate=True, isolation_policy=policy)
    steps = (FakeStep(fault=Fault.TIMEOUT),) if scenario in ('cancel', 'crash', 'broker_crash') else (response(0), response(1, True))
    adapter = IsolatedFakeModel(steps)
    gateway = ModelGateway(repo.budget, adapter, profile, counter, clock)
    engine = RuntimeEngine(repo, gateway)
    # A process watchdog may supervise this synchronous phase; it cannot
    # interrupt a Python Thread.start handshake. No task is accepted yet.
    engine.prepare()
    try:
        asyncio.run(run_prepared(engine, scenario, task, project, unique, checked))
    finally:
        if engine.state == 'closed':
            db.close()


async def run_prepared(engine, *args):
    try:
        return await exercise(engine, *args)
    finally:
        await engine.shutdown()


async def exercise(engine, scenario, task, project, unique, checked):
    db, repo = engine.repo.db, engine.repo
    await engine.start()
    operation = asyncio.create_task(engine.run(task, project))
    if scenario in ('cancel', 'crash', 'broker_crash'):
        for _ in range(300):
            with db.read() as conn:
                ready = conn.execute("SELECT 1 FROM attempts WHERE task_id=? AND dispatch_state='intent'", (task,)).fetchone()
            if ready:
                break
            await asyncio.sleep(.01)
        assert ready
        key = content_hash(dict(project=project, task=task))
        print(json.dumps(dict(scenario=scenario, run=key, task=task)), flush=True)
        if scenario in ('crash', 'broker_crash'):
            await asyncio.Future()  # Parent host harness kills this control process.
        repo.tasks.request_cancel('cancel:' + unique, task, project)
        result = await asyncio.wait_for(operation, 10)
        assert str(result.execution_status) == 'cancelled'
        assert repo.tasks.slots()[0]['state'] == 'free'
        try:
            await engine.evaluate_isolated(task, project)
        except IsolationError:
            pass
        else:
            raise AssertionError('cancelled task was evaluated')
        print(json.dumps(dict(scenario=scenario, cleaned=True)), flush=True)
    else:
        # Repeated starts share one shielded Runtime operation.
        duplicate = asyncio.create_task(engine.run(task, project))
        result, again = await asyncio.wait_for(asyncio.gather(operation, duplicate), 20)
        assert str(result.execution_status) == 'completed'
        assert result == again
        evaluation = await engine.evaluate_isolated(task, project)
        assert evaluation == await engine.evaluate_isolated(task, project)
        assert evaluation['evaluator_uid'] == 994 and evaluation['status'] == 'not_scored'
        with db.read() as conn:
            assert conn.execute('SELECT COUNT(*) FROM attempts WHERE task_id=?', (task,)).fetchone()[0] == 2
            assert conn.execute('SELECT COUNT(*) FROM tool_attempts WHERE task_id=?', (task,)).fetchone()[0] == 1
        assert repo.tasks.check_invariants() == []
        print(json.dumps(dict(scenario=scenario, run=content_hash(dict(project=project, task=task)), evaluation=evaluation,
            probes=checked['probes'], control_uid=os.getuid())), flush=True)


if __name__ == '__main__':
    main()
