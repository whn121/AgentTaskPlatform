"""Trusted tool orchestration: durable gate -> exec -> source validation -> acquire."""
import json
import os
import time
from dataclasses import dataclass

from .contracts import ToolCode, ToolError
from .observations import failure, validate_observation, evidence_payload, evidence_id
from .repository import ToolRepository
from .runner import ToolRunner
from .snapshots import open_root, read_raw
from ..domain.types import canonical_json, content_hash

_SEAL = object()


@dataclass(frozen=True, init=False)
class VerifiedObservation:
    encoded: str

    def __init__(self, result, seal):
        if seal is not _SEAL:
            raise ToolError(ToolCode.OUTPUT_INVALID)
        object.__setattr__(self, 'encoded', canonical_json(result))

    @property
    def result(self):
        return json.loads(self.encoded)


def verify_result(result, action, manifest, root, project, snapshot, elapsed):
    expected_keys = {'ok','data','evidence_refs','truncated','elapsed_ms','error_code','retryable'}
    if type(result) is not dict or set(result) != expected_keys or type(result['ok']) is not bool:
        raise ToolError(ToolCode.OUTPUT_INVALID)
    args = json.loads(action['args_json'])
    path = args.get('path', args.get('source'))
    entry = manifest['files'][path]
    if result['ok']:
        root_fd = open_root(root)
        try:
            raw = read_raw(root_fd, path, expected=entry)
        finally:
            os.close(root_fd)
        validate_observation(result, action['tool_name'], args, raw, entry)
        result = dict(result, evidence_refs=[evidence_id(evidence_payload(project, snapshot, e)) for e in result['data']['excerpts']])
    else:
        if result['error_code'] not in {c.value for c in ToolCode} or result != failure(result['error_code']):
            raise ToolError(ToolCode.OUTPUT_INVALID)
    result = dict(result, elapsed_ms=elapsed)
    if len(canonical_json(result).encode()) > 8192:
        raise ToolError(ToolCode.OUTPUT_LIMIT)
    return VerifiedObservation(result, _SEAL)


class ToolService:
    def __init__(self, db):
        self.db = db
        self.repo = ToolRepository(db)
        self.runner = ToolRunner(db.clock, db.path.parent / '.tool-lifecycle')
        from ..persistence.repositories import TaskRepository
        self.tasks = TaskRepository(db)

    @staticmethod
    def command(attempt_or_action, phase):
        return 'tool:' + content_hash({'id': attempt_or_action, 'phase': phase})

    async def advance(self, task, project, *, io, cancel, boundary):
        current = await io.call(self.repo.current, task, project)
        if not current:
            return 0
        action, attempt = current['action'], current['attempt']
        if attempt:
            await self.runner.verify_lifecycle(attempt['attempt_id'])
        if action['state'] == 'failed':
            error = attempt['error_code'] if attempt else 'TOOL_FAILED'
            if attempt and attempt['attempt_no'] == 3 and error in ('TOOL_TIMEOUT','TOOL_PROCESS_EXIT','TOOL_INTERRUPTED'):
                error = 'TOOL_ATTEMPTS_EXHAUSTED'
            raise ToolError(error)
        if attempt and attempt['execution_state'] == 'pending' and attempt['dispatch_state'] != 'reserved':
            process = json.loads(current['process']['identity_json']) if current['process'] else None
            if process is None:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            await self.runner.old_cleanup(process)
            await io.call(self.repo.mark_recovered, self.command(attempt['attempt_id'], 'recover'), task, project,
                          attempt['attempt_id'], control=True)
            return 0
        if attempt and attempt['execution_state'] != 'pending' and attempt['attempt_no'] >= 3:
            raise ToolError('TOOL_ATTEMPTS_EXHAUSTED')
        if action['next_eligible_at'] and self.db.clock.now().utc_us < action['next_eligible_at']:
            return action['next_eligible_at'] - self.db.clock.now().utc_us
        if not attempt or attempt['execution_state'] != 'pending':
            version = (await io.call(self.repo_task_version, task, project))
            number = attempt['attempt_no'] + 1 if attempt else 1
            invocation = self.command(action['action_id'], f'attempt:{number}')
            await io.call(self.repo.prepare, self.command(invocation, 'prepare'), task, project, action['action_id'],
                          expected_version=version, invocation_id=invocation)
            await boundary('tool_after_prepare', task)
            current = await io.call(self.repo.current, task, project)
            attempt = current['attempt']
        args = json.loads(action['args_json'])
        path = args.get('path', args.get('source'))
        request = dict(tool_name=action['tool_name'], args=args, path=path,
                       entry=current['manifest']['files'][path], epoch=self.db.epoch)
        async def ready(process):
            await io.call(self.repo.dispatch, self.command(attempt['attempt_id'], 'dispatch'), task, project,
                          attempt['attempt_id'], process)
            if not await io.call(self.repo.consume, attempt['attempt_id']):
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        started = time.monotonic()
        try:
            ready_callback = io.owned_callback(ready)
            # The Runner exchange task is explicitly delegated only around the
            # trusted callbacks; ContextVar inheritance is not a capability.
            io.business_guard()()  # No await before Runner claims creation.
            result, process = await self.runner.run(attempt, request, current['snapshot']['root_ref'], cancel=cancel,
                on_ready=ready_callback, boundary=boundary,
                dispatch_gate=io.dispatch_callback(attempt['attempt_id']))
            await boundary('tool_after_return', task)
            # The entire attempt includes source verification and preparation;
            # passing process exit alone does not authorize a late observation.
            now = self.db.clock.now()
            if (now.utc_us >= attempt['deadline_at'] or time.monotonic() - started >= 5 or
                (attempt['origin_epoch'] == self.db.epoch and now.monotonic_us >= attempt['end_monotonic'])):
                result = failure(ToolCode.TIMEOUT)
            if cancel.is_set():
                control = await io.call(self.tasks.get, task, project, control=True)
                result = failure(ToolCode.CANCELLED if control.cancel_requested_at_us is not None else ToolCode.INTERRUPTED)
            validated = await io.call(verify_result, result, action, current['manifest'], current['snapshot']['root_ref'],
                project, current['snapshot']['snapshot_id'], int((time.monotonic()-started)*1000))
        except ToolError as exc:
            if exc.code == ToolCode.CLEANUP_UNCONFIRMED:
                raise
            validated = VerifiedObservation(failure(exc.code, elapsed_ms=int((time.monotonic()-started)*1000)), _SEAL)
        await io.call(self.repo.commit, self.command(attempt['attempt_id'], 'observation'), task, project,
                      attempt['attempt_id'], validated, cleanup_proof={'local_handles': 0, 'confirmed': True}, control=True)
        await boundary('tool_after_commit', task)
        return 0

    def repo_task_version(self, task, project):
        from ..persistence.repositories import TaskRepository
        return TaskRepository(self.db).get(task, project).version

    async def cleanup_task(self, task, project, *, io):
        rows = await io.call(self.repo.processes, task, project)
        for row in rows:
            await self.runner.recover(row['attempt_id'])
        self.runner.assert_clean([r['attempt_id'] for r in rows])
        for row in rows:
            if row['cleanup_state'] == 'confirmed':
                continue
            process = json.loads(row['identity_json']) if row['identity_json'] else None
            await self.runner.verify_lifecycle(row['attempt_id'])
            await self.runner.old_cleanup(process)
            # Once a task is terminal, cleanup only records old attempt state;
            # it must not advance actions or rewrite the terminal checkpoint.
            await io.call(self.repo.mark_recovered, self.command(row['attempt_id'], 'cleanup'), task, project,
                          row['attempt_id'], control=True)
