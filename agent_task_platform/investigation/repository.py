"""Explicit persistence port. Records proposals, never executes an investigation."""
import json

from ..domain.errors import Conflict, InvalidState
from ..domain.types import content_hash, integer, identifier
from ..models.contracts import CallResult
from ..persistence.repositories import get_task, expect_version, live_task, event
from ..runtime.storage import guard_owner, load_checkpoint, write_checkpoint
from .case_bundle import CaseBundle
from .contracts import InvestigationProposal
from .state import head, persist_proposal, preserve, validate_state


class InvestigationRepository:
    def __init__(self, database):
        self.db = database

    def record_proposal(self, command_id, task_id, project_id, *, expected_version, expected_revision, source_attempt_id):
        integer(expected_revision, 'expected investigation revision')
        identifier(source_attempt_id, 'source attempt')
        # Read only a durable model result, never accept a caller-authored Claim as evidence.
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            if conn.execute('SELECT 1 FROM investigation_execution WHERE task_id=?',(task_id,)).fetchone():
                raise InvalidState('execution tasks require atomic decision acceptance')
            result = conn.execute('SELECT * FROM runtime_results WHERE task_id=? AND attempt_id=?', (task_id, source_attempt_id)).fetchone()
            if not result or result['result_state'] != 'returned' or not result['decision_eligible']:
                raise InvalidState('known persisted model result required')
            saved_hash = result['payload_hash']
            if content_hash(json.loads(result['result_json'])) != saved_hash:
                raise Conflict('model result hash mismatch')
            call = CallResult.from_payload(json.loads(result['result_json']))
            if call.failure:
                raise InvalidState('failed model result cannot propose an investigation revision')
            proposal = InvestigationProposal.loads(call.response.text)

        def operation(conn):
            task = get_task(conn, task_id, project_id)
            # Replayed sources return their original revision without changing any state.
            old = conn.execute('SELECT revision,payload_hash FROM investigation_revisions WHERE task_id=? AND source_attempt_id=?', (task_id, source_attempt_id)).fetchone()
            if old:
                if old['payload_hash'] != content_hash(proposal.payload):
                    raise Conflict('source proposal changed')
                return dict(revision=old['revision'], payload_hash=old['payload_hash'])
            expect_version(task, expected_version)
            live_task(self.db, task)
            guard_owner(self.db, conn, task)
            cp = load_checkpoint(conn, task_id).payload
            if cp['schema_version'] != 3:
                raise InvalidState('explicit investigation-v1 task required')
            h = validate_state(conn, task_id)
            if h['revision'] != expected_revision:
                raise Conflict('stale investigation revision')
            if cp['runtime_phase'] != 'validate_result' or cp['result']['attempt_id'] != source_attempt_id or cp['result']['payload_hash'] != saved_hash:
                raise Conflict('not the current persisted result')
            if conn.execute('SELECT 1 FROM runtime_decisions WHERE attempt_id=?', (source_attempt_id,)).fetchone():
                raise InvalidState('decision already consumed')
            if conn.execute('SELECT 1 FROM budget_balances WHERE task_id=? AND breached=1', (task_id,)).fetchone():
                raise InvalidState('budget breached')
            fresh = conn.execute('SELECT * FROM runtime_results WHERE task_id=? AND attempt_id=?', (task_id, source_attempt_id)).fetchone()
            if fresh['payload_hash'] != saved_hash or not fresh['decision_eligible']:
                raise Conflict('result changed')
            previous = conn.execute('SELECT payload_json FROM investigation_revisions WHERE task_id=? AND revision=?', (task_id, h['revision'])).fetchone()
            preserve(json.loads(previous[0]), proposal.payload)
            bundle = CaseBundle(json.loads(conn.execute('SELECT manifest_json FROM investigation_cases WHERE case_id=?', (h['case_id'],)).fetchone()[0]))
            revision = h['revision'] + 1
            payload_hash = content_hash(proposal.payload)
            conn.execute('INSERT INTO investigation_revisions VALUES(?,?,?,?,?,?,?,?,?,?)',
                         (task_id, revision, h['revision'], fresh['result_id'], source_attempt_id, proposal.dumps(), payload_hash,
                          task['checkpoint_revision'] + 1, command_id, self.db.clock.now().utc_us))
            persist_proposal(conn, task_id, revision, proposal.payload, bundle, cp['input']['context_version'])
            changed = conn.execute('UPDATE investigation_tasks SET head_revision=?,head_hash=? WHERE task_id=? AND head_revision=?',
                                   (revision, payload_hash, task_id, expected_revision)).rowcount
            if changed != 1:
                raise Conflict('investigation head CAS failed')
            write_checkpoint(self.db, conn, task_id, command_id, 'record_investigation_proposal')
            event(self.db, conn, task_id, 'investigation_revision_recorded', dict(revision=revision, payload_hash=payload_hash), source_attempt_id)
            return dict(revision=revision, payload_hash=payload_hash)

        return self.db.command(command_id, 'record_investigation_proposal',
            dict(task=task_id, project=project_id, version=expected_version, revision=expected_revision,
                 source_attempt=source_attempt_id, payload_hash=content_hash(proposal.payload)), operation)

    def get(self, task_id, project_id):
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            cp = load_checkpoint(conn, task_id).payload
            if cp['schema_version'] != 3:
                raise InvalidState('investigation is not enabled')
            h = validate_state(conn, task_id)
            row = conn.execute('SELECT payload_json FROM investigation_revisions WHERE task_id=? AND revision=?', (task_id, h['revision'])).fetchone()
            checks = [dict(r) for r in conn.execute('SELECT claim_id,evidence_id,rule,result,semantic_status FROM investigation_checks WHERE task_id=? AND revision=? ORDER BY claim_id', (task_id, h['revision']))]
            return dict(**h, proposal=json.loads(row[0]), checks=checks)
