"""Transaction-local Runtime integration. No I/O, loops, or model dispatch."""
import json

from ..domain.errors import Conflict, InvalidInput, InvalidState
from ..domain.types import canonical_json, content_hash
from ..models.contracts import CallResult
from ..persistence.repositories import event, get_task
from .checkpoints import Checkpoint, CheckpointError, empty_groups
from .tool_checkpoints import ToolCheckpoint, decode_checkpoint


def config(conn, task_id):
    row = conn.execute("SELECT * FROM runtime_configs WHERE task_id=?", (task_id,)).fetchone()
    if not row or content_hash(json.loads(row["body_json"])) != row["config_hash"]:
        raise CheckpointError("Runtime config unavailable or changed")
    return row


def continuation(conn, task_id, attempt_id):
    row = conn.execute('SELECT * FROM runtime_continuations WHERE task_id=? AND source_attempt_id=?',
                       (task_id, attempt_id)).fetchone()
    if row and content_hash(json.loads(row['request_json'])) != row['context_hash']:
        raise CheckpointError('continuation input hash mismatch')
    return row


def load_checkpoint(conn, task_id, *, transitioning_attempt_id=None):
    task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
    row = conn.execute("SELECT * FROM checkpoints WHERE task_id=? AND revision=?",
                       (task_id, task["checkpoint_revision"])).fetchone()
    if not row:
        raise CheckpointError("missing checkpoint")
    cp = decode_checkpoint(row["payload_json"])
    p = cp.payload
    cfg = config(conn, task_id)
    frozen = json.loads(cfg['body_json'])
    tools_enabled = frozen['tools'] != 'disabled'
    investigation_enabled = frozen.get('investigation_protocol') == 'investigation-v1'
    diagnostic = frozen.get('diagnostic_protocol') == 'diagnostic-replay-v1'
    expected_schema = 4 if diagnostic else 3 if investigation_enabled else 2 if tools_enabled else 1
    if p['schema_version'] != expected_schema:
        raise CheckpointError('checkpoint capability/version mismatch')
    if diagnostic:
        if not tools_enabled or investigation_enabled or frozen.get('checkpoint_version') != 4:
            raise CheckpointError('diagnostic capability/config mismatch')
        if task['investigation_outcome'] == 'root_cause_supported':
            from ..diagnostics.report import validate_roots
            report_row = conn.execute("SELECT body_json,context_version FROM reports WHERE task_id=? AND disposition='accepted' ORDER BY report_version DESC LIMIT 1", (task_id,)).fetchone()
            if report_row is None:
                raise CheckpointError('diagnostic root report missing')
            try:
                validate_roots(conn, task_id, report_row['context_version'], json.loads(report_row['body_json'])['body'])
            except InvalidInput as exc:
                raise CheckpointError('diagnostic verification changed') from exc
    if investigation_enabled:
        from ..investigation.state import validate_state
        h = validate_state(conn, task_id)
        if (not tools_enabled or frozen.get('checkpoint_version') != 3 or
            frozen.get('case_id') != h['case_id'] or p['investigation'] != h):
            raise CheckpointError('investigation checkpoint/config mismatch')
        if frozen.get('investigation_execution'):
            from ..investigation.execution_state import validate_execution
            if p.get('execution')!=validate_execution(conn,task_id):
                raise CheckpointError('execution checkpoint mismatch')
            if frozen.get('final_report_gate'):
                from ..investigation.report_repository import validate_gate
                if p.get('report_gate')!=validate_gate(conn,task_id):raise CheckpointError('report gate checkpoint mismatch')
            elif 'report_gate' in p or conn.execute('SELECT 1 FROM final_report_policies WHERE task_id=?',(task_id,)).fetchone():
                raise CheckpointError('unexpected report gate capability')
        elif 'execution' in p or conn.execute('SELECT 1 FROM investigation_execution WHERE task_id=?',(task_id,)).fetchone():
            raise CheckpointError('unexpected execution capability')
    elif frozen.get('investigation_protocol') is not None or conn.execute('SELECT 1 FROM investigation_tasks WHERE task_id=?', (task_id,)).fetchone():
        raise CheckpointError('unexpected investigation capability')
    if tools_enabled:
        from ..tools.state import action_cursor
        if p['actions'] != action_cursor(conn, task_id, p['decision']['id']):
            raise CheckpointError('action cursor mismatch')
    if (p["task_id"] != task_id or p["project_id"] != task["project_id"] or
        p["revision"] != row["revision"] or p["round"]["allocated_slots"] != row["rounds_used"] or
        p["call"]["attempt_id"] != row["active_attempt_id"] or
        p["input"]["context_version"] != row["context_version"] or
        p["round"]["logical_action_id"] != row["next_logical_action"] or
        p["config_hash"] != cfg["config_hash"] or p["config_ref"] != cfg["config_ref"] or
        p["time"]["deadline_at_us"] != task["deadline_at"] or
        p["time"]["accepted_at_us"] != task["accepted_at"] or
        p["task_version_at_commit"] > task["task_version"]):
        raise CheckpointError("checkpoint references disagree")
    previous = conn.execute("SELECT 1 FROM checkpoints WHERE task_id=? AND revision=?",
                            (task_id, p["previous_revision"])).fetchone()
    if not previous:
        raise CheckpointError("broken checkpoint chain")
    if row["phase"] != p["runtime_phase"] or p["round"]["allocated_slots"] != task["rounds_used"]:
        raise CheckpointError("checkpoint phase/counters disagree")
    if any(p["time"][key] != cfg[key] for key in ("anchor_epoch", "anchor_utc_us", "anchor_monotonic_us", "task_end_monotonic_us")):
        raise CheckpointError("checkpoint time anchor mismatch")
    if task["execution_status"] == "running":
        slot = conn.execute("SELECT * FROM execution_slots WHERE owner_task_id=?", (task_id,)).fetchone()
        if (not slot or slot["state"] != "active" or slot["executor_epoch"] != p["owner"]["epoch"] or
            slot["slot_id"] != p["owner"]["slot_id"] or slot["slot_version"] != p["owner"]["slot_version"]):
            raise CheckpointError("checkpoint owner mismatch")
    if p["round"]["seq"] is not None:
        rnd = conn.execute("SELECT r.*,s.logical_action_id,s.format_correction_used FROM runtime_rounds r "
            "JOIN steps s ON s.step_id=r.step_id WHERE r.task_id=? AND r.round_seq=?",
            (task_id, p["round"]["seq"])).fetchone()
        pending = continuation(conn, task_id, rnd['candidate_attempt_id']) if rnd else None
        candidate = None if pending and pending['kind'] == 'correction' else rnd['candidate_attempt_id'] if rnd else None
        if (not rnd or rnd["round_id"] != p["round"]["id"] or rnd["step_id"] != p["round"]["step_id"] or
            rnd["state"] != p["round"]["state"] or rnd["logical_action_id"] != p["round"]["logical_action_id"] or
            rnd["format_correction_used"] != p["round"]["format_correction_used"] or
            candidate != p["call"]["attempt_id"] or rnd["input_revision"] != p["input"]["revision"]):
            raise CheckpointError("checkpoint round mismatch")
        if pending:
            if pending['kind'] == 'correction':
                if (p['input']['correction_intent_ref'] != pending['intent_id'] or
                    p['input']['context_hash'] != pending['context_hash'] or p['input']['context_version'] is not None):
                    raise CheckpointError('pending correction mismatch')
            elif p['retry'] != dict(source_attempt_id=pending['source_attempt_id'],
                    next_eligible_at_us=pending['next_eligible_at_us'], reason=pending['reason'],
                    input_revision=pending['input_revision']):
                raise CheckpointError('pending retry mismatch')
        if p['input']['revision'] == 1:
            correction = conn.execute("SELECT * FROM runtime_continuations WHERE task_id=? AND round_seq=? AND kind='correction'",
                                      (task_id, rnd['round_seq'])).fetchone()
            if (not correction or p['input']['correction_intent_ref'] != correction['intent_id'] or
                p['input']['correction_source_attempt_id'] != correction['source_attempt_id'] or
                p['input']['context_hash'] != correction['context_hash']):
                raise CheckpointError('correction provenance mismatch')
    completed = conn.execute("SELECT COUNT(*) FROM runtime_rounds WHERE task_id=? AND state IN('accepted','rejected')", (task_id,)).fetchone()[0]
    if completed != p["round"]["completed_decisions"]:
        raise CheckpointError("checkpoint completed counter mismatch")
    if p["call"]["attempt_id"] is not None:
        inv = conn.execute("SELECT * FROM runtime_invocations WHERE task_id=? AND attempt_id=?",
                           (task_id, p["call"]["attempt_id"])).fetchone()
        if (not inv or inv["context_version"] != p["input"]["context_version"] or
            inv["request_hash"] != p["input"]["request_hash"] or
            inv["context_hash"] != p["input"]["context_hash"] or
            content_hash(json.loads(inv["request_json"])) != inv["context_hash"] or
            inv["invocation_id"] != p["call"]["invocation_id"]):
            raise CheckpointError("checkpoint request identity mismatch")
        if investigation_enabled:
            from ..investigation.context_repository import validate_binding
            validate_binding(conn, task_id, inv['context_version'], json.loads(inv['request_json']))
        for field in ("started_at_us", "deadline_at_us", "origin_epoch", "deadline_monotonic_us"):
            if inv[field] != p["call"][field]:
                raise CheckpointError("checkpoint attempt deadline mismatch")
        att = conn.execute("SELECT * FROM attempts WHERE task_id=? AND attempt_id=?", (task_id, inv["attempt_id"])).fetchone()
        if not att or att["attempt_no"] != p["call"]["attempt_no"] or att["request_hash"] != inv["request_hash"]:
            raise CheckpointError("checkpoint attempt mismatch")
        if (task["execution_status"] in ("queued", "running") and task["cancel_requested_at"] is None
                and transitioning_attempt_id != inv["attempt_id"]):
            if any(att[key] != p["call"][key] for key in ("dispatch_state", "completion_state")):
                audit_only = conn.execute("SELECT 1 FROM runtime_results WHERE attempt_id=? AND decision_eligible=0", (inv["attempt_id"],)).fetchone()
                if not audit_only:
                    raise CheckpointError("checkpoint call state mismatch")
    if p["result"]["attempt_id"] is not None:
        result = conn.execute("SELECT * FROM runtime_results WHERE task_id=? AND attempt_id=?",
                              (task_id, p["result"]["attempt_id"])).fetchone()
        if not result or result["payload_hash"] != p["result"]["payload_hash"] or content_hash(json.loads(result["result_json"])) != result["payload_hash"]:
            raise CheckpointError("checkpoint result identity mismatch")
        if result["result_state"] != p["result"]["state"]:
            raise CheckpointError("checkpoint result state mismatch")
    if p["decision"]["id"] is not None:
        decision = conn.execute("SELECT * FROM runtime_decisions WHERE task_id=? AND decision_id=?",
                                (task_id, p["decision"]["id"])).fetchone()
        if not decision or decision["attempt_id"] != p["decision"]["source_attempt_id"] or decision["disposition"] != p["decision"]["disposition"]:
            raise CheckpointError("checkpoint decision identity mismatch")
    if p["plan"]["version"] is not None:
        plan = conn.execute("SELECT decision_id FROM plans WHERE task_id=? AND plan_version=?",
                            (task_id, p["plan"]["version"])).fetchone()
        if not plan or plan[0] != p["plan"]["source_decision_id"]:
            raise CheckpointError("checkpoint plan mismatch")
    if p["terminal"]["execution_status"] is not None:
        for pkey, tkey in (("execution_status", "execution_status"), ("investigation_outcome", "investigation_outcome"),
                           ("error_code", "error_code"), ("outcome_reason", "outcome_reason")):
            if p["terminal"][pkey] != task[tkey]:
                raise CheckpointError("checkpoint terminal mismatch")
        if p["report"]["accepted_ref"] is not None:
            report = conn.execute("SELECT * FROM reports WHERE task_id=? AND disposition='accepted'", (task_id,)).fetchone()
            if (not report or p["report"]["accepted_ref"] != f"{task_id}:{report['report_version']}" or
                p["report"]["validation_ref"] != content_hash(json.loads(report["validation_json"]))):
                raise CheckpointError("checkpoint final report mismatch")
    return cp


def time_guard(db, task, cfg):
    now = db.clock.now()
    if now.utc_us < task["last_seen_utc"] - 2_000_000:
        raise InvalidState("CLOCK_UNTRUSTED")
    if cfg["anchor_epoch"] != db.epoch:
        raise InvalidState("RUNTIME_OWNER_RECOVERY_REQUIRED")
    elapsed = now.monotonic_us - cfg["anchor_monotonic_us"]
    if elapsed < 0 or abs(now.utc_us - cfg["anchor_utc_us"] - elapsed) > 2_000_000:
        raise InvalidState("CLOCK_UNTRUSTED")
    if now.monotonic_us >= cfg["task_end_monotonic_us"]:
        raise InvalidState("task deadline expired")


def guard_owner(db, conn, task):
    cfg = config(conn, task["task_id"])
    time_guard(db, task, cfg)
    slot = conn.execute("SELECT * FROM execution_slots WHERE owner_task_id=?", (task["task_id"],)).fetchone()
    if not slot or slot["state"] != "active" or slot["executor_epoch"] != db.epoch:
        raise InvalidState("RUNTIME_OWNER_RECOVERY_REQUIRED")
    return cfg


def guard_prepare(db, conn, task, action_id, request):
    cfg = guard_owner(db, conn, task)
    cp = load_checkpoint(conn, task["task_id"]).payload
    if request is None:
        raise InvalidState("Runtime tasks require the Runtime prepare contract")
    if cp['runtime_phase'] in ('wait_retry', 'need_correction'):
        rnd = conn.execute('SELECT * FROM runtime_rounds WHERE task_id=? AND round_seq=?',
                           (task['task_id'], cp['round']['seq'])).fetchone()
        intent = continuation(conn, task['task_id'], rnd['candidate_attempt_id'])
        if (not intent or request.get('intent_id') != intent['intent_id'] or
            action_id != cp['round']['logical_action_id'] or
            request['input_revision'] != intent['input_revision'] or
            content_hash(request['model_input']) != intent['context_hash'] or
            request['counter_fingerprint'] != json.loads(cfg['body_json'])['counter_fingerprint']):
            raise Conflict('continuation identity mismatch')
        if db.clock.now().utc_us < intent['next_eligible_at_us']:
            raise InvalidState('RETRY_NOT_READY')
        return
    if cp["runtime_phase"] not in ("need_plan", "need_decision"):
        raise InvalidState("no new decision round permitted")
    if conn.execute("SELECT 1 FROM runtime_rounds WHERE task_id=? AND state='open'", (task["task_id"],)).fetchone():
        raise InvalidState("open Runtime round")
    body = json.loads(cfg["body_json"])
    if (request["counter_fingerprint"] != body["counter_fingerprint"] or
        request["input_revision"] != 0 or action_id != f"round:{task['rounds_used'] + 1}"):
        raise Conflict("Runtime request identity mismatch")
    # Only the next round of an already accepted decision may be allocated.
    parent = cp["decision"]["id"]
    if task["rounds_used"] and (not parent or cp["decision"]["disposition"] != "accepted"):
        raise InvalidState("previous decision not accepted")


def bind_attempt(db, conn, task_id, step_id, attempt_id, context_version, request_hash, request):
    cfg = config(conn, task_id)
    if json.loads(cfg['body_json']).get('investigation_execution'):
        from ..investigation.context_repository import packet
        if packet(request['model_input']) is None:
            raise InvalidInput('INVESTIGATION_CONTEXT_REQUIRED')
    task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
    # T1 has incremented rounds_used in this transaction; read the preceding
    # checkpoint without comparing its historical counter to the new task row.
    cp = decode_checkpoint(conn.execute("SELECT payload_json FROM checkpoints WHERE task_id=? AND revision=?",
        (task_id, task["checkpoint_revision"])).fetchone()[0]).payload
    now = db.clock.now()
    deadline = request["deadline_at_us"]
    if not now.utc_us < deadline <= task["deadline_at"]:
        raise InvalidInput("invalid attempt deadline")
    seq = task["rounds_used"]
    round_id = content_hash({"task": task_id, "round": seq})
    if request.get('intent_id'):
        seq = cp['round']['seq']
        conn.execute('UPDATE runtime_rounds SET candidate_attempt_id=? WHERE task_id=? AND round_seq=?',
                     (attempt_id, task_id, seq))
    else:
        conn.execute("INSERT INTO runtime_rounds(task_id,round_seq,round_id,step_id,parent_decision_id,state,candidate_attempt_id) "
                     "VALUES(?,?,?,?,?,'open',?)",
                     (task_id, seq, round_id, step_id, cp["decision"]["id"], attempt_id))
    conn.execute("INSERT INTO runtime_invocations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                 (request["invocation_id"], task_id, seq, attempt_id, context_version, request['input_revision'],
                  canonical_json(request["model_input"]), request_hash, content_hash(request["model_input"]),
                  request["counter_fingerprint"], now.utc_us, deadline, db.epoch,
                  now.monotonic_us + deadline - now.utc_us))
    if json.loads(cfg['body_json'])['tools'] != 'disabled':
        from ..tools.state import bind_visibility
        bind_visibility(conn, task_id, context_version, request['model_input'])
    event(db, conn, task_id, 'continuation_prepared' if request.get('intent_id') else 'round_opened',
          {"round_id": round_id, "round_seq": seq}, attempt_id)


def guard_attempt(db, conn, task, attempt):
    guard_owner(db, conn, task)
    cp = load_checkpoint(conn, task["task_id"]).payload
    row = conn.execute("SELECT * FROM runtime_invocations WHERE attempt_id=?", (attempt["attempt_id"],)).fetchone()
    if not row or cp["call"]["attempt_id"] != attempt["attempt_id"]:
        raise InvalidState("not current Runtime attempt")
    if db.clock.now().utc_us >= row["deadline_at_us"]:
        raise InvalidState("MODEL_ATTEMPT_DEADLINE_EXCEEDED")
    if row["origin_epoch"] == db.epoch and db.clock.now().monotonic_us >= row["deadline_monotonic_us"]:
        raise InvalidState("MODEL_ATTEMPT_DEADLINE_EXCEEDED")


def record_result(db, conn, task, attempt, result):
    """Called inside the SAME budget/result transaction, after normalization."""
    invocation = conn.execute("SELECT * FROM runtime_invocations WHERE attempt_id=?", (attempt["attempt_id"],)).fetchone()
    if not invocation:
        raise Conflict("unbound Runtime result")
    call = CallResult.from_payload(result)
    if (call.attempt_id != attempt["attempt_id"] or call.attempt_no != attempt["attempt_no"] or
        call.local_input_tokens != conn.execute("SELECT input_tokens FROM contexts WHERE task_id=? AND context_version=?",
                (task["task_id"], attempt["context_version"])).fetchone()[0]):
        raise Conflict("model result identity mismatch")
    encoded = canonical_json(result)
    result_id = content_hash({"attempt": attempt["attempt_id"], "kind": "model_result"})
    can_advance = False
    try:
        cp = load_checkpoint(conn, task["task_id"], transitioning_attempt_id=attempt["attempt_id"]).payload
        guard_owner(db, conn, task)
    except (CheckpointError, InvalidState):
        pass  # Accounting is independent from permission to advance.
    else:
        can_advance = (cp["call"]["attempt_id"] == attempt["attempt_id"] and
            cp["owner"]["epoch"] == db.epoch and task["execution_status"] == "running" and
            task["cancel_requested_at"] is None and cp["round"]["state"] == "open")
    conn.execute("INSERT INTO runtime_results VALUES(?,?,?,?,?,?,?)",
                 (result_id, task["task_id"], attempt["attempt_id"], content_hash(result), result["result_state"], encoded,
                  int(can_advance)))
    return can_advance


def write_checkpoint(db, conn, task_id, command_id, operation):
    """Project authoritative committed-in-this-transaction facts into CP-v1."""
    task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
    cfg = config(conn, task_id)
    now = db.clock.now()
    groups = empty_groups()
    p = dict(groups, schema_version=1, runtime_protocol_version=1, task_id=task_id,
             project_id=task["project_id"], config_ref=cfg["config_ref"], config_hash=cfg["config_hash"],
             revision=task["checkpoint_revision"] + 1, previous_revision=task["checkpoint_revision"],
             task_version_at_commit=task["task_version"] + 1,
             origin_command_id=command_id, origin_operation=operation,
             runtime_phase="need_plan", next_operation="prepare_attempt")
    p["time"] = dict(accepted_at_us=task["accepted_at"], deadline_at_us=task["deadline_at"],
                     last_seen_utc_us=now.utc_us, anchor_epoch=cfg["anchor_epoch"],
                     anchor_utc_us=cfg["anchor_utc_us"], anchor_monotonic_us=cfg["anchor_monotonic_us"],
                     task_end_monotonic_us=cfg["task_end_monotonic_us"])
    p["control"]["cancel_seq_at_commit"] = task["cancel_seq"]
    slot = conn.execute("SELECT * FROM execution_slots WHERE owner_task_id=?", (task_id,)).fetchone()
    if slot:
        p["owner"] = dict(epoch=slot["executor_epoch"], slot_id=slot["slot_id"], slot_version=slot["slot_version"])
    completed = conn.execute("SELECT COUNT(*) FROM runtime_rounds WHERE task_id=? AND state IN('accepted','rejected')", (task_id,)).fetchone()[0]
    p["round"].update(allocated_slots=task["rounds_used"], completed_decisions=completed, format_correction_used=0)
    rnd = conn.execute("SELECT * FROM runtime_rounds WHERE task_id=? ORDER BY round_seq DESC LIMIT 1", (task_id,)).fetchone()
    if rnd:
        step = conn.execute("SELECT * FROM steps WHERE step_id=?", (rnd["step_id"],)).fetchone()
        p["round"].update(seq=rnd["round_seq"], id=rnd["round_id"], step_id=rnd["step_id"],
                          logical_action_id=step["logical_action_id"], state=rnd["state"],
                          format_correction_used=step["format_correction_used"])
        inv = conn.execute("SELECT * FROM runtime_invocations WHERE attempt_id=?", (rnd["candidate_attempt_id"],)).fetchone()
        att = conn.execute("SELECT * FROM attempts WHERE attempt_id=?", (inv["attempt_id"],)).fetchone()
        p["input"].update(revision=inv["input_revision"], context_version=inv["context_version"],
                          request_hash=inv["request_hash"], context_hash=inv["context_hash"])
        p["call"] = dict(invocation_id=inv["invocation_id"], attempt_id=att["attempt_id"], attempt_no=att["attempt_no"],
                         dispatch_state=att["dispatch_state"], completion_state=att["completion_state"],
                         started_at_us=inv["started_at_us"], deadline_at_us=inv["deadline_at_us"],
                         origin_epoch=inv["origin_epoch"], deadline_monotonic_us=inv["deadline_monotonic_us"])
        p.update(runtime_phase="await_model", next_operation="resume_reserved")
        result = conn.execute("SELECT * FROM runtime_results WHERE attempt_id=? AND decision_eligible=1", (att["attempt_id"],)).fetchone()
        if result:
            p["result"] = dict(attempt_id=att["attempt_id"], payload_hash=result["payload_hash"], state=result["result_state"])
            p.update(runtime_phase="validate_result", next_operation="validate_result")
        decision = conn.execute("SELECT * FROM runtime_decisions WHERE attempt_id=?", (att["attempt_id"],)).fetchone()
        if decision:
            p["decision"] = dict(id=decision["decision_id"], disposition=decision["disposition"],
                                 source_attempt_id=att["attempt_id"], validator_version=decision["validator_version"])
            if decision["disposition"] == "accepted":
                p.update(runtime_phase="need_decision", next_operation="consume_decision")
        correction = conn.execute("SELECT * FROM runtime_continuations WHERE task_id=? AND round_seq=? AND kind='correction'",
                                  (task_id, rnd['round_seq'])).fetchone()
        if correction:
            p['input'].update(revision=1, correction_source_attempt_id=correction['source_attempt_id'],
                              correction_intent_ref=correction['intent_id'])
        pending = continuation(conn, task_id, att['attempt_id'])
        if pending and pending['kind'] == 'correction':
            p['input'].update(context_version=None, request_hash=content_hash({'intent': pending['intent_id'],
                'input': json.loads(pending['request_json'])}), context_hash=pending['context_hash'])
            p['call'] = empty_groups()['call']
            p.update(runtime_phase='need_correction', next_operation='prepare_correction')
        elif pending:
            p['retry'] = dict(source_attempt_id=att['attempt_id'], next_eligible_at_us=pending['next_eligible_at_us'],
                              reason=pending['reason'], input_revision=pending['input_revision'])
            p.update(runtime_phase='wait_retry', next_operation='wait_retry')
    plan = conn.execute("SELECT * FROM plans WHERE task_id=? ORDER BY plan_version DESC LIMIT 1", (task_id,)).fetchone()
    if plan:
        p["plan"] = dict(version=plan["plan_version"], source_decision_id=plan["decision_id"])
    report = conn.execute("SELECT * FROM reports WHERE task_id=? AND disposition='accepted' ORDER BY report_version DESC LIMIT 1", (task_id,)).fetchone()
    if report:
        ref = f"{task_id}:{report['report_version']}"
        p["report"] = dict(proposal_ref=ref, accepted_ref=ref, source_context_version=report["context_version"],
                           validation_ref=content_hash(json.loads(report["validation_json"])))
    if task["execution_status"] not in ("queued", "running"):
        p.update(runtime_phase="terminal", next_operation="none")
        p["terminal"] = dict(execution_status=task["execution_status"], investigation_outcome=task["investigation_outcome"],
                             error_code=task["error_code"], outcome_reason=task["outcome_reason"])
    if json.loads(cfg['body_json'])['tools'] != 'disabled':
        from ..tools.state import action_cursor
        p['schema_version'] = 2
        p['actions'] = action_cursor(conn, task_id, p['decision']['id'])
        if p['runtime_phase'] != 'terminal' and p['actions']['pending_ids']:
            p.update(runtime_phase='execute_actions', next_operation='execute_actions')
        if json.loads(cfg['body_json']).get('investigation_protocol') == 'investigation-v1':
            from ..investigation.state import head
            from .investigation_checkpoints import InvestigationCheckpoint
            p['schema_version'] = 3
            p['investigation'] = head(conn, task_id)
            if json.loads(cfg['body_json']).get('investigation_execution'):
                from ..investigation.execution_state import view
                p['execution']=view(conn,task_id)
                if json.loads(cfg['body_json']).get('final_report_gate'):
                    from ..investigation.report_repository import gate_view
                    p['report_gate']=gate_view(conn,task_id)
                if p['execution']['status']=='awaiting_report' and p['runtime_phase']!='terminal':
                    p.update(runtime_phase='awaiting_report',next_operation='none')
            cp = InvestigationCheckpoint(p)
        elif json.loads(cfg['body_json']).get('diagnostic_protocol') == 'diagnostic-replay-v1':
            from .diagnostic_checkpoints import DiagnosticCheckpoint
            p['schema_version'] = 4
            p['diagnostic'] = {'protocol': 'diagnostic-replay-v1'}
            cp = DiagnosticCheckpoint(p)
        else:
            cp = ToolCheckpoint(p)
    else:
        cp = Checkpoint(p)
    conn.execute("UPDATE tasks SET checkpoint_revision=?,task_version=? WHERE task_id=?",
                 (p["revision"], p["task_version_at_commit"], task_id))
    conn.execute("INSERT INTO checkpoints VALUES(?,?,?,?,?,?,?,?)",
                 (task_id, p["revision"], p["runtime_phase"], p["round"]["logical_action_id"], task["rounds_used"],
                  p["call"]["attempt_id"], p["input"]["context_version"], cp.dumps()))
    event(db, conn, task_id, "checkpoint_committed", {"revision": p["revision"], "command_id": command_id})
    return cp
