"""Explicit transactional primitives used by the single-Agent execution loop.

Methods never call a model. Unknown requests are classified/finalized, never retried.
Only trusted, already-sanitized control inputs may be supplied to this internal port.
"""
from dataclasses import asdict
import json

from ..budget.service import BudgetRepository
from ..domain.errors import BudgetExceeded, Conflict, InvalidInput, InvalidState
from ..domain.types import Reservation, ExecutionStatus as S, InvestigationOutcome as O, canonical_json, content_hash, identifier, runtime_scope
from ..models.contracts import (CallResult, ErrorCode, ModelFailure, ModelInput, ModelProfile,
                                ModelResponse, ResultState)
from ..persistence.repositories import TaskRepository, expect_version, get_task, live_task, event
from .checkpoints import CheckpointError
from .decisions import DecisionError, validate_decision
from .storage import config, guard_owner, load_checkpoint, write_checkpoint, time_guard


VALIDATOR_VERSION = "decision-v1"


class RuntimeRepository:
    def __init__(self, database):
        self.db = database
        self.budget = BudgetRepository(database)
        self.tasks = TaskRepository(database)

    def verify_investigation_execution(self,task_id,project_id,*,profile,counter):
        with self.db.read() as conn:
            get_task(conn,task_id,project_id)
            cfg=json.loads(config(conn,task_id)['body_json'])
            if (cfg.get('investigation_execution')!='investigation-loop-v1' or cfg['profile']!=asdict(profile) or
                cfg['counter_fingerprint']!=counter.fingerprint):
                raise Conflict('frozen investigation execution profile/counter changed')
            load_checkpoint(conn,task_id)
        return True

    def investigation_input(self,task_id,project_id,*,checkpoint_revision,profile,counter):
        """Freeze or restore one context for this committed Runtime boundary."""
        from ..investigation.context_repository import EvidenceContextRepository
        from ..investigation.query import EvidenceFilter,EvidenceQueryRepository
        contexts=EvidenceContextRepository(self.db)
        with self.db.read() as conn:
            task=get_task(conn,task_id,project_id)
            head=conn.execute('SELECT head_revision FROM investigation_tasks WHERE task_id=?',(task_id,)).fetchone()
            if not head:raise InvalidState('investigation capability required')
            # Ownership recovery creates a new CP revision, but does not create
            # a new logical round or change its already frozen model input.
            identity=content_hash(dict(task=task_id,round=task['rounds_used']+1,investigation_revision=head[0]))
            command='investigation-context:'+identity
            receipt=conn.execute('SELECT result_json FROM command_results WHERE command_id=?',(command,)).fetchone()
            selection=json.loads(receipt[0])['selection_id'] if receipt else None
            if not selection and task['checkpoint_revision']!=checkpoint_revision:raise Conflict('stale context boundary')
            snapshot=conn.execute('SELECT snapshot_id FROM task_tool_policy WHERE task_id=?',(task_id,)).fetchone()[0]
        if selection:return contexts.restore(task_id,project_id,selection)['model_input']
        query=EvidenceQueryRepository(self.db).search('investigation-query:'+identity,task_id,project_id,EvidenceFilter(project_id,snapshot))
        saved=contexts.create(command,task_id,project_id,query.result['query_id'],profile=profile,counter=counter)
        return contexts.restore(task_id,project_id,saved.result['selection_id'])['model_input']

    def attach(self, command_id, task_id, project_id, *, expected_version, profile, counter,
               script_version="scripted-v1", investigation_case=None, investigation_execution=False, final_report_gate=False,
               isolation_policy=None, diagnostic=False):
        if not isinstance(profile, ModelProfile):
            raise InvalidInput("scripted ModelProfile required")
        identifier(counter.fingerprint, "counter fingerprint")
        identifier(script_version, "script version")
        body = {"engine_version": "persistence-v1", "protocol_version": 1,
                "profile": asdict(profile), "counter_fingerprint": counter.fingerprint,
                "script_version": script_version, "unknown_result_policy": "fail_closed",
                "tools": "disabled", "rag": "disabled", "memory": "disabled"}
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            frozen_input = json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?', (task_id,)).fetchone()[0])
        if frozen_input['snapshot_refs']:
            from ..tools.contracts import REGISTRY
            body.update(engine_version='tools-v1', tools=REGISTRY.definitions(diagnostic=diagnostic), checkpoint_version=2,
                        snapshot_id=frozen_input['snapshot_refs'][0])
        if diagnostic:
            if type(diagnostic) is not bool or not frozen_input['snapshot_refs'] or investigation_case is not None:
                raise InvalidInput('diagnostic protocol requires its own authorized snapshot')
            body['diagnostic_protocol'] = 'diagnostic-replay-v1'
            if frozen_input.get('incident_scope') is not None:
                body['incident_scope_hash'] = content_hash(frozen_input['incident_scope'])
            body['checkpoint_version'] = 4
        if investigation_case is not None:
            from ..investigation.case_bundle import CaseBundle
            if not isinstance(investigation_case, CaseBundle) or not frozen_input['snapshot_refs']:
                raise InvalidInput('investigation requires a frozen case and authorized snapshot')
            body.update(engine_version='investigation-foundation-v1', checkpoint_version=3,
                        investigation_protocol='investigation-v1', case_id=investigation_case.case_id)
        if type(investigation_execution) is not bool or investigation_execution and investigation_case is None:
            raise InvalidInput('execution requires explicit investigation case')
        if investigation_execution:
            body.update(investigation_execution='investigation-loop-v1',engine_version='investigation-loop-v1')
        if type(final_report_gate) is not bool or final_report_gate and not investigation_execution:
            raise InvalidInput('final report gate requires explicit investigation execution')
        if final_report_gate:body['final_report_gate']='final-report-gate-v1'
        if isolation_policy is not None:
            from ..isolation.protocol import MODE, exact, run_key
            exact(isolation_policy, ('mode', 'deployment_digest'))
            if isolation_policy['mode'] != MODE or not final_report_gate:
                raise InvalidInput('isolation requires explicit investigation execution and final report gate')
            run_key(isolation_policy['deployment_digest'])
            body['isolation_policy'] = dict(isolation_policy)
        body_hash = content_hash(body)

        def operation(conn):
            task = get_task(conn, task_id, project_id)
            old = conn.execute("SELECT * FROM runtime_configs WHERE task_id=?", (task_id,)).fetchone()
            if old:
                if old["config_hash"] != body_hash:
                    raise Conflict("Runtime config is frozen")
                load_checkpoint(conn, task_id)
                return {"task_id": task_id, "attached": True}
            expect_version(task, expected_version)
            live_task(self.db, task)
            if conn.execute("SELECT 1 FROM attempts WHERE task_id=?", (task_id,)).fetchone():
                raise InvalidState("RUNTIME_STATE_INCOMPATIBLE")
            inputs = json.loads(conn.execute("SELECT input_json FROM task_inputs WHERE task_id=?", (task_id,)).fetchone()[0])
            if inputs["profile_version"] != profile.version:
                raise Conflict("task profile frozen")
            runtime_scope(inputs['prompt'])
            slot = conn.execute("SELECT * FROM execution_slots WHERE owner_task_id=?", (task_id,)).fetchone()
            if slot and slot['state'] == 'active' and slot['executor_epoch'] != self.db.epoch:
                # submit can claim before the first Engine checkpoint. The database
                # inode lock excludes a second live host. Only this proven pre-runtime
                # phase may change owner here; attached work uses recover_owner.
                checkpoint = conn.execute("SELECT phase,active_attempt_id FROM checkpoints "
                    "WHERE task_id=? AND revision=?", (task_id, task['checkpoint_revision'])).fetchone()
                if (checkpoint is None or checkpoint['phase'] != 'claimed' or checkpoint['active_attempt_id']
                        or task['rounds_used'] != 0):
                    raise InvalidState("RUNTIME_OWNER_RECOVERY_REQUIRED")
                changed = conn.execute("UPDATE execution_slots SET executor_epoch=?,slot_version=slot_version+1 "
                    "WHERE slot_id=? AND owner_task_id=? AND state='active' AND executor_epoch=? AND slot_version=?",
                    (self.db.epoch, slot['slot_id'], task_id, slot['executor_epoch'], slot['slot_version']))
                if changed.rowcount != 1:
                    raise Conflict("pre-runtime slot owner changed")
                event(self.db, conn, task_id, "runtime_claim_recovered")
            now = self.db.clock.now()
            ref = content_hash({"task": task_id, "config": body_hash})
            conn.execute("INSERT INTO runtime_configs VALUES(?,?,?,?,?,?,?,?)",
                         (task_id, ref, body_hash, canonical_json(body), self.db.epoch, now.utc_us,
                          now.monotonic_us, now.monotonic_us + task["deadline_at"] - now.utc_us))
            if frozen_input['snapshot_refs']:
                conn.execute('INSERT INTO task_tool_policy VALUES(?,?,?,?)',
                    (task_id, project_id, frozen_input['snapshot_refs'][0], inputs['budget']['tool_attempts']))
            if investigation_case is not None:
                from ..investigation.state import initialize
                initialize(self.db, conn, task_id, investigation_case, command_id)
            if investigation_execution:
                conn.execute("INSERT INTO investigation_execution VALUES(?,'investigation-loop-v1')",(task_id,))
            if final_report_gate:
                conn.execute("INSERT INTO final_report_policies VALUES(?,'final-report-gate-v1',2)",(task_id,))
            guard_owner(self.db, conn, task)
            write_checkpoint(self.db, conn, task_id, command_id, "runtime_attached")
            event(self.db, conn, task_id, "runtime_attached", {"config_hash": body_hash})
            return {"task_id": task_id, "attached": True}

        return self.db.command(command_id, "attach_runtime", {"task": task_id, "project": project_id,
            "version": expected_version, "config": body}, operation)

    def isolation_policy(self, task_id, project_id):
        with self.db.read() as conn:
            get_task(conn, task_id, project_id)
            if not conn.execute('SELECT 1 FROM runtime_configs WHERE task_id=?', (task_id,)).fetchone():
                return None
            return json.loads(config(conn, task_id)['body_json']).get('isolation_policy')

    def prepare(self, command_id, task_id, project_id, *, expected_version, invocation_id,
                model_input, profile, counter):
        """T1 for a new logical round; continuations use their separate guarded port."""
        if not isinstance(model_input, ModelInput):
            raise InvalidInput("ModelInput required")
        identifier(invocation_id, "invocation id")
        with self.db.read() as conn:
            task = get_task(conn, task_id, project_id)
            cfg = config(conn, task_id)
            frozen = json.loads(cfg["body_json"])
            cp = load_checkpoint(conn, task_id).payload
            if frozen["profile"] != asdict(profile) or frozen["counter_fingerprint"] != counter.fingerprint:
                raise Conflict("profile/counter changed")
            action = f"round:{task['rounds_used'] + 1}"
            # Replayed T1 must retain the original logical identity, even after commit.
            old = conn.execute("SELECT a.step_id,s.logical_action_id FROM runtime_invocations i "
                "JOIN attempts a ON a.attempt_id=i.attempt_id JOIN steps s ON s.step_id=a.step_id "
                "WHERE i.invocation_id=? AND i.task_id=?", (invocation_id, task_id)).fetchone()
            if old:
                action = old["logical_action_id"]
                old_inv = conn.execute("SELECT * FROM runtime_invocations WHERE invocation_id=?", (invocation_id,)).fetchone()
                deadline = old_inv["deadline_at_us"]
            else:
                now = self.db.clock.now()
                deadline = min(task["deadline_at"], now.utc_us + profile.timeout_us,
                               model_input.deadline_at_us or task["deadline_at"])
        from ..models.contracts import request_input_tokens
        tokens = request_input_tokens(model_input, profile, counter)
        size = len(canonical_json(model_input.payload()).encode("utf-8"))
        identity = content_hash({"task": task_id, "project": project_id, "action": action,
                                 "input": model_input.payload(), "profile": asdict(profile),
                                 "counter": counter.fingerprint})
        price = profile.price
        reservation = Reservation(tokens, size, model_input.max_output_tokens, model_input.max_output_bytes,
            price.upper_bound(tokens, model_input.max_output_tokens) if price else None, price.version if price else None)
        return self.budget.reserve(command_id, task_id, project_id, expected_version=expected_version,
            logical_action_id=action, request_hash=identity, reservation=reservation,
            runtime_request={"invocation_id": invocation_id, "model_input": model_input.payload(),
                             "counter_fingerprint": counter.fingerprint, "input_revision": 0,
                             "deadline_at_us": deadline})

    def store_result(self, command_id, attempt_id, project_id, *, counter,
                     response=None, failure=None):
        """T_result: bounded result + all accounting + candidate CP in one commit."""
        if (response is None) == (failure is None):
            raise InvalidInput("exactly one response or failure required")
        if response is not None and not isinstance(response, ModelResponse):
            raise InvalidInput("ModelResponse required")
        if failure is not None and not isinstance(failure, ModelFailure):
            raise InvalidInput("ModelFailure required")
        with self.db.read() as conn:
            attempt = self.budget._attempt(conn, attempt_id, project_id)
            inv = conn.execute("SELECT * FROM runtime_invocations WHERE attempt_id=?", (attempt_id,)).fetchone()
            if not inv:
                raise InvalidState("unbound Runtime attempt")
            cfg = json.loads(config(conn, attempt["task_id"])["body_json"])
            if counter.fingerprint != cfg["counter_fingerprint"]:
                raise Conflict("counter changed")
            request = json.loads(inv["request_json"])
            input_tokens = conn.execute("SELECT input_tokens FROM contexts WHERE task_id=? AND context_version=?",
                                        (attempt["task_id"], attempt["context_version"])).fetchone()[0]
            already_persisted = attempt["result_json"] is not None
        output_tokens = output_bytes = None
        usage = response.usage if response else None
        if response:
            if cfg['tools'] != 'disabled':
                from ..tools.contracts import safe_content
                # Reject before the provider body or Usage is persisted. Keep
                # unresolved reservations; never convert this into a zero bill.
                safe_content(response.text)
            output_bytes = len(response.text.encode("utf-8"))
            try:
                output_tokens = (usage.output_tokens if cfg['profile']['version'].startswith('openai-')
                                 else counter.count_output(response.text))
            except InvalidInput:
                failure = ModelFailure(ErrorCode.INVALID_RESPONSE, False, ResultState.RETURNED)
            if (output_bytes > request["max_output_bytes"] or
                (output_tokens is not None and output_tokens > request["max_output_tokens"]) or
                response.finish_reason == "length"):
                failure = ModelFailure(ErrorCode.OUTPUT_LIMIT, False, ResultState.RETURNED)
            if (cfg['profile']['version'].startswith('openai-') and usage.input_tokens is not None and
                    usage.input_tokens > input_tokens):
                # Preserve actual usage, but stop if the supported tokenizer
                # bound was violated. Never repeat the already observed call.
                failure = ModelFailure(ErrorCode.INPUT_LIMIT, False, ResultState.RETURNED)
            now = self.db.clock.now()
            if not already_persisted and (now.utc_us >= inv["deadline_at_us"] or
                (inv["origin_epoch"] == self.db.epoch and now.monotonic_us >= inv["deadline_monotonic_us"])):
                failure = ModelFailure(ErrorCode.TIMEOUT, False, ResultState.UNKNOWN)
        cost = None
        if usage and all(v is not None for v in (usage.input_tokens, usage.output_tokens, usage.cached_input_tokens)) and cfg["profile"]["price"]:
            from ..budget.pricing import SyntheticPrice
            cost = SyntheticPrice(**cfg["profile"]["price"]).charge(usage.input_tokens, usage.cached_input_tokens, usage.output_tokens)
        # No retry authorization: this batch persists evidence, not automatic policy.
        actual_input = ((usage.input_tokens if usage else None)
                        if cfg['profile']['version'].startswith('openai-') else input_tokens)
        result = CallResult(attempt_id, attempt["attempt_no"], response if not failure else None,
                            failure, input_tokens, output_tokens, None, reported_usage=usage)
        return self.budget.commit_model_result(command_id, attempt_id, project_id,
            result=result.payload(), actual={"input_tokens": actual_input,
                "input_bytes": len(canonical_json(request).encode("utf-8")), "output_tokens": output_tokens,
                "output_bytes": output_bytes, "cost_nano_usd": cost},
            error_code=failure.code if failure else None, retryable=False)

    def accept(self, command_id, attempt_id, project_id, *, expected_version, reject_syntax=False):
        """Accept saved plan/report and CP atomically, or request BeginCorrection.

        Default first-batch behavior is retained. The Engine explicitly rejects
        syntax when the durable same-round correction opportunity is consumed.
        """
        with self.db.read() as conn:
            att = self.budget._attempt(conn, attempt_id, project_id)
            task_id = att["task_id"]
            frozen = json.loads(config(conn, task_id)['body_json'])
            execution = frozen.get('investigation_execution') == 'investigation-loop-v1'
            investigation_enabled = bool(frozen.get('investigation_protocol'))
            result = conn.execute("SELECT * FROM runtime_results WHERE attempt_id=?", (attempt_id,)).fetchone()
            if not result:
                raise InvalidState("MODEL_RESULT_NOT_PERSISTED")
            if not result["decision_eligible"]:
                raise InvalidState("STALE_MODEL_RESULT: accounting only")
            saved_hash = result["payload_hash"]
            call = CallResult.from_payload(json.loads(result["result_json"]))
            if investigation_enabled and not execution:
                from .decisions import strict_json
                try:
                    raw = strict_json(call.response.text) if not call.failure else None
                except DecisionError as exc:
                    raise InvalidState('INVESTIGATION_EXECUTION_NOT_ENABLED') from exc
                if type(raw) is not dict or raw.get('type') not in ('plan', 'act'):
                    raise InvalidState('INVESTIGATION_EXECUTION_NOT_ENABLED')
            has_plan = bool(conn.execute("SELECT 1 FROM plans WHERE task_id=?", (task_id,)).fetchone())
            scope = json.loads(conn.execute("SELECT input_json FROM task_inputs WHERE task_id=?", (task_id,)).fetchone()[0])["prompt"]
            tools_enabled = frozen['tools'] != 'disabled'
            diagnostic = frozen.get('diagnostic_protocol') == 'diagnostic-replay-v1'
            numbers = None
            if diagnostic and tools_enabled and not call.failure:
                from ..diagnostics.report_numbers import bound_report_numbers
                request = conn.execute('SELECT request_json FROM runtime_invocations WHERE attempt_id=?', (attempt_id,)).fetchone()
                numbers = bound_report_numbers(conn, task_id, att['context_version'], json.loads(request[0]))
        if execution:
            from ..investigation.execution_repository import InvestigationExecutionRepository
            return InvestigationExecutionRepository(self.db).accept(command_id,attempt_id,project_id,expected_version=expected_version,reject_syntax=reject_syntax)
        decision = None
        error = None
        if call.failure:
            if call.failure.result_state == ResultState.RETURNED and call.failure.retryable:
                raise InvalidState("KNOWN_ERROR_RETRY_REQUIRED: scheduling is not implemented")
            error = "MODEL_RESULT_UNKNOWN" if call.failure.result_state == ResultState.UNKNOWN else call.failure.code.value
        else:
            try:
                decision = validate_decision(call.response.text, has_plan=has_plan, scope=scope, tool_enabled=tools_enabled,
                    diagnostic=diagnostic, report_numbers=numbers)
                if investigation_enabled and decision.kind == 'report':
                    raise InvalidState('INVESTIGATION_REPORT_NOT_ENABLED')
            except DecisionError as exc:
                # Preserve the correctable distinction without spending another attempt.
                if exc.syntax and not reject_syntax:
                    raise DecisionError("FORMAT_CORRECTION_REQUIRED", syntax=True) from exc
                error = exc.code

        def operation(conn):
            task = get_task(conn, task_id, project_id)
            old = conn.execute("SELECT * FROM runtime_decisions WHERE attempt_id=?", (attempt_id,)).fetchone()
            if old:
                if old["response_hash"] != saved_hash:
                    raise Conflict("decision result changed")
                return {"decision_id": old["decision_id"], "already_applied": True}
            expect_version(task, expected_version)
            cp = load_checkpoint(conn, task_id).payload
            guard_owner(self.db, conn, task)
            if task["execution_status"] != "running":
                raise InvalidState("terminal task cannot accept decisions")
            if task["cancel_requested_at"] is not None:
                raise InvalidState("cancel intent owns advancement")
            if cp["result"]["attempt_id"] != attempt_id or cp["result"]["payload_hash"] != saved_hash or cp["round"]["state"] != "open":
                raise Conflict("stale decision candidate")
            fresh = conn.execute("SELECT * FROM runtime_results WHERE attempt_id=?", (attempt_id,)).fetchone()
            if fresh["payload_hash"] != saved_hash:
                raise Conflict("result changed during validation")
            breached = conn.execute("SELECT 1 FROM budget_balances WHERE task_id=? AND breached=1", (task_id,)).fetchone()
            failure_code = "BUDGET_EXCEEDED" if breached else error
            if not failure_code and tools_enabled and decision is not None:
                from ..tools.state import validate_batch, validate_report_refs
                try:
                    if decision.kind == 'act':
                        validate_batch(conn, task_id, decision.payload['body'])
                    elif decision.kind == 'report':
                        validate_report_refs(conn, task_id, att['context_version'], decision.payload['body'])
                        if frozen.get('diagnostic_protocol') == 'diagnostic-replay-v1':
                            from ..diagnostics.report import validate_roots
                            validate_roots(conn, task_id, att['context_version'], decision.payload['body'])
                    elif decision.kind == 'plan' and conn.execute('SELECT 1 FROM tool_batches WHERE task_id=?', (task_id,)).fetchone():
                        # Replanning completed work needs its own versioned contract;
                        # fail closed rather than silently erase action history.
                        raise DecisionError('PLAN_REVISION_NOT_SUPPORTED')
                except DecisionError as exc:
                    failure_code = exc.code
            decision_id = content_hash({"task": task_id, "round": cp["round"]["seq"], "attempt": attempt_id})
            if call.failure:
                # No decision was emitted by a transport failure. Do not fabricate one.
                conn.execute("UPDATE runtime_rounds SET state='aborted' WHERE task_id=? AND round_seq=?",
                             (task_id, cp["round"]["seq"]))
                self.tasks._terminal(conn, task, S.FAILED, O.NOT_CONCLUDED, failure_code, command_id)
                return {"status": "failed", "error_code": failure_code}
            disposition = "rejected" if failure_code else "accepted"
            conn.execute("INSERT INTO runtime_decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (decision_id, task_id, cp["round"]["seq"], attempt_id, att["context_version"],
                 fresh["result_id"], saved_hash, VALIDATOR_VERSION, disposition,
                 decision.kind if decision else None, failure_code, decision.encoded if decision else "{}"))
            conn.execute("UPDATE runtime_rounds SET state=? WHERE task_id=? AND round_seq=?",
                         ("rejected" if failure_code else "accepted", task_id, cp["round"]["seq"]))
            event(self.db, conn, task_id, "decision_rejected" if failure_code else "decision_accepted",
                  {"decision_id": decision_id, "error_code": failure_code}, attempt_id)
            if failure_code:
                if tools_enabled and decision is not None and decision.kind == 'act':
                    from ..tools.repository import tool_event
                    for index, proposed in enumerate(decision.payload['body']['actions']):
                        invocation = content_hash({'decision': decision_id, 'index': index})
                        conn.execute("INSERT INTO tool_rejections VALUES(?,?,?,?,?,'rejected',?)",
                                     (invocation, task_id, decision_id, index, proposed['tool_name'], failure_code))
                        tool_event(self.db, conn, task_id, 'tool_rejected', None,
                                   invocation_id=invocation, tool_name=proposed['tool_name'], error_code=failure_code)
                self.tasks._terminal(conn, task, S.FAILED, O.NOT_CONCLUDED, failure_code, command_id)
            elif decision.kind == "plan":
                version = conn.execute("SELECT COALESCE(MAX(plan_version),0)+1 FROM plans WHERE task_id=?", (task_id,)).fetchone()[0]
                conn.execute("INSERT INTO plans VALUES(?,?,?,?,?)", (task_id, version, decision_id, decision.encoded, 1))
                write_checkpoint(self.db, conn, task_id, command_id, "accept_plan")
            elif decision.kind == 'act':
                from ..tools.state import insert_actions
                insert_actions(conn, task_id, decision_id, decision.payload['body'])
                write_checkpoint(self.db, conn, task_id, command_id, 'accept_actions')
            else:
                version = conn.execute("SELECT COALESCE(MAX(report_version),0)+1 FROM reports WHERE task_id=?", (task_id,)).fetchone()[0]
                validation = {"validator_version": VALIDATOR_VERSION,
                              "capability": "source_checked_insufficient" if tools_enabled else "control_insufficient_only"}
                outcome = O.INSUFFICIENT_EVIDENCE
                if frozen.get('diagnostic_protocol') == 'diagnostic-replay-v1':
                    outcome = O(decision.payload['body']['outcome'])
                    validation = dict(validator_version='diagnostic-replay-v1',
                        capability='source_checked_controlled_replay',
                        limitation='Source provenance and replay structure checked; source truth and production causality are not certified.')
                conn.execute("INSERT INTO reports VALUES(?,?,?,?,?,?,?,?)",
                             (task_id, version, att["context_version"], "accepted", outcome.value,
                              decision.encoded, canonical_json(validation), content_hash(decision.payload)))
                conn.execute("UPDATE tasks SET outcome_reason=? WHERE task_id=?",
                    ('SOURCE_REPLAY_SUPPORTED' if outcome == O.ROOT_CAUSE_SUPPORTED else 'INSUFFICIENT_EVIDENCE', task_id))
                self.tasks._terminal(conn, task, S.COMPLETED, outcome, None, command_id)
            return {"decision_id": decision_id, "disposition": disposition}

        return self.db.command(command_id, "accept_runtime_decision", {"task": task_id, "attempt": attempt_id,
            "project": project_id, "version": expected_version, "result_hash": saved_hash,
            "reject_syntax": reject_syntax}, operation, control=True)

    def snapshot(self, task_id, project_id):
        """One read snapshot for the trusted Engine; no dispatch authority."""
        with self.db.read() as conn:
            task = dict(get_task(conn, task_id, project_id))
            inp = json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?', (task_id,)).fetchone()[0])
            attached = bool(conn.execute('SELECT 1 FROM runtime_configs WHERE task_id=?', (task_id,)).fetchone())
            cp = load_checkpoint(conn, task_id).payload if attached else None
            plan = conn.execute('SELECT body_json,plan_version FROM plans WHERE task_id=? ORDER BY plan_version DESC LIMIT 1', (task_id,)).fetchone()
            extra = {}
            if inp['snapshot_refs']:
                from ..tools.state import visibility
                extra['evidence'] = visibility(conn, task_id)
                if attached and json.loads(config(conn, task_id)['body_json']).get('diagnostic_protocol'):
                    source = conn.execute('SELECT manifest_json FROM snapshots WHERE snapshot_id=? AND project_id=?',
                        (inp['snapshot_refs'][0], project_id)).fetchone()
                    extra['authorized_sources'] = json.loads(source[0])['files']
                    extra['plan_version'] = plan['plan_version'] if plan else None
                extra['completed_steps'] = [r[0] for r in conn.execute('SELECT step_label FROM tool_batches b WHERE b.task_id=? '
                    "AND NOT EXISTS(SELECT 1 FROM tool_actions a WHERE a.decision_id=b.decision_id AND a.state!='completed') ORDER BY b.plan_version,b.step_label", (task_id,))]
            return dict(task=task, input=inp, checkpoint=cp, plan=json.loads(plan[0]) if plan else None, **extra)

    def invocation(self, attempt_id, project_id):
        with self.db.read() as conn:
            att = dict(self.budget._attempt(conn, attempt_id, project_id))
            inv = dict(conn.execute('SELECT * FROM runtime_invocations WHERE attempt_id=?', (attempt_id,)).fetchone())
            tokens = conn.execute('SELECT input_tokens FROM contexts WHERE task_id=? AND context_version=?',
                                 (att['task_id'], att['context_version'])).fetchone()[0]
            action = conn.execute('SELECT logical_action_id FROM steps WHERE step_id=?', (att['step_id'],)).fetchone()[0]
            return dict(attempt=att, invocation=inv, input_tokens=tokens, action=action)

    def continue_result(self, command_id, attempt_id, project_id, *, expected_version):
        """T_correction/T_retry: authorize only persisted syntax or complete 429/503.

        No model I/O. A continuation remains pending until its new attempt is
        reserved in the SAME round. Its original absolute backoff survives restart.
        """
        from .context import correction_input, restore_input
        from .storage import continuation
        with self.db.read() as conn:
            att = self.budget._attempt(conn, attempt_id, project_id)
            task_id = att['task_id']
            saved = conn.execute('SELECT * FROM runtime_results WHERE attempt_id=?', (attempt_id,)).fetchone()
            if not saved or not saved['decision_eligible']:
                raise InvalidState('no eligible result')
            call = CallResult.from_payload(json.loads(saved['result_json']))
            inv = conn.execute('SELECT * FROM runtime_invocations WHERE attempt_id=?', (attempt_id,)).fetchone()
            request = restore_input(json.loads(inv['request_json']))
            scope = json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?', (task_id,)).fetchone()[0])['prompt']
            has_plan = bool(conn.execute('SELECT 1 FROM plans WHERE task_id=?', (task_id,)).fetchone())
            execution_enabled = conn.execute('SELECT 1 FROM investigation_execution WHERE task_id=?',(task_id,)).fetchone() is not None
        kind = 'retry'
        if call.failure:
            failure = call.failure
            if not (failure.result_state == ResultState.RETURNED and failure.retryable and
                    failure.code in (ErrorCode.RATE_LIMITED, ErrorCode.UNAVAILABLE) and failure.status_code in (429, 503)):
                raise InvalidState('unsafe retry forbidden')
            reason = failure.code.value
        else:
            try:
                if execution_enabled:
                    from ..investigation.execution_contracts import InvestigationDecision
                    InvestigationDecision.loads(call.response.text)
                else:
                    validate_decision(call.response.text, has_plan=has_plan, scope=scope)
            except DecisionError as exc:
                if not exc.syntax:
                    raise InvalidState('schema correction forbidden') from exc
            else:
                raise InvalidState('valid decision cannot be corrected')
            kind, reason = 'correction', 'INVALID_DECISION'
            request = correction_input(request, call.response.text)

        def operation(conn):
            task = get_task(conn, task_id, project_id)
            old = continuation(conn, task_id, attempt_id)
            if old:
                return {'intent_id': old['intent_id'], 'kind': old['kind']}
            expect_version(task, expected_version)
            live_task(self.db, task)
            guard_owner(self.db, conn, task)
            cp = load_checkpoint(conn, task_id).payload
            if cp['runtime_phase'] != 'validate_result' or cp['result']['attempt_id'] != attempt_id:
                raise Conflict('stale continuation source')
            if conn.execute('SELECT 1 FROM budget_balances WHERE task_id=? AND breached=1', (task_id,)).fetchone():
                raise BudgetExceeded('breached actual usage')
            step = conn.execute('SELECT * FROM steps WHERE step_id=?', (att['step_id'],)).fetchone()
            if kind == 'correction' and step['format_correction_used']:
                raise InvalidState('FORMAT_CORRECTION_EXHAUSTED')
            now = self.db.clock.now().utc_us
            delay = max(200_000 * 2 ** (att['attempt_no'] - 1), call.failure.retry_after_us or 0) if call.failure else 0
            deadline = min(task['deadline_at'], request.deadline_at_us or task['deadline_at'])
            error = ('RATE_LIMITED_DEFERRED' if kind == 'retry' and (delay > 2_000_000 or now + delay >= deadline)
                     else 'MODEL_ATTEMPTS_EXHAUSTED' if att['attempt_no'] >= 3 else None)
            if error:
                event(self.db, conn, task_id, 'continuation_refused', {'error_code': error, 'cause': reason,
                    'next_eligible_at_us': now + delay}, attempt_id)
                self.tasks._terminal(conn, task, S.FAILED, O.NOT_CONCLUDED, error, command_id)
                return {'status': 'failed', 'error_code': error}
            revision = 1 if kind == 'correction' else inv['input_revision']
            intent = content_hash({'source': attempt_id, 'kind': kind})
            conn.execute('INSERT INTO runtime_continuations VALUES(?,?,?,?,?,?,?,?,?,?)',
                (intent, task_id, inv['round_seq'], attempt_id, kind, revision, canonical_json(request.payload()),
                 content_hash(request.payload()), now + delay, reason))
            conn.execute("UPDATE steps SET status='pending',next_eligible_at=?,format_correction_used=? WHERE step_id=?",
                (now + delay, 1 if kind == 'correction' else step['format_correction_used'], att['step_id']))
            if kind == 'correction':
                decision_id = content_hash({'task': task_id, 'round': inv['round_seq'], 'attempt': attempt_id})
                conn.execute('INSERT INTO runtime_decisions VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                    (decision_id, task_id, inv['round_seq'], attempt_id, att['context_version'], saved['result_id'],
                     saved['payload_hash'], VALIDATOR_VERSION, 'syntax_rejected', None, reason, '{}'))
                conn.execute('UPDATE runtime_rounds SET input_revision=1 WHERE task_id=? AND round_seq=?', (task_id, inv['round_seq']))
            write_checkpoint(self.db, conn, task_id, command_id, 'begin_' + kind)
            event(self.db, conn, task_id, 'begin_' + kind, {'intent_id': intent, 'next_eligible_at_us': now + delay}, attempt_id)
            return {'intent_id': intent, 'kind': kind}
        return self.db.command(command_id, 'continue_runtime_result', {'attempt': attempt_id, 'project': project_id,
            'version': expected_version, 'kind': kind}, operation, control=True)

    def prepare_continuation(self, command_id, task_id, project_id, *, expected_version, invocation_id, profile, counter):
        from .context import restore_input
        from .storage import continuation
        identifier(invocation_id, 'invocation id')
        with self.db.read() as conn:
            task = get_task(conn, task_id, project_id)
            cp = load_checkpoint(conn, task_id).payload
            cfg = json.loads(config(conn, task_id)['body_json'])
            if cfg['profile'] != asdict(profile) or cfg['counter_fingerprint'] != counter.fingerprint:
                raise Conflict('frozen config changed')
            old = conn.execute('SELECT i.*,a.attempt_no,a.step_id FROM runtime_invocations i JOIN attempts a USING(attempt_id) '
                               'WHERE i.invocation_id=? AND i.task_id=?', (invocation_id, task_id)).fetchone()
            if old:
                previous = conn.execute('SELECT attempt_id FROM attempts WHERE step_id=? AND attempt_no=?',
                                       (old['step_id'], old['attempt_no'] - 1)).fetchone()
                intent = continuation(conn, task_id, previous[0]) if previous else None
            else:
                if cp['runtime_phase'] not in ('wait_retry', 'need_correction'):
                    raise InvalidState('no pending continuation')
                rnd = conn.execute('SELECT * FROM runtime_rounds WHERE task_id=? AND round_seq=?', (task_id, cp['round']['seq'])).fetchone()
                intent = continuation(conn, task_id, rnd['candidate_attempt_id'])
            if not intent:
                raise InvalidState('no pending continuation')
            model_input = restore_input(json.loads(intent['request_json']))
            revision, intent_id = intent['input_revision'], intent['intent_id']
            action = f"round:{intent['round_seq']}"
            deadline = old['deadline_at_us'] if old else min(task['deadline_at'], self.db.clock.now().utc_us + profile.timeout_us,
                                                            model_input.deadline_at_us or task['deadline_at'])
        from ..models.contracts import request_input_tokens
        tokens = request_input_tokens(model_input, profile, counter)
        identity = content_hash({'task': task_id, 'project': project_id, 'action': action, 'input': model_input.payload(),
                                 'profile': asdict(profile), 'counter': counter.fingerprint})
        price = profile.price
        return self.budget.reserve(command_id, task_id, project_id, expected_version=expected_version,
            logical_action_id=action, request_hash=identity, reservation=Reservation(tokens,
                len(canonical_json(model_input.payload()).encode()), model_input.max_output_tokens,
                model_input.max_output_bytes, price.upper_bound(tokens, model_input.max_output_tokens) if price else None,
                price.version if price else None), runtime_request=dict(invocation_id=invocation_id,
                model_input=model_input.payload(), counter_fingerprint=counter.fingerprint, input_revision=revision,
                deadline_at_us=deadline, intent_id=intent_id))

    def stop(self, command_id, task_id, project_id, *, error_code):
        """Control transaction: cancel > elapsed deadline > explicit failure.

        Only proved-reserved attempts release usage; in-flight ones keep reserves.
        The Engine joins all local handles before later issuing cleanup proof.
        """
        def operation(conn):
            task = get_task(conn, task_id, project_id)
            if task['execution_status'] not in ('queued', 'running'):
                return {'status': task['execution_status']}
            attached = conn.execute('SELECT 1 FROM runtime_configs WHERE task_id=?', (task_id,)).fetchone()
            if attached:
                load_checkpoint(conn, task_id)
            cfg = config(conn, task_id) if attached else None
            expired = self.db.clock.now().utc_us >= task['deadline_at'] or (
                cfg is not None and cfg['anchor_epoch'] == self.db.epoch and
                self.db.clock.now().monotonic_us >= cfg['task_end_monotonic_us'])
            target = S.CANCELLED if task['cancel_requested_at'] is not None else S.TIMED_OUT if expired else S.FAILED
            for att in conn.execute("SELECT * FROM attempts WHERE task_id=? AND dispatch_state='reserved'", (task_id,)).fetchall():
                for r in conn.execute('SELECT * FROM attempt_resources WHERE attempt_id=?', (att['attempt_id'],)).fetchall():
                    if r['state'] != 'reserved':
                        continue
                    self.budget._entry(conn, command_id, task_id, att['attempt_id'], r['resource'], 'release', 'release',
                        -(r['reserved_amount'] or 0), 0, 'proved_not_sent', r['price_version'], {'not_sent': True})
                    conn.execute("UPDATE attempt_resources SET actual_amount=0,state='released',revision=revision+1 WHERE attempt_id=? AND resource=?",
                                 (att['attempt_id'], r['resource']))
                conn.execute("UPDATE attempts SET dispatch_state='not_sent',completion_state='not_sent',finished_at=? WHERE attempt_id=?",
                             (self.db.clock.now().utc_us, att['attempt_id']))
            for att in conn.execute("SELECT attempt_id FROM attempts WHERE task_id=? AND dispatch_state='intent' AND completion_state='pending'", (task_id,)).fetchall():
                conn.execute("UPDATE attempts SET dispatch_state='unknown',completion_state='interrupted' WHERE attempt_id=?", (att[0],))
                conn.execute("UPDATE attempt_resources SET state='unknown' WHERE attempt_id=? AND state='reserved'", (att[0],))
                event(self.db, conn, task_id, 'attempt_interrupted', {'cause': 'control_terminalization'}, att[0])
            self.tasks._terminal(conn, task, target, O.NOT_CONCLUDED,
                                 error_code if target == S.FAILED else None, command_id)
            return {'status': target}
        return self.db.command(command_id, 'stop_runtime', {'task': task_id, 'project': project_id, 'error': error_code},
                               operation, control=True)

    def recovery_view(self, task_id, project_id):
        """Read-only recovery classification. Never creates a model attempt."""
        with self.db.read() as conn:
            task = get_task(conn, task_id, project_id)
            cp = load_checkpoint(conn, task_id).payload
            if task["execution_status"] not in ("queued", "running"):
                return {"action": "terminal", "status": task["execution_status"], "checkpoint": cp}
            if task["cancel_requested_at"] is not None:
                return {"action": "cancel", "checkpoint": cp}
            if self.db.clock.now().utc_us >= task["deadline_at"]:
                return {"action": "timeout", "checkpoint": cp}
            cfg = config(conn, task_id)
            if cfg["anchor_epoch"] == self.db.epoch:
                time_guard(self.db, task, cfg)
            elif self.db.clock.now().utc_us < task["last_seen_utc"] - 2_000_000:
                raise InvalidState("CLOCK_UNTRUSTED")
            if cp["runtime_phase"] == "await_model":
                att = self.budget._attempt(conn, cp["call"]["attempt_id"], project_id)
                if att["dispatch_state"] == "reserved":
                    expired = self.db.clock.now().utc_us >= cp['call']['deadline_at_us'] or (
                        cp['call']['origin_epoch'] == self.db.epoch and
                        self.db.clock.now().monotonic_us >= cp['call']['deadline_monotonic_us'])
                    action = "fail_unsent_deadline" if expired else "resume_reserved"
                else:
                    action = "fail_unsent" if att["dispatch_state"] == "not_sent" else "fail_unknown"
                return {"action": action, "checkpoint": cp}
            if cp["result"]["state"] == "unknown":
                return {"action": "fail_unknown", "checkpoint": cp}
            return {"action": cp["next_operation"], "checkpoint": cp}

    def recover_owner(self, command_id, task_id, project_id, *, expected_version):
        """Explicit single-instance ownership recovery; does not run the next action."""
        def operation(conn):
            task = get_task(conn, task_id, project_id)
            expect_version(task, expected_version)
            load_checkpoint(conn, task_id)
            cfg = config(conn, task_id)
            now = self.db.clock.now()
            if task["execution_status"] != "running" or now.utc_us < task["last_seen_utc"] - 2_000_000:
                raise InvalidState("owner recovery not permitted")
            if task["cancel_requested_at"] is not None or now.utc_us >= task["deadline_at"]:
                raise InvalidState("control terminalization required before owner recovery")
            if cfg["anchor_epoch"] == self.db.epoch:
                guard_owner(self.db, conn, task)
                return {"task_id": task_id, "recovered": False}
            conn.execute("UPDATE execution_slots SET executor_epoch=?,slot_version=slot_version+1 WHERE owner_task_id=? AND state='active'",
                         (self.db.epoch, task_id))
            conn.execute("UPDATE runtime_configs SET anchor_epoch=?,anchor_utc_us=?,anchor_monotonic_us=?,task_end_monotonic_us=? WHERE task_id=?",
                         (self.db.epoch, now.utc_us, now.monotonic_us, now.monotonic_us + task["deadline_at"] - now.utc_us, task_id))
            write_checkpoint(self.db, conn, task_id, command_id, "runtime_recovered")
            event(self.db, conn, task_id, "runtime_recovered")
            return {"task_id": task_id, "recovered": True}
        return self.db.command(command_id, "recover_runtime_owner", {"task": task_id, "project": project_id,
            "version": expected_version}, operation, control=True)

    def fail_unknown(self, command_id, task_id, project_id, *, expected_version):
        """Atomic unknown closure after old local operation is known to be gone.

        The trusted owner/lifecycle caller must stop/join its local operation first.
        This method performs no dispatch and never releases reserved resources.
        """
        def operation(conn):
            task = get_task(conn, task_id, project_id)
            expect_version(task, expected_version)
            cp = load_checkpoint(conn, task_id).payload
            if task["execution_status"] not in ("queued", "running"):
                return {"status": task["execution_status"]}
            attempt_id = cp["call"]["attempt_id"]
            if not attempt_id:
                raise InvalidState("no possibly sent attempt")
            attempt = self.budget._attempt(conn, attempt_id, project_id)
            if attempt["dispatch_state"] not in ("intent", "unknown"):
                raise InvalidState("reserved attempt is not unknown")
            result = conn.execute("SELECT result_state,decision_eligible FROM runtime_results WHERE attempt_id=?", (attempt_id,)).fetchone()
            if result and result[0] != "unknown" and result[1]:
                raise InvalidState("persisted returned result requires local validation")
            conn.execute("UPDATE attempts SET dispatch_state='unknown',completion_state='interrupted',finished_at=? WHERE attempt_id=?",
                         (self.db.clock.now().utc_us, attempt_id))
            conn.execute("UPDATE attempt_resources SET state='unknown' WHERE attempt_id=? AND state='reserved'", (attempt_id,))
            status = S.CANCELLED if task["cancel_requested_at"] is not None else (
                S.TIMED_OUT if self.db.clock.now().utc_us >= task["deadline_at"] else S.FAILED)
            event(self.db, conn, task_id, "attempt_interrupted", {"cause": "recovery_unknown"}, attempt_id)
            self.tasks._terminal(conn, task, status, O.NOT_CONCLUDED,
                "MODEL_RESULT_UNKNOWN" if status == S.FAILED else None, command_id)
            return {"status": status}
        return self.db.command(command_id, "fail_unknown_runtime", {"task": task_id, "project": project_id,
            "version": expected_version}, operation, control=True)
