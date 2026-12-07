"""CP-v1 immutable serialization and strict structural/cross-field validation."""
from dataclasses import dataclass
import json
import re

from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, integer, identifier
from .decisions import strict_json, fields, DecisionError


class CheckpointError(InvalidInput):
    code = "RECOVERY_STATE_INVALID"


class CheckpointVersionError(CheckpointError):
    code = "RUNTIME_STATE_INCOMPATIBLE"


SHAPE = {
    "owner": "epoch slot_id slot_version",
    "time": "accepted_at_us deadline_at_us last_seen_utc_us anchor_epoch anchor_utc_us anchor_monotonic_us task_end_monotonic_us",
    "control": "cancel_seq_at_commit",
    "round": "seq id step_id logical_action_id allocated_slots completed_decisions state format_correction_used",
    "input": "revision context_version request_hash context_hash correction_source_attempt_id correction_intent_ref",
    "call": "invocation_id attempt_id attempt_no dispatch_state completion_state started_at_us deadline_at_us origin_epoch deadline_monotonic_us",
    "result": "attempt_id payload_hash state",
    "decision": "id disposition source_attempt_id validator_version",
    "plan": "version source_decision_id",
    "retry": "source_attempt_id next_eligible_at_us reason input_revision",
    "report": "proposal_ref accepted_ref source_context_version validation_ref",
    "terminal": "execution_status investigation_outcome error_code outcome_reason",
    "actions": "decision_id next_index pending_ids",
}
TOP = "schema_version runtime_protocol_version task_id project_id config_ref config_hash revision previous_revision task_version_at_commit origin_command_id origin_operation runtime_phase next_operation"
PHASES = {"need_plan": "prepare_attempt", "need_decision": "prepare_attempt consume_decision",
          "await_model": "resume_reserved", "validate_result": "validate_result",
          "wait_retry": "wait_retry", "need_correction": "prepare_correction",
          "finalize": "finalize", "terminal": "none"}


def empty_groups():
    value = {key: dict.fromkeys(names.split()) for key, names in SHAPE.items()}
    value["actions"]["pending_ids"] = []
    return value


def _all_or_none(group, keys=None):
    values = [group[k] for k in (keys.split() if keys else group)]
    if any(v is None for v in values) and not all(v is None for v in values):
        raise CheckpointError("incomplete checkpoint reference")


def _number(value, minimum=0):
    integer(value, "checkpoint integer", minimum=minimum)


def _hash(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise CheckpointError("invalid checkpoint hash")


@dataclass(frozen=True, init=False)
class Checkpoint:
    _encoded: str

    def __init__(self, payload):
        try:
            # Defensive canonical copy, no mutable references escape this value.
            encoded = canonical_json(payload)
            if len(encoded.encode("utf-8")) > 16384:
                raise CheckpointError("checkpoint exceeds 16 KiB")
            obj = json.loads(encoded)
            fields(obj, TOP + " " + " ".join(SHAPE))
            for key in ("schema_version", "runtime_protocol_version"):
                if type(obj[key]) is not int or obj[key] != 1:
                    raise CheckpointVersionError("unsupported checkpoint protocol")
            for name, names in SHAPE.items():
                fields(obj[name], names)
            for key in ("task_id", "project_id", "config_ref", "origin_command_id", "origin_operation"):
                identifier(obj[key], key)
            _hash(obj["config_hash"])
            _number(obj["revision"], 1)
            _number(obj["previous_revision"])
            _number(obj["task_version_at_commit"], 1)
            if obj["previous_revision"] != obj["revision"] - 1:
                raise CheckpointError("checkpoint chain is not contiguous")
            phase = obj["runtime_phase"]
            if phase not in PHASES or obj["next_operation"] not in PHASES[phase].split():
                raise CheckpointError("invalid phase/operation")
            for group in ("owner", "result", "decision", "plan", "retry", "call"):
                _all_or_none(obj[group])
            owner, clock, rnd, inp, call = (obj[k] for k in ("owner", "time", "round", "input", "call"))
            if owner["epoch"] is not None:
                identifier(owner["epoch"], "epoch")
                _number(owner["slot_id"])
                _number(owner["slot_version"])
                if owner["slot_id"] not in (0, 1):
                    raise CheckpointError("invalid slot")
            for key, value in clock.items():
                identifier(value, key) if key == "anchor_epoch" else _number(value)
            if clock["deadline_at_us"] <= clock["accepted_at_us"]:
                raise CheckpointError("invalid task deadline")
            if clock["task_end_monotonic_us"] - clock["anchor_monotonic_us"] != clock["deadline_at_us"] - clock["anchor_utc_us"]:
                raise CheckpointError("invalid time anchor")
            if obj["control"]["cancel_seq_at_commit"] is not None:
                _number(obj["control"]["cancel_seq_at_commit"], 1)
            _all_or_none(rnd, "seq id step_id logical_action_id state")
            _number(rnd["allocated_slots"])
            _number(rnd["completed_decisions"])
            if not 0 <= rnd["completed_decisions"] <= rnd["allocated_slots"] <= 8:
                raise CheckpointError("invalid round counters")
            if type(rnd["format_correction_used"]) is not int or rnd["format_correction_used"] not in (0, 1):
                raise CheckpointError("invalid correction count")
            if rnd["seq"] is not None:
                _number(rnd["seq"], 1)
                if rnd["seq"] > rnd["allocated_slots"] or rnd["state"] not in ("open", "accepted", "rejected", "aborted"):
                    raise CheckpointError("invalid current round")
                for key in ("id", "step_id", "logical_action_id"):
                    identifier(rnd[key], key)
            elif rnd["allocated_slots"] or rnd["format_correction_used"]:
                raise CheckpointError("missing current round")
            if inp["revision"] is None:
                if any(v is not None for v in inp.values()):
                    raise CheckpointError("partial input")
            else:
                if type(inp["revision"]) is not int or inp["revision"] not in (0, 1):
                    raise CheckpointError("invalid input revision")
                _hash(inp["request_hash"])
                _hash(inp["context_hash"])
                if inp["context_version"] is not None:
                    _number(inp["context_version"], 1)
                if inp["revision"] == 1:
                    identifier(inp["correction_source_attempt_id"], "correction source")
                    identifier(inp["correction_intent_ref"], "correction intent")
                    if rnd["format_correction_used"] != 1:
                        raise CheckpointError("missing correction flag")
                elif inp["correction_source_attempt_id"] is not None or inp["correction_intent_ref"] is not None or rnd["format_correction_used"]:
                    raise CheckpointError("unexpected correction reference")
            if call["attempt_id"] is not None:
                for key in ("invocation_id", "attempt_id", "origin_epoch"):
                    identifier(call[key], key)
                for key in ("attempt_no", "started_at_us", "deadline_at_us", "deadline_monotonic_us"):
                    _number(call[key], 1 if key == "attempt_no" else 0)
                if (call["attempt_no"] > 3 or inp["context_version"] is None or rnd["seq"] is None or
                    call["dispatch_state"] not in ("reserved", "intent", "unknown", "not_sent") or
                    call["completion_state"] not in ("pending", "returned", "interrupted", "not_sent") or
                    not call["started_at_us"] < call["deadline_at_us"] <= clock["deadline_at_us"]):
                    raise CheckpointError("invalid attempt reference")
            if obj["result"]["attempt_id"] is not None:
                identifier(obj["result"]["attempt_id"], "result attempt")
                _hash(obj["result"]["payload_hash"])
                if obj["result"]["state"] not in ("returned", "unknown"):
                    raise CheckpointError("invalid result state")
            if obj["decision"]["id"] is not None:
                for key, value in obj["decision"].items():
                    identifier(value, key)
                if obj["decision"]["disposition"] not in ("accepted", "syntax_rejected", "rejected", "stale"):
                    raise CheckpointError("invalid disposition")
            if obj["plan"]["version"] is not None:
                _number(obj["plan"]["version"], 1)
                identifier(obj["plan"]["source_decision_id"], "plan source")
            retry = obj["retry"]
            if retry["source_attempt_id"] is not None:
                identifier(retry["source_attempt_id"], "retry source")
                identifier(retry["reason"], "retry reason")
                _number(retry["next_eligible_at_us"])
                if type(retry["input_revision"]) is not int or retry["input_revision"] not in (0, 1):
                    raise CheckpointError("invalid retry revision")
            report, terminal = obj["report"], obj["terminal"]
            for key, value in report.items():
                if value is not None:
                    _number(value, 1) if key == "source_context_version" else identifier(value, key)
            if any(v is not None for v in report.values()) and any(report[k] is None for k in ("proposal_ref", "source_context_version", "validation_ref")):
                raise CheckpointError("partial report")
            if phase == "terminal":
                status, outcome = terminal["execution_status"], terminal["investigation_outcome"]
                if status not in ("completed", "failed", "cancelled", "timed_out"):
                    raise CheckpointError("invalid terminal status")
                if status == "completed":
                    if outcome != "insufficient_evidence" or terminal["error_code"] is not None or terminal["outcome_reason"] != "INSUFFICIENT_EVIDENCE" or report["accepted_ref"] is None:
                        raise CheckpointError("invalid completed report")
                elif outcome != "not_concluded" or (status == "failed" and not terminal["error_code"]):
                    raise CheckpointError("invalid failure outcome")
                for key in ("error_code", "outcome_reason"):
                    if terminal[key] is not None:
                        identifier(terminal[key], key)
            elif any(v is not None for v in terminal.values()) or owner["epoch"] is None:
                raise CheckpointError("invalid nonterminal control state")
            if obj["actions"] != {"decision_id": None, "next_index": None, "pending_ids": []}:
                raise CheckpointError("tool capability disabled")
            if phase == "await_model" and call["attempt_id"] is None:
                raise CheckpointError("missing active attempt")
            if phase == "validate_result" and obj["result"]["attempt_id"] is None:
                raise CheckpointError("missing result")
            if phase == "wait_retry" and retry["source_attempt_id"] is None:
                raise CheckpointError("missing retry")
            if phase == "need_correction" and inp["revision"] != 1:
                raise CheckpointError("missing correction")
            if phase == "finalize" and report["proposal_ref"] is None:
                raise CheckpointError("missing proposal")
            if phase == "need_plan" and (rnd["seq"] is not None or obj["plan"]["version"] is not None):
                raise CheckpointError("initial phase has previous decisions")
            if phase == "need_decision" and (obj["plan"]["version"] is None or
                    obj["decision"]["disposition"] != "accepted" or rnd["state"] != "accepted"):
                raise CheckpointError("next decision requires accepted plan")
            if phase == "validate_result" and (obj["result"]["attempt_id"] != call["attempt_id"] or rnd["state"] != "open"):
                raise CheckpointError("result does not belong to open candidate")
            if phase != "terminal" and report["accepted_ref"] is not None:
                raise CheckpointError("accepted final report requires terminal state")
            object.__setattr__(self, "_encoded", encoded)
        except CheckpointError:
            raise
        except (InvalidInput, TypeError, KeyError, ValueError) as exc:
            raise CheckpointError("invalid CP-v1") from exc

    @classmethod
    def loads(cls, text):
        try:
            return cls(strict_json(text, max_bytes=16384, max_depth=4, max_nodes=512))
        except DecisionError as exc:
            raise CheckpointError("invalid checkpoint JSON") from exc

    def dumps(self):
        return self._encoded

    @property
    def payload(self):
        return json.loads(self._encoded)
