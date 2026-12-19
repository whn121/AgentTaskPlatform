"""Bounded, strict decision protocol. Validation never executes model text."""
from dataclasses import dataclass
import json
import re

from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, integer, MAX_RUNTIME_SCOPE_BYTES


class DecisionError(InvalidInput):
    def __init__(self, code="INVALID_DECISION", *, syntax=False):
        self.code = code
        self.syntax = syntax
        super().__init__(code)  # Never include model/provider text in exceptions.


def strict_json(text, *, max_bytes=8192, max_depth=8, max_nodes=512):
    if not isinstance(text, str):
        raise DecisionError()
    try:
        if len(text.encode("utf-8")) > max_bytes or "\x00" in text:
            raise DecisionError()
        # Check nesting before json.loads to bound parser recursion, respecting strings.
        depth = 0
        quoted = escaped = False
        for char in text:
            if quoted:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == '"':
                    quoted = False
            elif char == '"':
                quoted = True
            elif char in "[{":
                depth += 1
                if depth > max_depth:
                    raise DecisionError()
            elif char in "]}":
                depth -= 1

        def pairs(items):
            obj = {}
            for key, value in items:
                if key in obj:
                    raise DecisionError()
                obj[key] = value
            return obj

        def nonfinite(_):
            raise DecisionError()

        value = json.loads(text, object_pairs_hook=pairs, parse_constant=nonfinite)
        stack = [value]
        count = 0
        while stack:
            node = stack.pop()
            count += 1
            if count > max_nodes:
                raise DecisionError()
            if isinstance(node, str):
                node.encode("utf-8")
                if "\x00" in node:
                    raise DecisionError()
            elif isinstance(node, dict):
                stack.extend(node.keys())
                stack.extend(node.values())
            elif isinstance(node, list):
                stack.extend(node)
            elif isinstance(node, float):
                # Protocol has no float fields; reject overflow (1e999) too.
                raise DecisionError()
        return value
    except json.JSONDecodeError as exc:
        raise DecisionError(syntax=True) from exc
    except (UnicodeError, RecursionError, ValueError) as exc:
        raise DecisionError() from exc


def fields(obj, names):
    if type(obj) is not dict or set(obj) != set(names.split()):
        raise DecisionError()


def text_field(value, limit=512):
    if not isinstance(value, str) or not value.strip():
        raise DecisionError()
    try:
        if len(value.encode("utf-8")) > limit or "\x00" in value:
            raise DecisionError()
    except UnicodeError as exc:
        raise DecisionError() from exc


def array(value, *, minimum=0, maximum=8):
    if type(value) is not list or not minimum <= len(value) <= maximum:
        raise DecisionError()


TOOLS = frozenset(("query_logs", "read_file", "search_code", "read_diff", "read_experiment",
                   "validate_config", "retrieve_knowledge", "query_memory", "read_config"))


@dataclass(frozen=True)
class Decision:
    """Immutable canonical payload; callers cannot mutate a validated decision."""
    encoded: str

    @property
    def payload(self):
        return json.loads(self.encoded)

    @property
    def kind(self):
        return self.payload["type"]


def validate_decision(text, *, has_plan=False, scope=None, tool_enabled=False, diagnostic=False, report_numbers=None):
    obj = strict_json(text)
    fields(obj, "schema_version type body")
    if type(obj["schema_version"]) is not int or obj["schema_version"] != 1:
        raise DecisionError()
    kind, body = obj["type"], obj["body"]
    if kind not in ("plan", "act", "report") or (not has_plan and kind != "plan"):
        raise DecisionError()
    if report_numbers is not None and kind != 'report':
        raise DecisionError()
    if kind == "plan":
        fields(body, "goal steps")
        text_field(body["goal"])
        array(body["steps"], minimum=1)
        labels = {}
        for step in body["steps"]:
            fields(step, "label objective depends_on proposed_tools done_when")
            label = step["label"]
            if not isinstance(label, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", label) or label in labels:
                raise DecisionError()
            labels[label] = step
            text_field(step["objective"], 256)
            text_field(step["done_when"], 256)
            array(step["depends_on"], maximum=7)
            array(step["proposed_tools"], maximum=3)
            for values in (step["depends_on"], step["proposed_tools"]):
                if not all(isinstance(v, str) for v in values) or len(set(values)) != len(values):
                    raise DecisionError()
            from ..tools.contracts import REGISTRY
            if any(tool not in TOOLS | (set(REGISTRY.diagnostic_names) if diagnostic else set()) for tool in step["proposed_tools"]):
                raise DecisionError("UNKNOWN_TOOL")
        done, visiting = set(), set()

        def visit(label):
            if label not in labels or label in visiting:
                raise DecisionError()
            if label in done:
                return
            visiting.add(label)
            for dep in labels[label]["depends_on"]:
                visit(dep)
            visiting.remove(label)
            done.add(label)
        for label in labels:
            visit(label)
    elif kind == "act":
        fields(body, "plan_version step_label actions")
        if type(body["plan_version"]) is not int or body["plan_version"] < 1:
            raise DecisionError()
        text_field(body["step_label"], 32)
        array(body["actions"], minimum=1, maximum=3)
        for action in body["actions"]:
            fields(action, "tool_name args")
            if not isinstance(action["tool_name"], str) or type(action["args"]) is not dict:
                raise DecisionError()
            from ..tools.contracts import REGISTRY
            if action["tool_name"] not in TOOLS | (set(REGISTRY.diagnostic_names) if diagnostic else set()):
                raise DecisionError("UNKNOWN_TOOL")
        # No tool schemas/executors are enabled in this slice. Reject the entire batch.
        if not tool_enabled:
            raise DecisionError("CAPABILITY_NOT_ENABLED")
        from ..tools.contracts import REGISTRY, ToolError
        for action in body['actions']:
            if action['tool_name'] not in REGISTRY.names + (REGISTRY.diagnostic_names if diagnostic else ()):
                raise DecisionError('CAPABILITY_NOT_ENABLED')
            try:
                REGISTRY.validate(action['tool_name'], action['args'])
            except ToolError as exc:
                raise DecisionError(exc.code) from exc
    else:
        fields(body, "scope outcome observed_facts hypotheses supported_root_causes missing_evidence recommendations limitations")
        text_field(body["scope"], MAX_RUNTIME_SCOPE_BYTES)
        if scope is not None and body["scope"] != scope:
            raise DecisionError("REPORT_VALIDATION_FAILED")
        if body["outcome"] not in ("insufficient_evidence", "root_cause_supported"):
            raise DecisionError()
        for key in ("observed_facts", "hypotheses", "supported_root_causes", "recommendations"):
            array(body[key])
        if ((not diagnostic and (body["outcome"] == "root_cause_supported" or body['supported_root_causes'])) or (not tool_enabled and any(body[k] for k in
                ("observed_facts", "hypotheses")))):
            raise DecisionError("EVIDENCE_CAPABILITY_UNAVAILABLE")
        if tool_enabled:
            def refs(values, required=False, *, exact_fact=False):
                array(values, minimum=1 if required else 0, maximum=1 if exact_fact else 8)
                if not all(isinstance(v, str) for v in values):
                    raise DecisionError('REPORT_VALIDATION_FAILED')
                if len(set(values)) != len(values):
                    raise DecisionError('REPORT_VALIDATION_FAILED')
                excerpt = None
                if report_numbers is not None:
                    try:
                        cited = [report_numbers[number] for number in values]
                    except KeyError:
                        raise DecisionError('REPORT_VALIDATION_FAILED') from None
                    values[:] = [item['evidence_id'] for item in cited]
                    if exact_fact:
                        excerpt = cited[0]['content'].strip()  # Existing replay gate's excerpt representation.
                for ref in values:
                    if not isinstance(ref, str) or not re.fullmatch('[0-9a-f]{64}', ref):
                        raise DecisionError('REPORT_VALIDATION_FAILED')
                return excerpt
            claim_ids = set()
            if diagnostic:
                if (body['outcome'] == 'root_cause_supported') != bool(body['supported_root_causes']):
                    raise DecisionError('CAUSAL_VERIFICATION_REQUIRED')
                for root in body['supported_root_causes']:
                    fields(root, 'cause_id support_refs counter_refs verification_refs confidence')
                    text_field(root['cause_id'], 128)
                    refs(root['support_refs'], True)
                    refs(root['counter_refs'])
                    refs(root['verification_refs'], True)
                    if root['confidence'] != 'supported_by_source_replay':
                        raise DecisionError('CAUSAL_VERIFICATION_REQUIRED')
            for fact in body['observed_facts']:
                numbered = report_numbers is not None
                fields(fact, 'claim_id evidence_refs' if numbered else 'claim_id text evidence_refs')
                text_field(fact['claim_id'], 32)
                if fact['claim_id'] in claim_ids:
                    raise DecisionError()
                claim_ids.add(fact['claim_id'])
                if numbered:
                    fact['text'] = refs(fact['evidence_refs'], True, exact_fact=True)
                    text_field(fact['text'])
                else:
                    text_field(fact['text'])
                    refs(fact['evidence_refs'], True)
            if report_numbers is not None and body['outcome'] == 'insufficient_evidence':
                checks = {item['evidence_id']: item.get('replay_check') for item in report_numbers.values()}
                if 'failed' in checks.values() and 'passed' not in checks.values():
                    if not any(checks[ref] == 'failed' for fact in body['observed_facts']
                               for ref in fact['evidence_refs']):
                        raise DecisionError('REPORT_VALIDATION_FAILED')
            for hypothesis in body['hypotheses']:
                fields(hypothesis, 'text support_refs counter_refs missing')
                text_field(hypothesis['text'])
                refs(hypothesis['support_refs'])
                refs(hypothesis['counter_refs'])
                array(hypothesis['missing'], minimum=1)
                for missing in hypothesis['missing']:
                    text_field(missing)
        for key in ("missing_evidence", "limitations"):
            array(body[key], minimum=1)
            for value in body[key]:
                text_field(value)
        for recommendation in body["recommendations"]:
            fields(recommendation, "change validation rollback execution_status")
            for key in ("change", "validation", "rollback"):
                text_field(recommendation[key])
            if recommendation["execution_status"] != "not_executed":
                raise DecisionError()
    return Decision(canonical_json(obj))
