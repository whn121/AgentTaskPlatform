import json
import unittest

from agent_task_platform.runtime.decisions import DecisionError, validate_decision
from runtime_support import PLAN, REPORT, SCOPE


class DecisionTests(unittest.TestCase):
    def test_valid_plan_and_report_are_immutable(self):
        decision = validate_decision(PLAN)
        self.assertEqual(decision.kind, "plan")
        changed = decision.payload
        changed["type"] = "report"
        self.assertEqual(decision.kind, "plan")
        self.assertEqual(validate_decision(REPORT, has_plan=True, scope=SCOPE).kind, "report")

    def test_strict_json_matrix(self):
        cases = ['[]', 'null', '{"x":1,"x":2}', '{"x":NaN}', '{"x":Infinity}',
                 '{"x":1e999}', '"\\ud800"', '{"x":"\\u0000"}', '[[[[[[[[[0]]]]]]]]]',
                 json.dumps([0] * 513), '{"schema_version":true,"type":"plan","body":{}}',
                 PLAN + PLAN, '```json\n' + PLAN + '\n```', 'x' * 8193]
        for case in cases:
            with self.subTest(case=case[:50]), self.assertRaises(DecisionError):
                validate_decision(case)

    def test_only_json_syntax_is_correctable(self):
        for text, expected in (("{", True), ("[]", False), ('{"x":1,"x":2}', False), ('{"x":NaN}', False)):
            with self.subTest(text=text), self.assertRaises(DecisionError) as caught:
                validate_decision(text)
            self.assertEqual(caught.exception.syntax, expected)

    def test_plan_schema_dependency_and_types(self):
        original = json.loads(PLAN)
        mutations = [lambda p: p.update(project_id="injected"),
                     lambda p: p.update(schema_version=True),
                     lambda p: p["body"]["steps"][0].update(depends_on=["inspect"]),
                     lambda p: p["body"]["steps"][0].update(depends_on=["missing"]),
                     lambda p: p["body"]["steps"][0].update(depends_on=[{}]),
                     lambda p: p["body"]["steps"][0].update(objective="x" * 257),
                     lambda p: p["body"].update(steps=[]),
                     lambda p: p["body"]["steps"].append(p["body"]["steps"][0].copy())]
        for mutation in mutations:
            obj = json.loads(json.dumps(original))
            mutation(obj)
            with self.subTest(obj=obj), self.assertRaises(DecisionError):
                validate_decision(json.dumps(obj))

    def test_tools_never_execute(self):
        for tool, code in (("read_file", "CAPABILITY_NOT_ENABLED"), ("shell", "UNKNOWN_TOOL")):
            obj = {"schema_version": 1, "type": "act", "body": {"plan_version": 1,
                "step_label": "inspect", "actions": [{"tool_name": tool, "args": {"path": "x"}}]}}
            with self.assertRaises(DecisionError) as caught:
                validate_decision(json.dumps(obj), has_plan=True)
            self.assertEqual(caught.exception.code, code)

    def test_report_rejects_scope_root_cause_and_fabricated_facts(self):
        for field, value in (("outcome", "root_cause_supported"), ("observed_facts", [{"text": "guessed"}]),
                             ("hypotheses", [{"text": "guessed"}]), ("scope", "another project"),
                             ("missing_evidence", []), ("limitations", [])):
            obj = json.loads(REPORT)
            obj["body"][field] = value
            with self.subTest(field=field), self.assertRaises(DecisionError):
                validate_decision(json.dumps(obj), has_plan=True, scope=SCOPE)
        with self.assertRaises(DecisionError):
            validate_decision(REPORT)
