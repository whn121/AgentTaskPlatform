"""Loopback collection and diagnostic gates. No model provider."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from uuid import uuid4

import test_review_fixes as review
from agent_task_platform.diagnostics.report import validate_roots
from agent_task_platform.domain.types import canonical_json, content_hash
from agent_task_platform.runtime.decisions import DecisionError, validate_decision
from agent_task_platform.tools.context import diagnostic_views, numbered_views
from agent_task_platform.tools.observations import evidence_payload, read_observation
from agent_task_platform.tools.snapshots import digest
from scripts import check_local_replay as replay


class LocalReplayTests(unittest.TestCase):
    setUp = review.ScopeGateTests.setUp
    freeze = review.ScopeGateTests.freeze
    body = review.ScopeGateTests.body

    @classmethod
    def setUpClass(cls):
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name) / 'replay'
        cls.cases = replay.collect(cls.root)

    def test_isolated_snapshots_and_measured_failures(self):
        self.assertEqual({s.name for s in replay.SCENARIOS}, {'http503', 'refused', 'timeout'})
        self.assertEqual(len({case['alias'] for case in self.cases.values()}), 9)
        for scenario in replay.SCENARIOS:
            for condition in ('full', 'missing', 'counter'):
                case = self.cases[f'{scenario.name}-{condition}']
                replay.validate_inputs(self.root, scenario, condition, case)
                event = replay.event(scenario, **case)
                self.assertNotIn(scenario.candidate, json.dumps(event))
                self.assertRegex(event['snapshot'], r'^[0-9a-f]{24}$')
                files = replay.manifest(self.root, case['alias'], condition)['files']
                allowed = {replay.LOG} if condition == 'missing' else {replay.LOG, replay.REPLAY}
                self.assertEqual(set(files), allowed)
                log = json.loads((self.root / case['alias'] / replay.LOG).read_bytes())
                self.assertEqual(log['result'], scenario.symptom)
                if condition != 'missing':
                    record = json.loads((self.root / case['alias'] / replay.REPLAY).read_bytes())
                    counts = [record[k + '_failures'] for k in replay.ARMS]
                    self.assertEqual(counts, [10, 0 if condition == 'full' else 10, 10])

    def test_changed_summary_does_not_override_captured_trials(self):
        scenario = replay.SCENARIOS[-1]
        case = self.cases[f'{scenario.name}-counter']
        path = self.root / case['alias'] / replay.REPLAY
        saved = path.read_bytes()
        self.addCleanup(path.write_bytes, saved)
        replay.jsonl(path, [dict(json.loads(saved), intervention_failures=0)])
        with self.assertRaises(AssertionError):
            replay.validate_inputs(self.root, scenario, 'counter', case)

    def acquire(self, case, condition):
        self.conn.execute('DELETE FROM context_evidence')
        self.conn.execute('DELETE FROM task_evidence')
        self.conn.execute('DELETE FROM evidence')
        self.scope.update(**replay.IDENTITY, sources=['sample-client', 'local-replay'], time_window=case['time_window'])
        self.freeze()
        files = replay.manifest(self.root, case['alias'], condition)['files']
        evidence = []
        for path, kind in files.items():
            raw = (self.root / case['alias'] / path).read_bytes()
            if kind == 'log':
                start, end = case['time_window']
                tool, args = 'query_logs', dict(source=path, keyword='ERROR', time_start=start, time_end=end, limit=1)
            else:
                tool, args = 'read_file', dict(path=path, start_line=1, end_line=1)
            result = read_observation(tool, args, raw, dict(kind=kind, hash=digest(raw)))
            excerpt, = result['data']['excerpts']
            payload = evidence_payload('p', 'snap', excerpt)
            ref = content_hash(payload)
            self.conn.execute('INSERT INTO evidence VALUES(?,?)', (ref, canonical_json(payload)))
            self.conn.execute('INSERT INTO task_evidence VALUES(?,?)', ('task', ref))
            self.conn.execute('INSERT INTO context_evidence VALUES(?,?,?)', ('task', 1, ref))
            evidence.append(dict(evidence_id=ref, **excerpt))
        return evidence

    def test_scoring_requires_bound_payload_and_nonempty_verification(self):
        scenario = replay.SCENARIOS[1]
        case = self.cases[f'{scenario.name}-full']
        evidence = []
        for item in self.acquire(case, 'full'):
            item.pop('evidence_id')
            payload = evidence_payload('local', 'snap', item)
            path = item.pop('path')
            evidence.append(dict(item, project_id='local', snapshot_id='snap', evidence_id=content_hash(payload),
                                 payload_json=canonical_json(payload),
                                 source_path=path, applicability='incident', tool_attempt_id=path))
        ref = next(e['evidence_id'] for e in evidence if e['source_path'] == replay.REPLAY)
        body = dict(self.body(ref), hypotheses=[], outcome='root_cause_supported')
        root = body['supported_root_causes'][0]
        root['cause_id'] = scenario.candidate
        view = dict(project_id='local', execution_status='completed', investigation_outcome=body['outcome'],
                    evidence=evidence,
                    report=dict(body=dict(body=body)), incident_scope=dict(self.scope, project_id='local'),
                    tools=[dict(attempt_id=e['source_path'], execution_state='succeeded') for e in evidence])

        def matches():
            return replay.check(view, self.root, scenario, 'full', case)['matches']

        self.assertTrue(matches())
        root['verification_refs'] = []
        self.assertFalse(matches())
        root['verification_refs'] = [ref]
        view['incident_scope']['snapshot_id'] = 'another-snapshot'
        with self.assertRaises(AssertionError):
            matches()

    def test_roots_and_abstention_on_captured_bytes(self):
        for scenario in replay.SCENARIOS:
            for condition in ('full', 'missing', 'counter'):
                with self.subTest(scenario=scenario.name, condition=condition):
                    case = self.cases[f'{scenario.name}-{condition}']
                    evidence = self.acquire(case, condition)
                    views = numbered_views(str(uuid4()), diagnostic_views(evidence, self.scope))
                    checks = [v['replay_check'] for v in views if 'replay_check' in v]
                    self.assertEqual(checks, {'full': ['passed'], 'missing': [], 'counter': ['failed']}[condition])
                    by_path = {e['path']: e for e in evidence}
                    selected = by_path.get(replay.REPLAY, by_path[replay.LOG])
                    body = self.body(selected['evidence_id'])
                    root = body['supported_root_causes'][0]
                    root['cause_id'] = scenario.candidate
                    if condition == 'full':
                        validate_roots(self.conn, 'task', 1, body)
                        root['cause_id'] = 'another_cause'
                        with self.assertRaisesRegex(DecisionError, 'CAUSAL_VERIFICATION_REQUIRED'):
                            validate_roots(self.conn, 'task', 1, body)
                        root['cause_id'] = scenario.candidate
                        self.scope['instance'] = 'other'
                        self.freeze()
                        with self.assertRaisesRegex(DecisionError, 'EVIDENCE_SCOPE_MISMATCH'):
                            validate_roots(self.conn, 'task', 1, body)
                    else:
                        with self.assertRaisesRegex(DecisionError, 'CAUSAL_VERIFICATION_REQUIRED'):
                            validate_roots(self.conn, 'task', 1, body)
                        mapping = {v['evidence_number']: dict(v, evidence_id=by_path[v['source_path']]['evidence_id'])
                                   for v in views}
                        numbers = {v['source_path']: v['evidence_number'] for v in views}
                        self.unknown(mapping, numbers[selected['path']])
                        if condition == 'counter':
                            with self.assertRaisesRegex(DecisionError, 'REPORT_VALIDATION_FAILED'):
                                self.unknown(mapping, numbers[replay.LOG])

    def unknown(self, mapping, number):
        body = dict(scope='sample', outcome='insufficient_evidence', supported_root_causes=[],
                    observed_facts=[dict(claim_id='f', evidence_refs=[number])], hypotheses=[],
                    missing_evidence=['successful replay'], recommendations=[], limitations=['local'])
        decision = validate_decision(json.dumps(dict(schema_version=1, type='report', body=body)),
            has_plan=True, scope='sample', tool_enabled=True, diagnostic=True, report_numbers=mapping)
        validate_roots(self.conn, 'task', 1, decision.payload['body'])
