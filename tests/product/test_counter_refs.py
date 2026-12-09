"""Counter references require acquired, scoped negative paired replay bytes."""
import json
import unittest

from agent_task_platform.diagnostics.report import validate_roots
from agent_task_platform.domain.types import canonical_json, content_hash
from agent_task_platform.runtime.decisions import DecisionError
import test_review_fixes as review
from test_review_fixes import proof, NOW


class CounterReferenceTests(unittest.TestCase):
    setUp = review.ScopeGateTests.setUp
    freeze = review.ScopeGateTests.freeze
    acquire = review.ScopeGateTests.acquire
    body = review.ScopeGateTests.body
    def check_counter(self, record, error, **payload_changes):
        good = self.acquire(proof())
        ref = self.acquire(record)
        if payload_changes:
            payload = json.loads(self.conn.execute(
                'SELECT payload_json FROM evidence WHERE evidence_id=?', (ref,)).fetchone()[0])
            payload.update(payload_changes)
            changed = content_hash(payload)
            self.conn.execute('INSERT INTO evidence VALUES(?,?)', (changed, canonical_json(payload)))
            self.conn.execute('INSERT INTO task_evidence VALUES(?,?)', ('task', changed))
            self.conn.execute('INSERT INTO context_evidence VALUES(?,?,?)', ('task', 1, changed))
            # Leave only the changed payload visible to this request.
            self.conn.execute('DELETE FROM context_evidence WHERE evidence_id=?', (ref,))
            ref = changed
        body = self.body(good)
        body['supported_root_causes'][0]['counter_refs'] = [ref]
        with self.assertRaisesRegex(DecisionError, error):
            validate_roots(self.conn, 'task', 1, body)

    def negative(self, **changes):
        return proof(**dict(dict(role='counter', experiment_id='negative', intervention_failures=20), **changes))

    def test_plain_metric_or_log_is_not_counterevidence(self):
        for kind in ('metric', 'log'):
            with self.subTest(kind=kind):
                self.check_counter(proof(kind=kind), 'COUNTEREVIDENCE_REQUIRED')

    def test_other_service_and_window_and_untrusted_source(self):
        for change in (dict(service='other'), dict(timestamp_us=NOW+101), dict(source='untrusted'),
                       dict(applicability=proof(service='other'))):
            with self.subTest(change=change):
                self.check_counter(self.negative(**change), 'EVIDENCE_SCOPE_MISMATCH')

    def test_invalid_counter_semantics(self):
        for change in (dict(kind='metric'), dict(role='support'), dict(cause_id='other'),
                       dict(intervention_failures=0), dict(intervention_failures=True),
                       dict(intervention_failures=21), dict(other_fields_equal=False),
                       dict(method='correlation'), dict(origin='model'), dict(trials=1)):
            with self.subTest(change=change):
                self.check_counter(self.negative(**change), 'COUNTEREVIDENCE_REQUIRED')

    def test_foreign_project_snapshot_or_source_kind(self):
        for field in ('project_id', 'snapshot_id', 'source_kind'):
            self.check_counter(self.negative(), 'COUNTEREVIDENCE_REQUIRED' if field == 'source_kind'
                               else 'EVIDENCE_SCOPE_MISMATCH', **{field: 'foreign'})

    def test_valid_counter_is_accepted_as_evidence_but_blocks_supported_root(self):
        self.check_counter(self.negative(), 'CONFLICTING_CAUSAL_EVIDENCE')

    def test_unacquired_or_invisible_counter_is_rejected(self):
        good = self.acquire(proof())
        ref = self.acquire(self.negative())
        body = self.body(good)
        body['supported_root_causes'][0]['counter_refs'] = [ref]
        self.conn.execute('DELETE FROM context_evidence WHERE evidence_id=?', (ref,))
        with self.assertRaisesRegex(DecisionError, 'REPORT_VALIDATION_FAILED'):
            validate_roots(self.conn, 'task', 1, body)

    def test_omission_still_blocks(self):
        good = self.acquire(proof())
        self.acquire(self.negative())
        with self.assertRaisesRegex(DecisionError, 'COUNTEREVIDENCE_OMITTED'):
            validate_roots(self.conn, 'task', 1, self.body(good))


if __name__ == '__main__':
    unittest.main()
