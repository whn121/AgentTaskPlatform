import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from agent_task_platform.domain.errors import InvalidInput
from agent_task_platform.evaluation.heldout import SCENARIOS, load_cases, aggregate


class HeldoutTests(unittest.TestCase):
    def test_unknown_telemetry_stays_null_and_empty_samples_do_not_pass(self):
        result = aggregate([])
        self.assertIsNone(result['root_accuracy'])
        self.assertIsNone(result['tokens_mean'])
        self.assertFalse(result['statistically_stable'])

    def test_metrics_distinguish_false_certainty_missing_and_failed_calls(self):
        rows = [dict(expected='insufficient_evidence', predicted_roots=['wrong'], state='completed',
            score=dict(correct=False,traceable=1,cited=2,evidence_sufficient=False,wrong_roots=['wrong']),
            elapsed_seconds=2,tokens=None,cost_nano_usd=None,model_calls=2,model_failures=1,additional_attempts=1),
            dict(expected='root_cause_supported',predicted_roots=[],state='failed',
            score=dict(correct=False,traceable=0,cited=0,evidence_sufficient=False,wrong_roots=[]),
            elapsed_seconds=4,tokens=20,cost_nano_usd=5,model_calls=1,model_failures=1,additional_attempts=0)]
        result=aggregate(rows)
        self.assertEqual(result['unknown_false_certainty'],1)
        self.assertEqual(result['false_negative_rate'],1)
        self.assertEqual(result['elapsed_p95_seconds'],4)
        self.assertEqual(result['model_failure_rate'],2/3)
        self.assertIsNone(result['tokens_mean'])
        self.assertIsNone(result['cost_mean_nano_usd'])

    def test_private_answers_cannot_live_in_any_public_snapshot_or_overlap_tuning(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp);public=root/'public';public.mkdir()
            config=SimpleNamespace(snapshots=[SimpleNamespace(alias='incident',source_root=public,files={'log':'log'})])
            cases=[dict(id=str(i),scenario=scenario,snapshot='incident',incident='Investigate',
                time_window=[1,2],incident_scope={'service':'sample'},scope_sources=['source'],
                answer=dict(cause_id='cause',expected_outcome='insufficient_evidence',valid_experiments=[],counter_experiments=[]))
                for i,scenario in enumerate(sorted(SCENARIOS))]
            manifest=dict(version='heldout-v1',provenance='independent-review',tuning_case_ids=[],cases=cases)
            path=root/'private.json';path.write_text(json.dumps(manifest))
            self.assertEqual(len(load_cases(path,config)['cases']),8)
            unsafe=public/'private.json';unsafe.write_text(json.dumps(manifest))
            with self.assertRaises(InvalidInput):load_cases(unsafe,config)
            manifest['tuning_case_ids']=['0'];path.write_text(json.dumps(manifest))
            with self.assertRaises(InvalidInput):load_cases(path,config)
            manifest['tuning_case_ids']=[];manifest['cases']=cases[:-1];path.write_text(json.dumps(manifest))
            with self.assertRaises(InvalidInput):load_cases(path,config)
