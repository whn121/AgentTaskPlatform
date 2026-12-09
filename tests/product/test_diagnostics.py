import asyncio
from copy import deepcopy
import json
import unittest
from unittest.mock import AsyncMock

from agent_task_platform.diagnostics.collect import Collector, Source
from agent_task_platform.diagnostics.records import controlled_result, validate_records
from agent_task_platform.models.http import Response, HTTPFailure
from agent_task_platform.tools.contracts import REGISTRY, ToolError


class DiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    async def test_prometheus_data_normalized_with_hash_and_collection_time(self):
        transport = AsyncMock()
        transport.request.return_value = Response(200, {}, json.dumps(dict(status='success', data=dict(
            resultType='matrix', result=[dict(metric={'__name__': 'errors'}, values=[[10, '1.25']])]))).encode())
        result = await Collector(Source('prom', 'metrics', 'https://example.invalid', 'rate(errors[1m])'), transport=transport).collect('svc', 9_000_000, 11_000_000)
        self.assertEqual(result['records'][0]['value'], 1_250_000)
        self.assertEqual(len(result['response_hash']), 64)
        self.assertGreater(result['collected_at_us'], 0)
        validate_records('query_metrics', (json.dumps(result['records'][0]) + '\n').encode())

    async def test_source_error_never_becomes_empty_success(self):
        transport = AsyncMock()
        transport.request.return_value = Response(503, {}, b'sensitive')
        with self.assertRaises(HTTPFailure):
            await Collector(Source('prom', 'metrics', 'https://example.invalid'), transport=transport).collect('svc', 0, 100)

    async def test_loki_and_tempo_normalization(self):
        samples = [('logs', dict(status='success', data=dict(resultType='streams', result=[dict(stream={}, values=[['10000000000', 'ERROR failed']])]))),
                   ('traces', dict(traces=[dict(traceID='trace', rootTraceName='request', startTimeUnixNano='10000000000', durationMs=20)]))]
        for kind, data in samples:
            transport = AsyncMock()
            transport.request.return_value = Response(200, {}, json.dumps(data).encode())
            result = await Collector(Source('source', kind, 'https://example.invalid'), transport=transport).collect('svc', 9_000_000, 11_000_000)
            self.assertFalse(result['empty'])
            self.assertEqual(result['records'][0]['timestamp_us'], 10_000_000)

    async def test_invalid_or_nonfinite_metric_is_failure(self):
        transport = AsyncMock()
        transport.request.return_value = Response(200, {}, b'{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[10,"NaN"]]}]}}')
        with self.assertRaises(HTTPFailure):
            await Collector(Source('prom', 'metrics', 'https://example.invalid'), transport=transport).collect('svc', 9_000_000, 11_000_000)

    def test_observation_categories_and_arguments_are_enforced(self):
        for tool in REGISTRY.diagnostic_names:
            with self.assertRaises(ToolError):
                REGISTRY.validate(tool, dict(path='observations/x.jsonl', start_line=1, end_line=1),
                    {'observations/x.jsonl': {'kind': 'code'}})
            with self.assertRaises(ToolError):
                REGISTRY.validate(tool, dict(path='/etc/passwd', start_line=1, end_line=1))

    def test_field_match_without_paired_control_never_proves_root(self):
        record = dict(kind='verification', method='paired_controlled_replay', cause_id='cause', experiment_id='exp',
            changed_variable='limit', trials=20, baseline_failures=20, intervention_failures=0,
            control_failures=20, other_fields_equal=True, origin='local_simulation')
        self.assertTrue(controlled_result(record))
        for key, value in (('method', 'field_equals'), ('other_fields_equal', False), ('control_failures', 0),
                           ('origin', 'model_generated'), ('trials', True)):
            self.assertFalse(controlled_result(dict(record, **{key: value})))
