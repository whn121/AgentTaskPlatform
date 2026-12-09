"""Explicit deterministic offline reference policy; NOT a real LLM benchmark.

It consumes the same authorized manifest and acquired evidence as a model. It
never reads scoring files, case specifications or private answer directories.
"""
import json
from ..models.contracts import ModelResponse, Usage
from ..domain.types import canonical_json
from ..diagnostics.records import controlled_result


class ReferenceCounter:
    """Synthetic character units for this policy only; not real model tokens."""
    fingerprint = 'offline-reference-character-units-v1'

    def count_input(self, request):
        return (sum(len(m.content) for m in request.messages) + 3) // 4

    def count_output(self, text):
        return (len(text) + 3) // 4


class ReferencePolicy:
    def __init__(self):
        self.calls = 0

    async def complete(self, request, cancel):
        if cancel.is_set():
            import asyncio
            raise asyncio.CancelledError
        self.calls += 1
        data = json.loads(request.input.messages[1].content)
        paths = data['authorized_sources']
        operations = [('query_logs', 'logs/service.jsonl'), ('query_metrics', 'observations/metrics.jsonl'),
            ('query_traces', 'observations/traces.jsonl'), ('query_deployments', 'observations/deployments.jsonl'),
            ('service_info', 'observations/service.jsonl'), ('verify_hypothesis', 'observations/replay.jsonl')]
        operations = [(tool, path) for tool, path in operations if path in paths]
        groups = [operations[:3], operations[3:]]
        if data['accepted_plan_proposal'] is None:
            obj = dict(schema_version=1, type='plan', body=dict(goal='Inspect sources, then verify causal hypotheses',
                steps=[dict(label=f's{i}', objective='Read diagnostic observations', depends_on=[] if i == 0 else ['s0'],
                    proposed_tools=[tool for tool, _ in group], done_when='Sources collected') for i, group in enumerate(groups) if group]))
        else:
            pending = [i for i, group in enumerate(groups) if group and f's{i}' not in data['completed_steps']]
            if pending:
                i = pending[0]
                actions = []
                for tool, path in groups[i]:
                    args = (dict(source=path, time_start=data['authorized_time_window'][0],
                        time_end=data['authorized_time_window'][1], keyword='ERROR', limit=10) if tool == 'query_logs'
                        else dict(path=path, start_line=1, end_line=8 if tool == 'verify_hypothesis' else 1))
                    actions.append(dict(tool_name=tool, args=args))
                obj = dict(schema_version=1, type='act', body=dict(plan_version=1, step_label=f's{i}', actions=actions))
            else:
                evidence = data['evidence']
                roots = []
                from ..diagnostics.scope import applicable
                records = []
                for item in evidence:
                    try:
                        record = json.loads(item['content'])
                    except ValueError:
                        continue
                    if applicable(data.get('incident_scope'), record, replay=True) and record.get('kind') == 'verification':
                        records.append((item['evidence_id'], record))
                candidates = [(ref, record) for ref, record in records if controlled_result(record)]
                causes = {record['cause_id'] for _, record in candidates}
                conflicts = {record.get('cause_id') for _, record in records if not controlled_result(record)}
                if len(causes) == 1 and not causes & conflicts:
                    cause = next(iter(causes))
                    refs = [ref for ref, record in candidates if record['cause_id'] == cause]
                    roots.append(dict(cause_id=cause, support_refs=refs, counter_refs=[],
                        verification_refs=refs, confidence='supported_by_source_replay'))
                obj = dict(schema_version=1, type='report', body=dict(scope=data['scope'],
                    outcome='root_cause_supported' if roots else 'insufficient_evidence',
                    observed_facts=[], hypotheses=[dict(text='Symptoms require a controlled replay to establish causality',
                        support_refs=[evidence[0]['evidence_id']] if evidence else [], counter_refs=[],
                        missing=['Independent production confirmation'])], supported_root_causes=roots,
                    missing_evidence=['Independent production confirmation'], recommendations=[],
                    limitations=['Local source observations do not certify production causality. No repair was executed.']))
        text = canonical_json(obj)
        return ModelResponse(text, Usage(ReferenceCounter().count_input(request.input),
            ReferenceCounter().count_output(text), 0), provider_request_id='offline-reference')
