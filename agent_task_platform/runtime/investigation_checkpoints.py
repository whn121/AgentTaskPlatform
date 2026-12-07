"""CP-v3 adds investigation revision identity, without enabling a new loop."""
import json

from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, integer
from ..investigation.contracts import PROTOCOL, digest, shape
from .checkpoints import CheckpointError, CheckpointVersionError
from .tool_checkpoints import ToolCheckpoint


class InvestigationCheckpoint(ToolCheckpoint):
    def __init__(self, payload):
        try:
            obj = json.loads(canonical_json(payload))
            if type(obj.get('schema_version')) is not int or obj['schema_version'] != 3:
                raise CheckpointVersionError('unsupported investigation checkpoint')
            group = obj['investigation']
            shape(group, 'protocol case_id revision payload_hash')
            if group['protocol'] != PROTOCOL:
                raise CheckpointVersionError('unsupported investigation protocol')
            digest(group['case_id']); digest(group['payload_hash'])
            integer(group['revision'], 'investigation revision')
            base = dict(obj)
            del base['investigation']
            gate=base.pop('report_gate',None)
            if gate is not None:
                shape(gate,'version state candidate_id validation_id accepted_ref')
                if gate['version']!='final-report-gate-v1' or gate['state'] not in ('waiting_snapshot','ready','candidate','rejected','accepted'):
                    raise CheckpointError('unknown final report gate')
                if gate['state'] in ('candidate','rejected','accepted'):digest(gate['candidate_id'])
                elif gate['candidate_id'] is not None:raise CheckpointError('unexpected candidate reference')
                if gate['state'] in ('rejected','accepted'):digest(gate['validation_id'])
                elif gate['validation_id'] is not None:raise CheckpointError('unexpected validation reference')
                if gate['state']=='accepted':
                    if (obj['runtime_phase']!='terminal' or obj['terminal']['execution_status']!='completed' or
                        gate['accepted_ref']!=obj['report']['accepted_ref'] or gate['accepted_ref'] is None):
                        raise CheckpointError('accepted final report requires completed terminal')
                elif gate['accepted_ref'] is not None or obj['terminal']['execution_status']=='completed':
                    raise CheckpointError('completed task requires accepted report gate')
            execution=base.pop('execution',None)
            if execution is not None:
                shape(execution,'version status revision decision_id snapshot_hash')
                if execution['version']!='investigation-loop-v1' or execution['status'] not in ('investigating','awaiting_report'):
                    raise CheckpointError('unknown execution state')
                integer(execution['revision'],'execution revision')
                if execution['revision']!=group['revision']:
                    raise CheckpointError('execution/investigation revision mismatch')
                if execution['revision']:
                    digest(execution['decision_id'])
                elif execution['decision_id'] is not None:raise CheckpointError('initial execution decision is absent')
                if execution['status']=='awaiting_report':
                    digest(execution['snapshot_hash'])
                    if obj['runtime_phase']!='terminal':
                        if obj['runtime_phase']!='awaiting_report' or obj['next_operation']!='none' or obj['actions']['pending_ids']:
                            raise CheckpointError('invalid awaiting-report phase')
                        base.update(runtime_phase='need_decision',next_operation='consume_decision')
                elif execution['snapshot_hash'] is not None or obj['runtime_phase']=='awaiting_report':
                    raise CheckpointError('unexpected report snapshot')
            base['schema_version'] = 2
            ToolCheckpoint(base)
            encoded = canonical_json(obj)
            if len(encoded.encode()) > 16384:
                raise CheckpointError('checkpoint exceeds 16 KiB')
            object.__setattr__(self, '_encoded', encoded)
        except CheckpointError:
            raise
        except (InvalidInput, KeyError, TypeError, ValueError) as exc:
            raise CheckpointError('invalid CP-v3') from exc
