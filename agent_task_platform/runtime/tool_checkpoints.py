"""CP-v2 explicitly enables durable action cursors; CP-v1 remains strict."""
from .checkpoints import Checkpoint, CheckpointError, CheckpointVersionError
from .decisions import strict_json, DecisionError
from ..domain.types import canonical_json, identifier
from ..domain.errors import InvalidInput
import json


class ToolCheckpoint(Checkpoint):
    def __init__(self, payload):
        try:
            self._initialize(payload)
        except CheckpointError:
            raise
        except (KeyError, ValueError, TypeError, AttributeError, InvalidInput) as exc:
            raise CheckpointError('invalid CP-v2') from exc

    def _initialize(self, payload):
        obj = json.loads(canonical_json(payload))
        if type(obj.get('schema_version')) is not int or obj['schema_version'] != 2:
            raise CheckpointVersionError('unsupported tool checkpoint version')
        base = json.loads(canonical_json(obj))
        base['schema_version'] = 1
        actions = obj['actions']
        if set(actions) != {'decision_id', 'next_index', 'pending_ids'}:
            raise CheckpointError('invalid action cursor')
        if actions['decision_id'] is None:
            if actions != {'decision_id': None, 'next_index': None, 'pending_ids': []}:
                raise CheckpointError('partial action cursor')
        else:
            identifier(actions['decision_id'], 'action decision')
            if type(actions['next_index']) is not int or not 0 <= actions['next_index'] <= 3:
                raise CheckpointError('invalid action index')
            if type(actions['pending_ids']) is not list or len(actions['pending_ids']) > 3 or len(set(actions['pending_ids'])) != len(actions['pending_ids']):
                raise CheckpointError('invalid pending action IDs')
            for action in actions['pending_ids']:
                identifier(action, 'action')
            if obj['decision']['id'] != actions['decision_id'] or obj['decision']['disposition'] != 'accepted':
                raise CheckpointError('actions without accepted decision')
        if obj['runtime_phase'] == 'execute_actions':
            if not actions['pending_ids'] or obj['next_operation'] != 'execute_actions':
                raise CheckpointError('empty execute_actions cursor')
            base.update(runtime_phase='need_decision', next_operation='consume_decision')
        elif obj['runtime_phase'] != 'terminal' and actions['pending_ids']:
            raise CheckpointError('unconsumed actions outside execute phase')
        base['actions'] = {'decision_id': None, 'next_index': None, 'pending_ids': []}
        # Root-cause reports are still disabled in this tools-only slice. This
        # batch accepts source-backed observations in insufficient reports.
        Checkpoint(base)
        object.__setattr__(self, '_encoded', canonical_json(obj))


def decode_checkpoint(text):
    try:
        obj = strict_json(text, max_bytes=16384, max_depth=4, max_nodes=512)
    except DecisionError as exc:
        raise CheckpointError('invalid checkpoint JSON') from exc
    if type(obj) is not dict:
        raise CheckpointError('checkpoint must be object')
    if obj.get('schema_version') == 4 and type(obj.get('schema_version')) is int:
        from .diagnostic_checkpoints import DiagnosticCheckpoint
        return DiagnosticCheckpoint(obj)
    if obj.get('schema_version') == 3 and type(obj.get('schema_version')) is int:
        from .investigation_checkpoints import InvestigationCheckpoint
        return InvestigationCheckpoint(obj)
    if obj.get('schema_version') == 2 and type(obj.get('schema_version')) is int:
        return ToolCheckpoint(obj)
    return Checkpoint(obj)
