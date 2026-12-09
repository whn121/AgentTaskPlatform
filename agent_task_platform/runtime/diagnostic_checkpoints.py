"""CP-v4 diagnostic opt-in. CP-v1/v2/v3 retain their original root gate."""
import json
from .checkpoints import CheckpointError
from .tool_checkpoints import ToolCheckpoint
from ..domain.types import canonical_json


class DiagnosticCheckpoint(ToolCheckpoint):
    def __init__(self, payload):
        obj = json.loads(canonical_json(payload))
        if obj.get('schema_version') != 4 or obj.get('diagnostic') != {'protocol': 'diagnostic-replay-v1'}:
            raise CheckpointError('invalid diagnostic checkpoint capability')
        base = json.loads(canonical_json(obj))
        base['schema_version'] = 2
        del base['diagnostic']
        terminal = base['terminal']
        if terminal['execution_status'] == 'completed' and terminal['investigation_outcome'] == 'root_cause_supported':
            if terminal['outcome_reason'] != 'SOURCE_REPLAY_SUPPORTED':
                raise CheckpointError('diagnostic root lacks replay outcome')
            # Reuse structural validation only. load_checkpoint separately
            # checks the frozen opt-in and revalidates the original evidence.
            terminal['investigation_outcome'] = 'insufficient_evidence'
            terminal['outcome_reason'] = 'INSUFFICIENT_EVIDENCE'
        ToolCheckpoint(base)
        object.__setattr__(self, '_encoded', canonical_json(obj))
