"""Strict, bounded proposals plus Investigation Plan. No report or root-cause port."""
from dataclasses import dataclass
import json

from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, integer
from ..runtime.decisions import strict_json, DecisionError
from ..tools.contracts import REGISTRY, ToolError
from .contracts import InvestigationProposal, key, sequence, shape, text


EXECUTION='investigation-loop-v1'
WIRE='investigation-execution-v1'


@dataclass(frozen=True,init=False)
class InvestigationDecision:
    _encoded: str

    def __init__(self,value):
        try:
            shape(value,'protocol base_revision proposals plan')
            if value['protocol']!=WIRE:raise InvalidInput('unknown execution protocol')
            integer(value['base_revision'],'base revision')
            InvestigationProposal(value['proposals'])
            p=value['plan']
            shape(p,'goal revision_reason actions execute_keys stop_reason missing_evidence')
            text(p['goal']);text(p['revision_reason'])
            actions=sequence(p['actions'],8)
            identifiers=[]
            for a in actions:
                shape(a,'key objective done_when tool_name args depends_on')
                key(a['key']);text(a['objective']);text(a['done_when'])
                if a['key'] in identifiers:raise InvalidInput('duplicate plan key')
                identifiers.append(a['key'])
                REGISTRY.validate(a['tool_name'],a['args'])
                dependencies=sequence(a['depends_on'],8)
                for identity in dependencies:key(identity)
                if len(set(dependencies))!=len(dependencies) or a['key'] in dependencies:
                    raise InvalidInput('invalid plan dependencies')
            edges={a['key']:a['depends_on'] for a in actions}
            visited=set();active=set()
            def walk(identity):
                if identity not in edges or identity in active:raise InvalidInput('invalid plan dependency graph')
                if identity in visited:return
                active.add(identity)
                for dependency in edges[identity]:walk(dependency)
                active.remove(identity);visited.add(identity)
            for identity in edges:walk(identity)
            selected=sequence(p['execute_keys'],3)
            for identity in selected:key(identity)
            if len(set(selected))!=len(selected) or not set(selected)<=set(identifiers):
                raise InvalidInput('invalid execute keys')
            if any(set(edges[i]) & set(selected) for i in selected):
                raise InvalidInput('same batch actions must be independent')
            for gap in sequence(p['missing_evidence'],8):text(gap)
            if p['stop_reason'] is None:
                if not selected:raise InvalidInput('continue requires a bounded action batch')
            elif p['stop_reason'] in ('evidence_exhausted','verification_ready'):
                if selected:raise InvalidInput('stopping cannot dispatch actions')
                if p['stop_reason']=='evidence_exhausted' and not p['missing_evidence']:
                    raise InvalidInput('evidence exhaustion requires explicit gaps')
            else:raise InvalidInput('invalid investigation stop reason')
            encoded=canonical_json(value)
            if len(encoded.encode())>8192:raise InvalidInput('decision exceeds output bound')
            object.__setattr__(self,'_encoded',encoded)
        except ToolError as exc:
            raise DecisionError(exc.code) from exc
        except InvalidInput as exc:
            raise DecisionError('INVALID_INVESTIGATION_DECISION') from exc

    @classmethod
    def loads(cls,value):
        return cls(strict_json(value,max_bytes=8192,max_depth=10,max_nodes=2048))

    @property
    def payload(self):return json.loads(self._encoded)

    def dumps(self):return self._encoded


def source_proposal(text_value,*,execution=False):
    return InvestigationDecision.loads(text_value).payload['proposals'] if execution else InvestigationProposal.loads(text_value).payload
