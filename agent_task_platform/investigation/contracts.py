"""Untrusted proposals, never confirmed facts or independently reviewed conclusions."""
from dataclasses import dataclass
import json
import re

from ..domain.errors import InvalidInput
from ..domain.types import canonical_json, integer
from ..runtime.decisions import strict_json, DecisionError
from ..tools.contracts import safe_content


PROTOCOL = 'investigation-v1'
HYPOTHESIS_TRANSITIONS = {
    'proposed': frozenset(('testing', 'undetermined')),
    'testing': frozenset(('supported', 'refuted', 'undetermined')),
    'supported': frozenset(('testing', 'undetermined')),
    'refuted': frozenset(('testing', 'undetermined')),
    'undetermined': frozenset(('testing',)),
}


def shape(obj, names):
    if type(obj) is not dict or set(obj) != set(names.split()):
        raise InvalidInput('invalid investigation fields')


def text(value, *, maximum=512):
    if type(value) is not str or not value.strip() or len(value.encode('utf-8')) > maximum or '\x00' in value:
        raise InvalidInput('invalid investigation text')
    safe_content(value)
    return value


def key(value):
    if type(value) is not str or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}', value):
        raise InvalidInput('invalid investigation identity')
    return value


def digest(value):
    if type(value) is not str or not re.fullmatch('[0-9a-f]{64}', value):
        raise InvalidInput('invalid investigation digest')
    return value


def sequence(value, maximum):
    if type(value) is not list or len(value) > maximum:
        raise InvalidInput('invalid investigation collection')
    return value


def refs(value, *, minimum=0):
    sequence(value, 16)
    if len(value) < minimum or len(set(digest(v) for v in value)) != len(value):
        raise InvalidInput('invalid evidence references')


def scope(value):
    shape(value, 'build_id config_id run_id request_id')
    for item in value.values():
        if item is not None:
            key(item)
    if value['request_id'] is not None and value['run_id'] is None:
        raise InvalidInput('request scope requires run')


def claim(value):
    shape(value, 'claim_id text scope evidence_id pointer value')
    key(value['claim_id']); text(value['text']); scope(value['scope']); digest(value['evidence_id'])
    pointer = text(value['pointer'], maximum=256)
    if not pointer.startswith('/') or re.search(r'~(?![01])', pointer):
        raise InvalidInput('invalid JSON pointer')
    actual = value['value']
    if type(actual) not in (str, int, bool):
        raise InvalidInput('claim value must be a typed scalar')
    if type(actual) is int:
        integer(actual, 'claim scalar')
    if type(actual) is str:
        text(actual)


def hypothesis(value):
    # No status field: models cannot promote their own proposals.
    shape(value, 'hypothesis_id text support_refs counter_refs unverified_premises next_validation')
    key(value['hypothesis_id']); text(value['text'])
    refs(value['support_refs']); refs(value['counter_refs'])
    if set(value['support_refs']) & set(value['counter_refs']):
        raise InvalidInput('same evidence needs separate competing interpretations')
    for item in sequence(value['unverified_premises'], 8):
        text(item)
    # Explicitly record the next check, including when the required data is unavailable.
    text(value['next_validation'])


def conflict(value):
    shape(value, 'conflict_id claim_ids reason')
    key(value['conflict_id']); text(value['reason'])
    ids = sequence(value['claim_ids'], 8)
    if len(ids) < 2 or len(set(key(v) for v in ids)) != len(ids):
        raise InvalidInput('conflict requires distinct claims')


@dataclass(frozen=True, init=False)
class InvestigationProposal:
    """A bounded full revision of model proposals; no CheckResult input port."""
    _encoded: str

    def __init__(self, payload):
        encoded = canonical_json(payload)
        try:
            obj = strict_json(encoded, max_bytes=8192, max_depth=8, max_nodes=2048)
        except DecisionError as exc:
            raise InvalidInput('invalid investigation proposal') from exc
        shape(obj, 'protocol claims hypotheses conflicts')
        if obj['protocol'] != PROTOCOL:
            raise InvalidInput('unsupported investigation protocol')
        for name, validator, maximum, id_field in (
            ('claims', claim, 32, 'claim_id'), ('hypotheses', hypothesis, 8, 'hypothesis_id'),
            ('conflicts', conflict, 8, 'conflict_id')):
            items = sequence(obj[name], maximum)
            seen = set()
            for item in items:
                validator(item)
                if item[id_field] in seen:
                    raise InvalidInput('duplicate investigation identity')
                seen.add(item[id_field])
        ids = {c['claim_id'] for c in obj['claims']}
        if any(not set(c['claim_ids']) <= ids for c in obj['conflicts']):
            raise InvalidInput('conflict references absent claim')
        object.__setattr__(self, '_encoded', encoded)

    @classmethod
    def loads(cls, value):
        try:
            return cls(strict_json(value, max_bytes=8192, max_depth=8, max_nodes=2048))
        except DecisionError as exc:
            raise InvalidInput('invalid investigation JSON') from exc

    def dumps(self):
        return self._encoded

    @property
    def payload(self):
        return json.loads(self._encoded)


@dataclass(frozen=True)
class CheckResult:
    """Produced only by deterministic checks, with separate semantic status."""
    claim_id: str
    evidence_id: str
    result: str
    rule: str = 'json-field-v1'
    semantic_status: str = 'not_reviewed'

    def __post_init__(self):
        key(self.claim_id); digest(self.evidence_id)
        if self.result not in ('pass', 'fail', 'unknown') or self.rule != 'json-field-v1' or self.semantic_status != 'not_reviewed':
            raise InvalidInput('invalid deterministic check')


@dataclass(frozen=True, init=False)
class ClaimProposal:
    _encoded: str

    def __init__(self, payload):
        encoded = canonical_json(payload)
        self.validate(json.loads(encoded))
        object.__setattr__(self, '_encoded', encoded)

    @staticmethod
    def validate(payload):
        claim(payload)

    @property
    def payload(self):
        return json.loads(self._encoded)


class HypothesisProposal(ClaimProposal):
    validate = staticmethod(hypothesis)


class ConflictProposal(ClaimProposal):
    validate = staticmethod(conflict)


@dataclass(frozen=True)
class InvestigationRevision:
    task_id: str
    revision: int
    parent_revision: int | None
    source_attempt_id: str | None
    payload_hash: str

    def __post_init__(self):
        from ..domain.types import identifier
        identifier(self.task_id, 'task_id'); integer(self.revision, 'revision'); digest(self.payload_hash)
        if self.revision == 0:
            if self.parent_revision is not None or self.source_attempt_id is not None:
                raise InvalidInput('initial investigation revision has no model source')
        else:
            integer(self.parent_revision, 'parent revision')
            identifier(self.source_attempt_id, 'source attempt')
            if self.parent_revision != self.revision - 1:
                raise InvalidInput('non-contiguous investigation revision')
