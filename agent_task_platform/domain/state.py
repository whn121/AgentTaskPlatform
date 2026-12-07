"""Transition rules shared by repositories and future executors."""
from .errors import InvalidState
from .types import ExecutionStatus as S, InvestigationOutcome as O


TRANSITIONS = {S.QUEUED: frozenset((S.RUNNING, S.CANCELLED, S.TIMED_OUT)),
               S.RUNNING: frozenset((S.COMPLETED, S.FAILED, S.CANCELLED, S.TIMED_OUT))}


def validate_transition(old: S, new: S, outcome: O = O.NOT_CONCLUDED) -> None:
    if new not in TRANSITIONS.get(old, ()):
        raise InvalidState("illegal execution transition")
    if ((new == S.COMPLETED) != (outcome != O.NOT_CONCLUDED)):
        raise InvalidState("execution status and investigation outcome disagree")
