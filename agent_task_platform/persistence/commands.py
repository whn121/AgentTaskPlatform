"""Persisted command receipts: replaying a receipt is not dispatch authority."""
from dataclasses import dataclass


@dataclass(frozen=True)
class CommandReceipt:
    command_id: str
    result: dict
    replayed: bool = False
