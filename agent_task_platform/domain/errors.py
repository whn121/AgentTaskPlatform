"""Stable errors for repository callers; no provider payloads in messages."""


class PlatformError(Exception):
    code = "PLATFORM_ERROR"


class InvalidInput(PlatformError):
    code = "INVALID_INPUT"


class Conflict(PlatformError):
    code = "CONFLICT"


class NotFound(PlatformError):
    code = "NOT_FOUND"


class CapacityExceeded(PlatformError):
    code = "QUEUE_FULL"


class BudgetExceeded(PlatformError):
    code = "BUDGET_EXCEEDED"


class InvalidState(PlatformError):
    code = "INVALID_STATE"


class StorageUnavailable(PlatformError):
    code = "STORAGE_UNAVAILABLE"


class CommitUnknown(StorageUnavailable):
    code = "COMMIT_UNKNOWN"


class SchemaError(StorageUnavailable):
    code = "SCHEMA_ERROR"


class InstanceLocked(StorageUnavailable):
    code = "INSTANCE_LOCKED"
