"""Typed exceptions for canonical error codes and a wire-envelope mapper."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from typing import Optional


class ErrorCode(IntEnum):
    """Mirrors core.ErrorCode exactly; renumbering is wire-breaking."""

    OK = 0
    PERMISSION_DENIED = 1
    RATE_LIMITED = 2
    INVALID_QUERY = 3
    SOURCE_UNAVAILABLE = 4
    QUERY_TIMEOUT = 5
    RESULT_TOO_LARGE = 6
    QUERY_TOO_EXPENSIVE = 7
    SCHEMA_NOT_FOUND = 8
    POLICY_TIMEOUT = 9
    APPROVAL_REQUIRED = 10
    APPROVAL_REJECTED = 11
    APPROVAL_TIMEOUT = 12
    LLM_QUERY_DENIED = 13
    SCHEMA_OBJECT_GONE = 14
    STREAM_ABANDONED = 15
    STREAM_BACKPRESSURE = 16
    ADAPTER_BUDGET_EXCEEDED = 17
    SAGA_COMPENSATED = 18
    QUARANTINED = 19
    FEATURE_DISABLED = 20
    SOURCE_NOT_FOUND = 21
    CONTEXT_CANCELED = 22
    INIT_ERROR = 23
    SIGNATURE_REJECTED = 24
    PARTIAL_RESULT = 25
    TEMPLATE_NOT_FOUND = 26
    TEMPLATE_PARAM_INVALID = 27
    TEMPLATE_APPROVAL_INVALID = 28
    SAGA_LIMIT_EXCEEDED = 29
    SAGA_COMPENSATION_FAILED = 30
    SAGA_STUCK = 31
    SAGA_STEP_FAILED = 32
    SCHEMA_DRIFT_BLOCKED = 33
    SCHEMA_QUARANTINED = 34
    CLASSIFIER_DISABLED = 35
    CLASSIFIER_TIMEOUT = 36
    RESIDENCY_VIOLATION = 37
    QUALITY_THRESHOLD_FAILED = 38
    CLEANSE_RULE_INVALID = 39
    CLEAN_JOB_HALTED = 40
    CLEAN_JOB_STUCK = 41
    CLEAN_CANARY_FAILED = 42
    CLEAN_RECONCILE_FAILED = 43
    CLEAN_ROLLBACK_FAILED = 44
    INTERNAL_ERROR = 99


class DataPlaneError(Exception):
    """Base class for the SDK's typed exceptions."""

    def __init__(self, code: int, reason: str) -> None:
        super().__init__(f"{type(self).__name__}: {reason}")
        self.code = code
        self.reason = reason


@dataclass(eq=False)
class ResultTooLarge(DataPlaneError):
    """RESULT_TOO_LARGE. ``continuation`` is the cursor to resume reading."""

    reason: str
    continuation: str

    def __init__(self, reason: str, continuation: str) -> None:
        DataPlaneError.__init__(self, ErrorCode.RESULT_TOO_LARGE, reason)
        self.continuation = continuation


@dataclass(eq=False)
class RateLimited(DataPlaneError):
    """RATE_LIMITED. ``retry_after_ms`` of zero means no hint."""

    reason: str
    retry_after_ms: int

    def __init__(self, reason: str, retry_after_ms: int) -> None:
        DataPlaneError.__init__(self, ErrorCode.RATE_LIMITED, reason)
        self.retry_after_ms = retry_after_ms


@dataclass(eq=False)
class Quarantined(DataPlaneError):
    reason: str

    def __init__(self, reason: str) -> None:
        DataPlaneError.__init__(self, ErrorCode.QUARANTINED, reason)


def from_error(envelope: Optional[dict]) -> Optional[DataPlaneError]:
    """Map an ErrorEnvelope dict to a typed exception, or None if unmapped."""
    if not isinstance(envelope, dict):
        return None
    code = envelope.get("code")
    if isinstance(code, bool) or not isinstance(code, int):
        return None
    message = str(envelope.get("message") or "")
    if code == ErrorCode.RESULT_TOO_LARGE:
        return ResultTooLarge(message, str(envelope.get("continuation") or ""))
    if code == ErrorCode.RATE_LIMITED:
        raw_retry = envelope.get("retry_after_ms")
        retry = 0
        if not isinstance(raw_retry, bool) and isinstance(raw_retry, (int, float)):
            retry = int(raw_retry)
        elif isinstance(raw_retry, str):
            try:
                retry = int(raw_retry)
            except ValueError:
                retry = 0
        return RateLimited(message, retry)
    if code == ErrorCode.QUARANTINED:
        return Quarantined(message)
    return None
