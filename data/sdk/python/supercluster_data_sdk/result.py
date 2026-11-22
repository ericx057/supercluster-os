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
    if not isinstance(code, int):
        return None
    message = str(envelope.get("message") or "")
    if code == ErrorCode.RESULT_TOO_LARGE:
        return ResultTooLarge(message, str(envelope.get("continuation") or ""))
    if code == ErrorCode.RATE_LIMITED:
        retry = envelope.get("retry_after_ms") or 0
        return RateLimited(message, int(retry))
    if code == ErrorCode.QUARANTINED:
        return Quarantined(message)
    return None
