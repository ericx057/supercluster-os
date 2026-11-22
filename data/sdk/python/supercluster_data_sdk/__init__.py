"""Agent-side data SDK for the supercluster data-plane gateway."""

from __future__ import annotations

from .client import Client
from .result import (
    DataPlaneError,
    ErrorCode,
    Quarantined,
    RateLimited,
    ResultTooLarge,
    from_error,
)

__all__ = [
    "Client",
    "DataPlaneError",
    "ErrorCode",
    "Quarantined",
    "RateLimited",
    "ResultTooLarge",
    "from_error",
]
