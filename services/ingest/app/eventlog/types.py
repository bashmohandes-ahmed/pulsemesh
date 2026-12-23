"""Shared result types for both event-log implementations.

The file-backed log and the in-memory log (developer/test mode)
return exactly these shapes, so the API layer cannot tell them apart
except through ``LogStats.durable`` — which /healthz reports out
loud, the same way it reports ``auth_enabled``.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AppendResult:
    offset: int       # offset of the stored record (original, if dup)
    duplicate: bool   # True when (tenant, idempotency_key) seen before


@dataclass(frozen=True)
class RecoveryInfo:
    """What startup recovery found in an existing log file."""

    records_recovered: int
    truncated_bytes: int  # torn/corrupt tail removed on open (0 = clean)
    reason: str | None    # why truncation happened, if it did

    @classmethod
    def clean(cls, records: int = 0) -> "RecoveryInfo":
        return cls(
            records_recovered=records, truncated_bytes=0, reason=None
        )


@dataclass(frozen=True)
class CompactionResult:
    dropped_records: int
    kept_records: int
    size_before: int
    size_after: int
    next_offset: int  # unchanged by compaction; offsets never reused


@dataclass(frozen=True)
class LogStats:
    mode: str            # "file" | "memory"
    durable: bool        # acknowledged events survive a restart
    records: int         # event records currently stored
    next_offset: int     # offset the next append will receive
    size_bytes: int      # log file size (0 in memory mode)
    fsync: bool          # fsync before acknowledging each append
    recovery: RecoveryInfo
