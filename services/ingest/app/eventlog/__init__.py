"""Durable append-only event log (Day 3).

Public surface: ``open_event_log(settings)`` picks the file-backed
log or the in-memory one from configuration; both honour the same
append/replay/count/latest/compact contract. See docs/event-log.md
for operations and ADR-0003 for the design rationale.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Union

from app.eventlog.errors import (
    AppendFailedError,
    CorruptRecordError,
    EventLogError,
    LogClosedError,
    RecordTooLargeError,
)
from app.eventlog.log import EventLog
from app.eventlog.memory import MemoryEventLog
from app.eventlog.record import LogRecord
from app.eventlog.types import (
    AppendResult,
    CompactionResult,
    LogStats,
    RecoveryInfo,
)

if TYPE_CHECKING:
    from app.config import Settings

AnyEventLog = Union[EventLog, MemoryEventLog]

__all__ = [
    "AnyEventLog",
    "AppendFailedError",
    "AppendResult",
    "CompactionResult",
    "CorruptRecordError",
    "EventLog",
    "EventLogError",
    "LogClosedError",
    "LogRecord",
    "LogStats",
    "MemoryEventLog",
    "RecordTooLargeError",
    "RecoveryInfo",
    "open_event_log",
]


def open_event_log(settings: "Settings") -> AnyEventLog:
    """Build the log the settings describe.

    A configured path that cannot be opened raises here, at startup:
    silently falling back to memory would acknowledge events that a
    restart then loses — the exact failure this log exists to kill.
    """
    if settings.event_log_path is None:
        return MemoryEventLog()
    return EventLog(
        settings.event_log_path, fsync=settings.event_log_fsync
    )
