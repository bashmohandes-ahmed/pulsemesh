"""Errors raised by the durable event log.

The distinction that matters to callers: a corrupt/torn record found
during recovery is expected after a crash and is handled by
truncation, while an append failure means the event was *not*
acknowledged and the client must retry (the API turns it into a 503,
never a silent 202).
"""
from __future__ import annotations


class EventLogError(Exception):
    """Base class for event-log failures."""


class CorruptRecordError(EventLogError):
    """A frame at ``file_position`` failed validation.

    ``reason`` is operator-facing (it lands in recovery reports and
    the CLI), so it names the check that failed without dumping the
    payload, which may contain tenant data.
    """

    def __init__(self, file_position: int, reason: str) -> None:
        super().__init__(
            f"corrupt record at byte {file_position}: {reason}"
        )
        self.file_position = file_position
        self.reason = reason


class RecordTooLargeError(EventLogError):
    """The encoded event exceeds the maximum frame size.

    Rejecting oversized frames at write time is what lets recovery
    treat an absurd length prefix as corruption instead of trying to
    allocate gigabytes on a torn write.
    """

    def __init__(self, size: int, limit: int) -> None:
        super().__init__(
            f"encoded record is {size} bytes, limit is {limit}"
        )
        self.size = size
        self.limit = limit


class LogClosedError(EventLogError):
    """Append/replay attempted on a closed (or broken) log."""


class AppendFailedError(EventLogError):
    """The record could not be made durable; it was not stored.

    Wraps the underlying OSError so the API layer can answer 503
    without leaking filesystem paths to clients.
    """
