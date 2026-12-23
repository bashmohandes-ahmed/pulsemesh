"""Retention policy: decide what compaction may drop.

Kept as a pure function over index entries so the decision is
testable without touching a file, and so the CLI can show a dry-run
plan before anything is deleted. The policy only ever proposes a
``keep_from_offset`` (drop a prefix) — append-only logs retain a
suffix, never holes, because replay consumers resume from an offset
and expect everything after it to exist.
"""
from __future__ import annotations

from dataclasses import dataclass

from app.eventlog.index import IndexEntry


@dataclass(frozen=True)
class RetentionPolicy:
    """Keep at most ``max_records`` records and/or at most
    ``max_bytes`` of frames, whichever binds first. The newest
    record is always kept: a retention policy that deletes the
    latest event has confused itself with a delete button."""

    max_records: int | None = None
    max_bytes: int | None = None

    def __post_init__(self) -> None:
        if self.max_records is not None and self.max_records < 1:
            raise ValueError("max_records must be >= 1")
        if self.max_bytes is not None and self.max_bytes < 1:
            raise ValueError("max_bytes must be >= 1")
        if self.max_records is None and self.max_bytes is None:
            raise ValueError(
                "set max_records and/or max_bytes; an empty policy "
                "would silently retain everything forever"
            )

    def plan(self, entries: list[IndexEntry]) -> int | None:
        """Return keep_from_offset, or None if nothing may be dropped.

        ``entries`` is ascending by offset (LogIndex order).
        """
        if not entries:
            return None
        keep_from = entries[0].offset

        if self.max_records is not None and (
            len(entries) > self.max_records
        ):
            keep_from = max(
                keep_from, entries[-self.max_records].offset
            )

        if self.max_bytes is not None:
            # Walk newest-first accumulating frame sizes until the
            # budget is spent; everything older than that point is
            # droppable. Checkpoint frame overhead is ignored — it
            # is tens of bytes against a budget meant for events.
            budget = self.max_bytes
            boundary = entries[-1].offset  # always keep the newest
            for entry in reversed(entries):
                if entry.frame_length > budget and (
                    entry is not entries[-1]
                ):
                    break
                budget -= entry.frame_length
                boundary = entry.offset
                if budget <= 0:
                    break
            keep_from = max(keep_from, boundary)

        if keep_from <= entries[0].offset:
            return None
        return keep_from
