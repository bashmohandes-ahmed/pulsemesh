"""In-memory index over the event log, rebuilt by replay on startup.

The log file is the source of truth; this index is a derived view
that makes the hot paths O(1) or O(limit) instead of O(file):

- dedupe: (tenant_id, idempotency_key) -> offset, so a client retry
  after a restart is still recognised as a duplicate;
- positions: offset -> (file position, frame length, tenant), so
  replay/latest read exactly the frames they return;
- per-tenant counts, so /v1/events/count never scans.

Trade-off, stated plainly: the index grows with the number of stored
events. That is the right Day-3 bargain (correctness first, one
process), and the seam is clear — segmented logs with on-disk index
files replace this when retention makes the file large (Week 3).
"""
from __future__ import annotations

import bisect
from dataclasses import dataclass


@dataclass(frozen=True)
class IndexEntry:
    offset: int
    file_position: int  # -1 for the in-memory log
    frame_length: int   # 0 for the in-memory log
    tenant_id: str


class LogIndex:
    def __init__(self) -> None:
        self._entries: list[IndexEntry] = []  # ascending offset order
        self._by_offset: dict[int, IndexEntry] = {}
        self._dedupe: dict[tuple[str, str], int] = {}
        self._tenant_counts: dict[str, int] = {}
        self._next_offset = 0

    # -- mutation (append path and recovery both funnel here) -------

    def note_checkpoint(self, next_offset: int) -> None:
        """Compaction dropped old records; never reuse their offsets."""
        self._next_offset = max(self._next_offset, next_offset)

    def add(
        self,
        offset: int,
        tenant_id: str,
        idempotency_key: str,
        file_position: int,
        frame_length: int,
    ) -> None:
        entry = IndexEntry(
            offset=offset,
            file_position=file_position,
            frame_length=frame_length,
            tenant_id=tenant_id,
        )
        # Appends and recovery both arrive in ascending offset order,
        # so this stays a plain append; bisect would only hide a bug.
        if self._entries and offset <= self._entries[-1].offset:
            raise ValueError(
                f"offset {offset} is not after "
                f"{self._entries[-1].offset}"
            )
        self._entries.append(entry)
        self._by_offset[offset] = entry
        self._dedupe[(tenant_id, idempotency_key)] = offset
        self._tenant_counts[tenant_id] = (
            self._tenant_counts.get(tenant_id, 0) + 1
        )
        self._next_offset = max(self._next_offset, offset + 1)

    # -- queries ------------------------------------------------------

    @property
    def next_offset(self) -> int:
        return self._next_offset

    @property
    def total(self) -> int:
        return len(self._entries)

    def count(self, tenant_id: str | None = None) -> int:
        if tenant_id is None:
            return len(self._entries)
        return self._tenant_counts.get(tenant_id, 0)

    def duplicate_offset(
        self, tenant_id: str, idempotency_key: str
    ) -> int | None:
        """Offset of the original delivery, or None if this
        (tenant, key) pair has never been stored."""
        return self._dedupe.get((tenant_id, idempotency_key))

    def entry(self, offset: int) -> IndexEntry | None:
        return self._by_offset.get(offset)

    def entries_from(
        self,
        from_offset: int,
        limit: int,
        tenant_id: str | None = None,
    ) -> list[IndexEntry]:
        """Up to ``limit`` entries with offset >= ``from_offset``,
        ascending — the replay primitive. Gaps (compacted offsets)
        are simply absent."""
        start = bisect.bisect_left(
            self._entries, from_offset, key=lambda e: e.offset
        )
        out: list[IndexEntry] = []
        for entry in self._entries[start:]:
            if tenant_id is not None and entry.tenant_id != tenant_id:
                continue
            out.append(entry)
            if len(out) >= limit:
                break
        return out

    def latest_entries(
        self, limit: int, tenant_id: str | None = None
    ) -> list[IndexEntry]:
        """The newest ``limit`` entries, in ascending offset order
        (the order /v1/events/latest has always returned)."""
        out: list[IndexEntry] = []
        for entry in reversed(self._entries):
            if tenant_id is not None and entry.tenant_id != tenant_id:
                continue
            out.append(entry)
            if len(out) >= limit:
                break
        out.reverse()
        return out

    def offsets(self) -> list[int]:
        return [e.offset for e in self._entries]
