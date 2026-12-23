"""In-memory event log: same contract, no durability.

Selected with ``PULSEMESH_EVENT_LOG=memory`` (or ``off``) for tests
and local development. It implements the identical offset/dedupe/
replay semantics as the file log so behaviour differences between
dev and production are limited to the one thing /healthz reports:
``durable: false``. Nothing here survives a restart, and it must
never be mistaken for the real thing — that is why the mode is
explicit in config instead of a silent fallback when the file
cannot be opened (a failed file open fails startup, loudly).
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable

from app.eventlog.errors import LogClosedError
from app.eventlog.index import LogIndex
from app.eventlog.record import LogRecord, encode_record
from app.eventlog.types import (
    AppendResult,
    CompactionResult,
    LogStats,
    RecoveryInfo,
)


def _now_ms() -> int:
    return int(time.time() * 1000)


class MemoryEventLog:
    def __init__(
        self, *, clock_ms: Callable[[], int] = _now_ms
    ) -> None:
        self._clock_ms = clock_ms
        self._lock = threading.RLock()
        self._index = LogIndex()
        self._records: dict[int, LogRecord] = {}
        self._closed = False

    def append(self, event: dict[str, Any]) -> AppendResult:
        tenant_id = event["tenant_id"]
        idempotency_key = event["idempotency_key"]
        with self._lock:
            self._ensure_open()
            existing = self._index.duplicate_offset(
                tenant_id, idempotency_key
            )
            if existing is not None:
                return AppendResult(offset=existing, duplicate=True)
            record = LogRecord(
                offset=self._index.next_offset,
                tenant_id=tenant_id,
                idempotency_key=idempotency_key,
                received_at_ms=self._clock_ms(),
                # Copy so a caller mutating its dict afterwards
                # cannot rewrite stored history.
                event=dict(event),
            )
            # Encode even though nothing is written: the size limit
            # must reject the same events here as in file mode, or
            # dev would accept payloads production refuses.
            encode_record(record)
            self._records[record.offset] = record
            self._index.add(
                offset=record.offset,
                tenant_id=tenant_id,
                idempotency_key=idempotency_key,
                file_position=-1,
                frame_length=0,
            )
            return AppendResult(offset=record.offset, duplicate=False)

    def replay(
        self,
        from_offset: int = 0,
        limit: int = 100,
        tenant_id: str | None = None,
    ) -> list[LogRecord]:
        if from_offset < 0:
            raise ValueError("from_offset must be >= 0")
        if limit < 1:
            raise ValueError("limit must be >= 1")
        with self._lock:
            self._ensure_open()
            return [
                self._records[e.offset]
                for e in self._index.entries_from(
                    from_offset, limit, tenant_id
                )
            ]

    def latest(
        self, limit: int = 10, tenant_id: str | None = None
    ) -> list[LogRecord]:
        if limit < 1:
            raise ValueError("limit must be >= 1")
        with self._lock:
            self._ensure_open()
            return [
                self._records[e.offset]
                for e in self._index.latest_entries(limit, tenant_id)
            ]

    def count(self, tenant_id: str | None = None) -> int:
        with self._lock:
            return self._index.count(tenant_id)

    def compact(self, keep_from_offset: int) -> CompactionResult:
        if keep_from_offset < 0:
            raise ValueError("keep_from_offset must be >= 0")
        with self._lock:
            self._ensure_open()
            kept = {
                offset: record
                for offset, record in self._records.items()
                if offset >= keep_from_offset
            }
            dropped = len(self._records) - len(kept)
            if dropped:
                next_offset = self._index.next_offset
                self._records = kept
                self._index = LogIndex()
                self._index.note_checkpoint(next_offset)
                for offset in sorted(kept):
                    record = kept[offset]
                    self._index.add(
                        offset=offset,
                        tenant_id=record.tenant_id,
                        idempotency_key=record.idempotency_key,
                        file_position=-1,
                        frame_length=0,
                    )
            return CompactionResult(
                dropped_records=dropped,
                kept_records=len(kept),
                size_before=0,
                size_after=0,
                next_offset=self._index.next_offset,
            )

    def stats(self) -> LogStats:
        with self._lock:
            return LogStats(
                mode="memory",
                durable=False,
                records=self._index.total,
                next_offset=self._index.next_offset,
                size_bytes=0,
                fsync=False,
                recovery=RecoveryInfo.clean(),
            )

    def close(self) -> None:
        with self._lock:
            self._closed = True

    def __enter__(self) -> "MemoryEventLog":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _ensure_open(self) -> None:
        if self._closed:
            raise LogClosedError("event log is closed")
