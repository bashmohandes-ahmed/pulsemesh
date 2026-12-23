"""The durable append-only event log (Day 3, ADR-0003).

One file, appends only. The contract the rest of PulseMesh relies
on:

- **No ack before durability.** ``append`` returns only after the
  frame is written and (unless explicitly disabled) fsynced. If the
  write or fsync fails, the partial frame is rolled back and
  AppendFailedError is raised — the API answers 503 and the client
  retries, instead of believing an event was stored when it was not.
  This is what makes the "0 acknowledged events lost" SLO honest.
- **Monotonic offsets.** Every stored event gets the next integer
  offset; offsets are never reused, even after compaction drops the
  records that held them (a checkpoint frame remembers the high-water
  mark). Consumers replay ``from_offset`` and resume exactly.
- **Idempotency survives restarts.** The dedupe index is rebuilt by
  replaying the file at open, so a retry that arrives after a deploy
  is still a duplicate, answered with the original offset.
- **Crash recovery is mechanical.** Open scans the file, truncates
  any torn tail left by an interrupted write, and reports what it
  did in ``stats().recovery`` (surfaced on /healthz).

Single-writer assumption: one ingest process owns the file. That is
true today (one instance, ADR-0002's in-memory limiter makes the same
assumption); partitioning/replication is Week 2 work and this class
is the seam it will replace.
"""
from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from typing import Any, Callable

from app.eventlog.errors import (
    AppendFailedError,
    EventLogError,
    LogClosedError,
)
from app.eventlog.record import (
    Checkpoint,
    LogRecord,
    decode_frame,
    encode_checkpoint,
    encode_record,
)
from app.eventlog.recovery import scan_fd
from app.eventlog.types import (
    AppendResult,
    CompactionResult,
    LogStats,
    RecoveryInfo,
)


def _now_ms() -> int:
    return int(time.time() * 1000)


class EventLog:
    """Append-only file log. Use as a context manager or close()."""

    def __init__(
        self,
        path: str | Path,
        *,
        fsync: bool = True,
        clock_ms: Callable[[], int] = _now_ms,
        fsync_fn: Callable[[int], None] = os.fsync,
    ) -> None:
        self._path = Path(path)
        self._fsync_enabled = fsync
        self._clock_ms = clock_ms
        # Injectable so tests can simulate a disk that fails on sync
        # without patching os globally.
        self._fsync_fn = fsync_fn
        self._lock = threading.RLock()
        self._closed = False
        self._broken = False

        self._path.parent.mkdir(parents=True, exist_ok=True)
        existed = self._path.exists()
        # 0o600: telemetry payloads are tenant data; the log file
        # should not be world-readable on a shared host.
        self._fd = os.open(
            self._path, os.O_CREAT | os.O_RDWR | os.O_APPEND, 0o600
        )
        try:
            if not existed:
                # Make the directory entry itself durable, otherwise a
                # crash can lose a file whose contents were fsynced.
                self._fsync_dir()
            scan = scan_fd(self._fd)
            self._index = scan.index
            self._size = scan.valid_bytes
            if scan.torn_bytes:
                # Drop the torn tail before accepting appends;
                # appending after garbage would strand every later
                # record behind an unreadable frame.
                os.ftruncate(self._fd, scan.valid_bytes)
                if self._fsync_enabled:
                    self._fsync_fn(self._fd)
            self._recovery = RecoveryInfo(
                records_recovered=scan.records,
                truncated_bytes=scan.torn_bytes,
                reason=scan.problem,
            )
        except BaseException:
            os.close(self._fd)
            raise

    # -- writes -------------------------------------------------------

    def append(self, event: dict[str, Any]) -> AppendResult:
        """Store one event, or recognise it as a duplicate retry.

        ``event`` is the validated telemetry event as a dict; it must
        carry tenant_id and idempotency_key (the API schema
        guarantees both).
        """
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
                event=event,
            )
            frame = encode_record(record)  # may raise RecordTooLarge
            size_before = self._size
            try:
                self._write_all(frame)
                if self._fsync_enabled:
                    self._fsync_fn(self._fd)
            except OSError as exc:
                self._rollback(size_before)
                raise AppendFailedError(
                    "event could not be made durable; not stored"
                ) from exc
            # Index only after durability: an offset handed to a
            # client must always be readable back.
            self._index.add(
                offset=record.offset,
                tenant_id=tenant_id,
                idempotency_key=idempotency_key,
                file_position=size_before,
                frame_length=len(frame),
            )
            self._size = size_before + len(frame)
            return AppendResult(offset=record.offset, duplicate=False)

    def _write_all(self, frame: bytes) -> None:
        view = memoryview(frame)
        while view:
            written = os.write(self._fd, view)
            if written == 0:
                raise OSError("short write to event log")
            view = view[written:]

    def _rollback(self, size_before: int) -> None:
        """Remove a partially written / unsynced frame.

        If the truncate itself fails, file state is unknown: refuse
        further appends rather than write after possible garbage
        (a restart's recovery truncates the torn tail). A failed
        fsync of the truncation is not fatal — the next successful
        append fsyncs the whole file, and a crash before that just
        leaves a torn tail for recovery, with no acknowledged record
        at risk either way."""
        try:
            os.ftruncate(self._fd, size_before)
        except OSError:
            self._broken = True
            return
        if self._fsync_enabled:
            try:
                self._fsync_fn(self._fd)
            except OSError:
                pass

    # -- reads ----------------------------------------------------------

    def replay(
        self,
        from_offset: int = 0,
        limit: int = 100,
        tenant_id: str | None = None,
    ) -> list[LogRecord]:
        """Records with offset >= ``from_offset``, ascending.

        This is the consumer primitive: remember the last offset you
        processed, resume from last + 1 after any restart.
        """
        if from_offset < 0:
            raise ValueError("from_offset must be >= 0")
        if limit < 1:
            raise ValueError("limit must be >= 1")
        with self._lock:
            self._ensure_open()
            entries = self._index.entries_from(
                from_offset, limit, tenant_id
            )
            return [self._read_entry(e) for e in entries]

    def latest(
        self, limit: int = 10, tenant_id: str | None = None
    ) -> list[LogRecord]:
        if limit < 1:
            raise ValueError("limit must be >= 1")
        with self._lock:
            self._ensure_open()
            entries = self._index.latest_entries(limit, tenant_id)
            return [self._read_entry(e) for e in entries]

    def count(self, tenant_id: str | None = None) -> int:
        with self._lock:
            return self._index.count(tenant_id)

    def _read_entry(self, entry) -> LogRecord:
        frame = os.pread(
            self._fd, entry.frame_length, entry.file_position
        )
        decoded = decode_frame(frame, entry.file_position)
        if not isinstance(decoded, LogRecord) or (
            decoded.offset != entry.offset
        ):
            # The index and file disagree — disk corruption after
            # startup, or a bug. Fail loudly; never serve a record
            # under the wrong offset.
            raise EventLogError(
                f"indexed offset {entry.offset} does not match the "
                "record stored at its file position"
            )
        return decoded

    # -- maintenance ----------------------------------------------------

    def compact(self, keep_from_offset: int) -> CompactionResult:
        """Drop records with offset < ``keep_from_offset``.

        Rewrites the file as checkpoint + surviving frames (copied
        byte-for-byte, offsets unchanged) via write-temp-then-rename,
        so a crash mid-compaction leaves either the old file or the
        new one, never a half-written mix.

        Warning that belongs in every runbook: dedupe memory for
        dropped records is forgotten. A client retrying an event
        older than the retention window will store it again under a
        new offset. Keep the window far longer than any client retry
        horizon (docs/event-log.md).
        """
        if keep_from_offset < 0:
            raise ValueError("keep_from_offset must be >= 0")
        with self._lock:
            self._ensure_open()
            entries = self._index.entries_from(
                0, self._index.total or 1
            )
            kept = [e for e in entries if e.offset >= keep_from_offset]
            dropped = len(entries) - len(kept)
            size_before = self._size
            if dropped == 0:
                return CompactionResult(
                    dropped_records=0,
                    kept_records=len(kept),
                    size_before=size_before,
                    size_after=size_before,
                    next_offset=self._index.next_offset,
                )

            tmp_path = self._path.with_name(
                f"{self._path.name}.compact-{os.getpid()}.tmp"
            )
            try:
                tmp_fd = os.open(
                    tmp_path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY,
                    0o600,
                )
                try:
                    checkpoint = encode_checkpoint(
                        Checkpoint(
                            next_offset=self._index.next_offset
                        )
                    )
                    os.write(tmp_fd, checkpoint)
                    for entry in kept:
                        frame = os.pread(
                            self._fd,
                            entry.frame_length,
                            entry.file_position,
                        )
                        view = memoryview(frame)
                        while view:
                            view = view[os.write(tmp_fd, view):]
                    if self._fsync_enabled:
                        self._fsync_fn(tmp_fd)
                finally:
                    os.close(tmp_fd)
                os.replace(tmp_path, self._path)
                self._fsync_dir()
            except OSError as exc:
                tmp_path.unlink(missing_ok=True)
                raise AppendFailedError(
                    "compaction failed; original log untouched"
                ) from exc

            # Reopen on the new file and rebuild the index by the
            # same scan recovery uses — compaction validates itself.
            os.close(self._fd)
            self._fd = os.open(
                self._path, os.O_RDWR | os.O_APPEND, 0o600
            )
            scan = scan_fd(self._fd)
            if scan.problem is not None or scan.records != len(kept):
                self._broken = True
                raise EventLogError(
                    "compacted log failed validation on reopen: "
                    f"{scan.problem or 'record count mismatch'}"
                )
            self._index = scan.index
            self._size = scan.valid_bytes
            return CompactionResult(
                dropped_records=dropped,
                kept_records=len(kept),
                size_before=size_before,
                size_after=self._size,
                next_offset=self._index.next_offset,
            )

    # -- lifecycle / stats ----------------------------------------------

    def stats(self) -> LogStats:
        with self._lock:
            return LogStats(
                mode="file",
                durable=True,
                records=self._index.total,
                next_offset=self._index.next_offset,
                size_bytes=self._size,
                fsync=self._fsync_enabled,
                recovery=self._recovery,
            )

    @property
    def path(self) -> Path:
        return self._path

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                os.close(self._fd)

    def __enter__(self) -> "EventLog":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _ensure_open(self) -> None:
        if self._closed:
            raise LogClosedError("event log is closed")
        if self._broken:
            raise LogClosedError(
                "event log is broken after a failed rollback; "
                "restart the service to run recovery"
            )

    def _fsync_dir(self) -> None:
        if not self._fsync_enabled:
            return
        dir_fd = os.open(self._path.parent, os.O_RDONLY)
        try:
            self._fsync_fn(dir_fd)
        finally:
            os.close(dir_fd)
