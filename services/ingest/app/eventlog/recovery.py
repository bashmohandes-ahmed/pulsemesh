"""Startup recovery: scan the log, rebuild the index, find the tail.

Recovery rule (ADR-0003): frames are valid until the first one that
is incomplete, fails CRC, fails shape validation, or breaks offset
monotonicity. Everything from that byte on is a torn tail — the
remnant of a write interrupted by a crash, or corruption whose
framing can no longer be trusted. The writable open truncates there;
the read-only scan (CLI ``verify``) only reports.

Why not skip a bad frame and keep later ones? Once framing is lost
there is no reliable way to find the next frame boundary, and bytes
after corruption cannot be distinguished from a half-overwritten
record. Append-only logs (Kafka, WALs) all make this same choice:
the valid prefix is the truth.
"""
from __future__ import annotations

import os
from dataclasses import dataclass

from app.eventlog.errors import CorruptRecordError
from app.eventlog.index import LogIndex
from app.eventlog.record import (
    HEADER,
    HEADER_SIZE,
    MAX_PAYLOAD_BYTES,
    Checkpoint,
    LogRecord,
    decode_frame,
)


@dataclass(frozen=True)
class ScanResult:
    index: LogIndex
    valid_bytes: int    # offset just past the last valid frame
    total_bytes: int    # file size when scanned
    records: int        # event records recovered (checkpoints excluded)
    problem: str | None  # why scanning stopped early, if it did

    @property
    def torn_bytes(self) -> int:
        return self.total_bytes - self.valid_bytes


def scan_fd(fd: int) -> ScanResult:
    """Scan an open log file descriptor from byte 0. Read-only: this
    never truncates, so the CLI can verify a live file safely."""
    total = os.fstat(fd).st_size
    index = LogIndex()
    position = 0
    records = 0
    last_offset = -1

    while position < total:
        remaining = total - position
        if remaining < HEADER_SIZE:
            return _stopped(
                index, position, total, records,
                f"incomplete header ({remaining} of {HEADER_SIZE} "
                "bytes) — torn write",
            )
        header = os.pread(fd, HEADER_SIZE, position)
        length, _crc = HEADER.unpack(header)
        if length > MAX_PAYLOAD_BYTES:
            return _stopped(
                index, position, total, records,
                f"payload length {length} exceeds limit "
                f"{MAX_PAYLOAD_BYTES}",
            )
        frame_length = HEADER_SIZE + length
        if frame_length > remaining:
            return _stopped(
                index, position, total, records,
                f"frame truncated: {frame_length} bytes promised, "
                f"{remaining} present — torn write",
            )
        frame = os.pread(fd, frame_length, position)
        try:
            decoded = decode_frame(frame, position)
        except CorruptRecordError as exc:
            return _stopped(index, position, total, records, exc.reason)

        if isinstance(decoded, Checkpoint):
            if decoded.next_offset <= last_offset:
                return _stopped(
                    index, position, total, records,
                    "checkpoint next_offset does not advance past "
                    "the last event offset",
                )
            index.note_checkpoint(decoded.next_offset)
        else:
            problem = _check_event(decoded, last_offset, index)
            if problem is not None:
                return _stopped(index, position, total, records, problem)
            index.add(
                offset=decoded.offset,
                tenant_id=decoded.tenant_id,
                idempotency_key=decoded.idempotency_key,
                file_position=position,
                frame_length=frame_length,
            )
            last_offset = decoded.offset
            records += 1
        position += frame_length

    return ScanResult(
        index=index,
        valid_bytes=position,
        total_bytes=total,
        records=records,
        problem=None,
    )


def _check_event(
    record: LogRecord, last_offset: int, index: LogIndex
) -> str | None:
    if record.offset <= last_offset:
        return (
            f"offset {record.offset} does not advance past "
            f"{last_offset}"
        )
    # A duplicate (tenant, key) pair inside the file means the writer
    # stored a retry — this code never does, so the file was not
    # written by it (or was tampered with). Stop rather than guess
    # which copy downstream consumers should see.
    if index.duplicate_offset(
        record.tenant_id, record.idempotency_key
    ) is not None:
        return (
            "duplicate (tenant_id, idempotency_key) already stored "
            f"for tenant {record.tenant_id!r}"
        )
    return None


def _stopped(
    index: LogIndex,
    valid_bytes: int,
    total: int,
    records: int,
    problem: str,
) -> ScanResult:
    return ScanResult(
        index=index,
        valid_bytes=valid_bytes,
        total_bytes=total,
        records=records,
        problem=problem,
    )
