"""On-disk record framing for the append-only event log.

Frame layout (all integers big-endian)::

    +-------------------+-------------------+----------------------+
    | payload length 4B | payload CRC32 4B  | JSON payload (UTF-8) |
    +-------------------+-------------------+----------------------+

Why length + CRC instead of newline-delimited JSON: a crash mid-write
leaves a torn tail, and recovery must find the exact byte where good
data ends. With NDJSON a torn final line is detectable, but a torn
write that happens to contain a newline is not. The length prefix
says how many bytes the writer intended; the CRC says whether those
bytes arrived intact. Together they make "truncate at the first bad
frame" a safe, mechanical recovery rule (ADR-0003).

Payloads are JSON objects with a version field so the format can
evolve without a flag day:

- event:      {"v":1, "type":"event", "offset":N, "tenant_id":...,
               "idempotency_key":..., "received_at_ms":...,
               "event": {...the telemetry event as accepted...}}
- checkpoint: {"v":1, "type":"checkpoint", "next_offset":N}
               written by compaction so offsets are never reused
               even if every event record is dropped.
"""
from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass
from typing import Any

from app.eventlog.errors import CorruptRecordError, RecordTooLargeError

HEADER = struct.Struct(">II")  # payload length, payload CRC32
HEADER_SIZE = HEADER.size
FORMAT_VERSION = 1

# Telemetry events are small (bounded fields, see TelemetryEvent).
# 1 MiB leaves generous headroom for tags while keeping a garbage
# length prefix from making recovery allocate unbounded memory.
MAX_PAYLOAD_BYTES = 1_048_576


@dataclass(frozen=True)
class LogRecord:
    """One stored event, as read back from the log."""

    offset: int
    tenant_id: str
    idempotency_key: str
    received_at_ms: int
    event: dict[str, Any]

    def to_payload(self) -> dict[str, Any]:
        return {
            "v": FORMAT_VERSION,
            "type": "event",
            "offset": self.offset,
            "tenant_id": self.tenant_id,
            "idempotency_key": self.idempotency_key,
            "received_at_ms": self.received_at_ms,
            "event": self.event,
        }


@dataclass(frozen=True)
class Checkpoint:
    """Compaction marker: offsets below ``next_offset`` may be gone,
    but no offset below it will ever be handed out again."""

    next_offset: int

    def to_payload(self) -> dict[str, Any]:
        return {
            "v": FORMAT_VERSION,
            "type": "checkpoint",
            "next_offset": self.next_offset,
        }


def encode_payload(payload: dict[str, Any]) -> bytes:
    """Frame one JSON payload: header + body, ready to append."""
    body = json.dumps(
        payload, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")
    if len(body) > MAX_PAYLOAD_BYTES:
        raise RecordTooLargeError(len(body), MAX_PAYLOAD_BYTES)
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return HEADER.pack(len(body), crc) + body


def encode_record(record: LogRecord) -> bytes:
    return encode_payload(record.to_payload())


def encode_checkpoint(checkpoint: Checkpoint) -> bytes:
    return encode_payload(checkpoint.to_payload())


def decode_frame(
    frame: bytes, file_position: int
) -> LogRecord | Checkpoint:
    """Validate and decode one complete frame.

    ``frame`` must be exactly one header + payload; the caller
    (recovery scan / indexed read) is responsible for slicing.
    Raises CorruptRecordError on any inconsistency — recovery treats
    the first such frame as the start of the torn tail.
    """
    if len(frame) < HEADER_SIZE:
        raise CorruptRecordError(file_position, "incomplete header")
    length, expected_crc = HEADER.unpack_from(frame)
    if length > MAX_PAYLOAD_BYTES:
        raise CorruptRecordError(
            file_position,
            f"payload length {length} exceeds limit "
            f"{MAX_PAYLOAD_BYTES}",
        )
    body = frame[HEADER_SIZE:]
    if len(body) != length:
        raise CorruptRecordError(
            file_position,
            f"frame truncated: header promises {length} payload "
            f"bytes, {len(body)} present",
        )
    if zlib.crc32(body) & 0xFFFFFFFF != expected_crc:
        raise CorruptRecordError(file_position, "CRC32 mismatch")
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise CorruptRecordError(
            file_position, "payload is not valid UTF-8 JSON"
        ) from None
    return payload_to_record(payload, file_position)


def payload_to_record(
    payload: Any, file_position: int
) -> LogRecord | Checkpoint:
    """Validate a decoded payload's shape. CRC proves the bytes are
    the ones written; this proves they mean something we understand
    (a future format version must fail here, not be half-read)."""
    if not isinstance(payload, dict):
        raise CorruptRecordError(file_position, "payload is not an object")
    if payload.get("v") != FORMAT_VERSION:
        raise CorruptRecordError(
            file_position,
            f"unsupported format version {payload.get('v')!r}",
        )
    kind = payload.get("type")
    if kind == "checkpoint":
        next_offset = payload.get("next_offset")
        if not _is_non_negative_int(next_offset):
            raise CorruptRecordError(
                file_position, "checkpoint next_offset invalid"
            )
        return Checkpoint(next_offset=next_offset)
    if kind != "event":
        raise CorruptRecordError(
            file_position, f"unknown record type {kind!r}"
        )

    offset = payload.get("offset")
    tenant_id = payload.get("tenant_id")
    idempotency_key = payload.get("idempotency_key")
    received_at_ms = payload.get("received_at_ms")
    event = payload.get("event")
    if not _is_non_negative_int(offset):
        raise CorruptRecordError(file_position, "event offset invalid")
    if not isinstance(tenant_id, str) or not tenant_id:
        raise CorruptRecordError(file_position, "tenant_id invalid")
    if not isinstance(idempotency_key, str) or not idempotency_key:
        raise CorruptRecordError(
            file_position, "idempotency_key invalid"
        )
    if not _is_non_negative_int(received_at_ms):
        raise CorruptRecordError(
            file_position, "received_at_ms invalid"
        )
    if not isinstance(event, dict):
        raise CorruptRecordError(file_position, "event is not an object")
    # The envelope duplicates tenant/idempotency so the index can be
    # rebuilt without trusting the inner event; if they disagree the
    # record was not written by this code and must not be indexed
    # under either identity.
    if event.get("tenant_id") != tenant_id:
        raise CorruptRecordError(
            file_position, "envelope tenant_id != event tenant_id"
        )
    if event.get("idempotency_key") != idempotency_key:
        raise CorruptRecordError(
            file_position,
            "envelope idempotency_key != event idempotency_key",
        )
    return LogRecord(
        offset=offset,
        tenant_id=tenant_id,
        idempotency_key=idempotency_key,
        received_at_ms=received_at_ms,
        event=event,
    )


def _is_non_negative_int(value: Any) -> bool:
    # bool is a subclass of int; True is not a valid offset.
    return isinstance(value, int) and not isinstance(value, bool) \
        and value >= 0
