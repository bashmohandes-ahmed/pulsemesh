"""Frame encoding/decoding: the bytes recovery will judge."""
import struct
import zlib

import pytest

from app.eventlog.errors import CorruptRecordError, RecordTooLargeError
from app.eventlog.record import (
    HEADER,
    MAX_PAYLOAD_BYTES,
    Checkpoint,
    LogRecord,
    decode_frame,
    encode_checkpoint,
    encode_payload,
    encode_record,
)


def record(offset=0, tenant="acme", key="k-1"):
    return LogRecord(
        offset=offset,
        tenant_id=tenant,
        idempotency_key=key,
        received_at_ms=1_700_000_000_000,
        event={
            "tenant_id": tenant,
            "idempotency_key": key,
            "device_id": "sensor-1",
            "kind": "metric",
            "name": "cpu.load",
            "value": 0.42,
            "ts_ms": 1_700_000_000_000,
            "tags": {},
        },
    )


def test_event_frame_round_trips():
    original = record(offset=7)
    assert decode_frame(encode_record(original), 0) == original


def test_checkpoint_frame_round_trips():
    frame = encode_checkpoint(Checkpoint(next_offset=1234))
    assert decode_frame(frame, 0) == Checkpoint(next_offset=1234)


def test_crc_mismatch_is_corruption():
    frame = bytearray(encode_record(record()))
    frame[-1] ^= 0xFF  # flip a payload bit, keep the header
    with pytest.raises(CorruptRecordError, match="CRC32"):
        decode_frame(bytes(frame), 0)


def test_truncated_frame_is_corruption():
    frame = encode_record(record())
    with pytest.raises(CorruptRecordError, match="truncated"):
        decode_frame(frame[:-3], 0)
    with pytest.raises(CorruptRecordError, match="incomplete header"):
        decode_frame(frame[:4], 0)


def test_absurd_length_prefix_is_corruption_not_allocation():
    # A torn write can leave any bytes in the length field; recovery
    # must reject them by limit, not try to read 4 GiB.
    header = HEADER.pack(MAX_PAYLOAD_BYTES + 1, 0)
    with pytest.raises(CorruptRecordError, match="exceeds limit"):
        decode_frame(header, 0)


def test_oversized_event_rejected_at_encode():
    big = record()
    big.event["tags"] = {"blob": "x" * MAX_PAYLOAD_BYTES}
    with pytest.raises(RecordTooLargeError):
        encode_record(big)


def test_non_json_payload_is_corruption():
    body = b"this is not json"
    frame = HEADER.pack(len(body), zlib.crc32(body) & 0xFFFFFFFF) + body
    with pytest.raises(CorruptRecordError, match="not valid"):
        decode_frame(frame, 0)


@pytest.mark.parametrize(
    "payload,match",
    [
        ({"v": 2, "type": "event"}, "format version"),
        ({"v": 1, "type": "mystery"}, "unknown record type"),
        ({"v": 1, "type": "checkpoint", "next_offset": -1},
         "next_offset"),
        ({"v": 1, "type": "checkpoint", "next_offset": True},
         "next_offset"),
    ],
)
def test_invalid_payload_shapes_are_corruption(payload, match):
    with pytest.raises(CorruptRecordError, match=match):
        decode_frame(encode_payload(payload), 0)


def test_envelope_must_match_inner_event():
    payload = record().to_payload()
    payload["tenant_id"] = "globex"  # envelope lies about the event
    with pytest.raises(CorruptRecordError, match="tenant_id"):
        decode_frame(encode_payload(payload), 0)

    payload = record().to_payload()
    payload["idempotency_key"] = "other-key"
    with pytest.raises(CorruptRecordError, match="idempotency_key"):
        decode_frame(encode_payload(payload), 0)


def test_header_is_length_then_crc_big_endian():
    frame = encode_record(record())
    length, crc = struct.unpack(">II", frame[:8])
    assert length == len(frame) - 8
    assert crc == zlib.crc32(frame[8:]) & 0xFFFFFFFF
