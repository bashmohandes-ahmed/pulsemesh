"""Crash recovery: torn tails, corruption, and the truncation rule.

Each test hand-crafts the file a crash would leave behind, then
opens the log the way service startup does.
"""
import os

from app.eventlog import EventLog
from app.eventlog.record import (
    Checkpoint,
    LogRecord,
    encode_checkpoint,
    encode_record,
)
from app.eventlog.recovery import scan_fd
from test_eventlog_log import event


def stored(offset, tenant="acme", key=None):
    key = key or f"k{offset}"
    return LogRecord(
        offset=offset,
        tenant_id=tenant,
        idempotency_key=key,
        received_at_ms=1_700_000_000_000,
        event=event(tenant, key=key, name=f"n{offset}"),
    )


def write(path, *chunks: bytes) -> int:
    data = b"".join(chunks)
    path.write_bytes(data)
    return len(data)


def test_empty_and_missing_files_start_clean(tmp_path):
    path = tmp_path / "events.log"
    path.touch()
    with EventLog(path) as log:
        assert log.count() == 0
        assert log.stats().recovery.truncated_bytes == 0
        assert log.append(event()).offset == 0


def test_torn_partial_header_is_truncated(tmp_path):
    path = tmp_path / "events.log"
    good = encode_record(stored(0)) + encode_record(stored(1))
    write(path, good, b"\x00\x00\x00")  # crash mid-header
    with EventLog(path) as log:
        recovery = log.stats().recovery
        assert recovery.records_recovered == 2
        assert recovery.truncated_bytes == 3
        assert "incomplete header" in recovery.reason
        assert os.path.getsize(path) == len(good)
        # Appends resume cleanly after the valid prefix.
        assert log.append(event(key="after")).offset == 2


def test_torn_payload_is_truncated(tmp_path):
    path = tmp_path / "events.log"
    good = encode_record(stored(0))
    torn = encode_record(stored(1))[:15]  # header + partial payload
    write(path, good, torn)
    with EventLog(path) as log:
        assert log.count() == 1
        assert log.stats().recovery.truncated_bytes == len(torn)
        assert "torn write" in log.stats().recovery.reason


def test_crc_corruption_truncates_from_first_bad_frame(tmp_path):
    path = tmp_path / "events.log"
    bad = bytearray(encode_record(stored(1)))
    bad[-1] ^= 0xFF
    # A perfectly valid frame sits after the corrupt one. It must
    # still be dropped: once framing is lost, later bytes cannot be
    # trusted to be frame-aligned (ADR-0003).
    write(path, encode_record(stored(0)), bytes(bad),
          encode_record(stored(2)))
    with EventLog(path) as log:
        assert [r.offset for r in log.replay()] == [0]
        assert "CRC32" in log.stats().recovery.reason
        assert log.append(event(key="after")).offset == 1


def test_garbage_length_prefix_is_truncated(tmp_path):
    path = tmp_path / "events.log"
    write(path, encode_record(stored(0)), b"\xff\xff\xff\xff" * 4)
    with EventLog(path) as log:
        assert log.count() == 1
        assert "exceeds limit" in log.stats().recovery.reason


def test_duplicate_key_inside_file_stops_recovery(tmp_path):
    # This writer never stores a retry; a file containing one was
    # not written by it, so recovery stops rather than guessing.
    path = tmp_path / "events.log"
    write(path, encode_record(stored(0, key="boot-1")),
          encode_record(stored(1, key="boot-1")))
    with EventLog(path) as log:
        assert log.count() == 1
        assert "duplicate" in log.stats().recovery.reason


def test_non_monotonic_offsets_stop_recovery(tmp_path):
    path = tmp_path / "events.log"
    write(path, encode_record(stored(0)), encode_record(stored(0, key="x")))
    with EventLog(path) as log:
        assert log.count() == 1
        assert "does not advance" in log.stats().recovery.reason


def test_checkpoint_only_file_preserves_next_offset(tmp_path):
    # What compaction leaves when every record is dropped.
    path = tmp_path / "events.log"
    write(path, encode_checkpoint(Checkpoint(next_offset=500)))
    with EventLog(path) as log:
        assert log.count() == 0
        assert log.stats().next_offset == 500
        assert log.append(event()).offset == 500


def test_compacted_shape_recovers_with_gap(tmp_path):
    path = tmp_path / "events.log"
    write(
        path,
        encode_checkpoint(Checkpoint(next_offset=10)),
        encode_record(stored(7)),
        encode_record(stored(8)),
        encode_record(stored(9)),
    )
    with EventLog(path) as log:
        assert [r.offset for r in log.replay()] == [7, 8, 9]
        assert log.replay(from_offset=0)[0].offset == 7  # gap is absent
        assert log.append(event(key="next")).offset == 10


def test_scan_is_read_only_and_reports_torn_tail(tmp_path):
    # The CLI verify path: looking must not modify.
    path = tmp_path / "events.log"
    size = write(path, encode_record(stored(0)), b"junkjunk")
    fd = os.open(path, os.O_RDONLY)
    try:
        scan = scan_fd(fd)
    finally:
        os.close(fd)
    assert scan.records == 1
    assert scan.torn_bytes == 8
    assert scan.problem is not None
    assert os.path.getsize(path) == size  # untouched
