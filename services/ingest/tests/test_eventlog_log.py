"""Append/replay/dedupe/compact behaviour, for both log backends.

The file and memory logs share a contract; parametrising over both
is what keeps developer mode honest. File-only guarantees (restart,
fsync, rollback) are tested separately below.
"""
import os
import stat
from concurrent.futures import ThreadPoolExecutor

import pytest

from app.eventlog import EventLog, MemoryEventLog
from app.eventlog.errors import AppendFailedError, LogClosedError


def event(tenant="acme", key=None, name="cpu.load"):
    return {
        "tenant_id": tenant,
        "device_id": "sensor-1",
        "kind": "metric",
        "name": name,
        "value": 0.42,
        "ts_ms": 1_700_000_000_000,
        "tags": {},
        "idempotency_key": key or f"key-{name}",
    }


@pytest.fixture(params=["memory", "file"])
def log(request, tmp_path):
    if request.param == "memory":
        instance = MemoryEventLog()
    else:
        instance = EventLog(tmp_path / "events.log")
    yield instance
    instance.close()


# --- shared contract ------------------------------------------------------

def test_offsets_are_monotonic_from_zero(log):
    results = [log.append(event(key=f"k{i}")) for i in range(5)]
    assert [r.offset for r in results] == [0, 1, 2, 3, 4]
    assert all(not r.duplicate for r in results)
    assert log.stats().next_offset == 5
    assert log.count() == 5


def test_duplicate_returns_original_offset_and_stores_once(log):
    first = log.append(event(key="boot-1"))
    retry = log.append(event(key="boot-1", name="different-name"))
    assert retry.duplicate is True
    assert retry.offset == first.offset
    assert log.count() == 1
    # The stored record is the first delivery, not the retry.
    assert log.replay()[0].event["name"] == "cpu.load"


def test_idempotency_keys_are_scoped_per_tenant(log):
    a = log.append(event("acme", key="boot-1"))
    g = log.append(event("globex", key="boot-1"))
    assert not a.duplicate and not g.duplicate
    assert a.offset != g.offset
    assert log.count("acme") == 1
    assert log.count("globex") == 1
    assert log.count("nobody") == 0


def test_replay_from_offset_with_limit_and_tenant_filter(log):
    for i in range(6):
        log.append(event("acme" if i % 2 == 0 else "globex",
                         key=f"k{i}", name=f"n{i}"))
    assert [r.offset for r in log.replay()] == list(range(6))
    assert [r.offset for r in log.replay(from_offset=4)] == [4, 5]
    assert [r.offset for r in log.replay(from_offset=1, limit=2)] == [1, 2]
    acme = log.replay(tenant_id="acme")
    assert [r.offset for r in acme] == [0, 2, 4]
    assert all(r.tenant_id == "acme" for r in acme)
    assert log.replay(from_offset=999) == []


def test_latest_returns_newest_in_ascending_order(log):
    for i in range(5):
        log.append(event(key=f"k{i}", name=f"n{i}"))
    log.append(event("globex", key="g0", name="g0"))
    assert [r.event["name"] for r in log.latest(3)] == ["n3", "n4", "g0"]
    assert [r.event["name"] for r in log.latest(2, "acme")] == ["n3", "n4"]
    assert len(log.latest(100)) == 6  # limit above size is fine


def test_replay_and_latest_validate_arguments(log):
    with pytest.raises(ValueError):
        log.replay(from_offset=-1)
    with pytest.raises(ValueError):
        log.replay(limit=0)
    with pytest.raises(ValueError):
        log.latest(0)
    with pytest.raises(ValueError):
        log.compact(-1)


def test_compact_drops_prefix_keeps_offsets_and_next_offset(log):
    for i in range(10):
        log.append(event(key=f"k{i}", name=f"n{i}"))
    result = log.compact(keep_from_offset=7)
    assert result.dropped_records == 7
    assert result.kept_records == 3
    assert result.next_offset == 10
    assert [r.offset for r in log.replay()] == [7, 8, 9]
    # New appends continue past the high-water mark, never reuse 0..6.
    assert log.append(event(key="new")).offset == 10
    # Compacting again with nothing to drop is a no-op.
    assert log.compact(keep_from_offset=7).dropped_records == 0


def test_compact_everything_still_never_reuses_offsets(log):
    for i in range(3):
        log.append(event(key=f"k{i}"))
    log.compact(keep_from_offset=3)
    assert log.count() == 0
    assert log.append(event(key="fresh")).offset == 3


def test_closed_log_refuses_appends_and_reads(log):
    log.append(event())
    log.close()
    with pytest.raises(LogClosedError):
        log.append(event(key="late"))
    with pytest.raises(LogClosedError):
        log.replay()
    log.close()  # closing twice is harmless


def test_concurrent_appends_get_unique_offsets(log):
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(
            pool.map(lambda i: log.append(event(key=f"k{i}")), range(200))
        )
    assert sorted(r.offset for r in results) == list(range(200))
    assert log.count() == 200


# --- file-only guarantees ---------------------------------------------------

def test_restart_recovers_records_and_dedupe(tmp_path):
    path = tmp_path / "events.log"
    with EventLog(path) as first:
        first.append(event(key="boot-1"))
        first.append(event("globex", key="boot-1"))
    with EventLog(path) as second:
        stats = second.stats()
        assert stats.durable is True
        assert stats.records == 2
        assert stats.next_offset == 2
        assert stats.recovery.records_recovered == 2
        assert stats.recovery.truncated_bytes == 0
        # A retry arriving after the restart is still a duplicate,
        # answered with the original offset.
        retry = second.append(event(key="boot-1"))
        assert retry.duplicate is True and retry.offset == 0
        assert second.append(event(key="next")).offset == 2


def test_parent_directories_created_and_file_is_private(tmp_path):
    path = tmp_path / "deep" / "nested" / "events.log"
    with EventLog(path) as log:
        log.append(event())
    assert path.exists()
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600


def test_fsync_before_ack_and_can_be_disabled(tmp_path):
    syncs = []
    with EventLog(
        tmp_path / "a.log", fsync_fn=lambda fd: syncs.append(fd)
    ) as log:
        before = len(syncs)
        log.append(event())
        assert len(syncs) == before + 1  # exactly one sync per ack

    syncs.clear()
    with EventLog(
        tmp_path / "b.log", fsync=False,
        fsync_fn=lambda fd: syncs.append(fd),
    ) as log:
        log.append(event())
        assert log.stats().fsync is False
    assert syncs == []


def test_failed_fsync_rolls_back_and_retry_reuses_offset(tmp_path):
    path = tmp_path / "events.log"
    failing = {"on": False}

    def flaky_fsync(fd):
        if failing["on"]:
            raise OSError("disk on fire")
        os.fsync(fd)

    with EventLog(path, fsync_fn=flaky_fsync) as log:
        log.append(event(key="ok"))
        size_after_ok = log.stats().size_bytes
        failing["on"] = True
        with pytest.raises(AppendFailedError):
            log.append(event(key="doomed"))
        # Not stored, not indexed, file rolled back to the last
        # acknowledged byte.
        assert log.count() == 1
        assert log.stats().size_bytes == size_after_ok
        assert os.path.getsize(path) == size_after_ok
        failing["on"] = False
        retry = log.append(event(key="doomed"))
        assert retry.duplicate is False and retry.offset == 1
    # And the recovered file contains exactly the two acked events.
    with EventLog(path) as log:
        assert [r.idempotency_key for r in log.replay()] == ["ok", "doomed"]


def test_unrecoverable_rollback_marks_log_broken(tmp_path, monkeypatch):
    path = tmp_path / "events.log"
    failing = {"on": False}

    def flaky_fsync(fd):
        if failing["on"]:
            raise OSError("disk gone")
        os.fsync(fd)

    def broken_truncate(fd, length):
        raise OSError("cannot truncate")

    log = EventLog(path, fsync_fn=flaky_fsync)
    log.append(event(key="ok"))
    failing["on"] = True
    # Rollback truncate fails too: file state is now unknown.
    monkeypatch.setattr(os, "ftruncate", broken_truncate)
    with pytest.raises(AppendFailedError):
        log.append(event(key="doomed"))
    monkeypatch.undo()
    # Refuse further appends instead of writing after possible
    # garbage. A restart runs recovery and truncates the torn tail.
    with pytest.raises(LogClosedError):
        log.append(event(key="later"))
    log.close()
    with EventLog(path) as recovered:
        # The doomed frame was fully written before fsync failed,
        # so recovery keeps it. That is the at-least-once contract:
        # a 503 means "unknown", and the client's retry with the
        # same idempotency key dedupes against this copy instead of
        # storing a second one.
        assert [r.idempotency_key for r in recovered.replay()] == [
            "ok", "doomed",
        ]
        retry = recovered.append(event(key="doomed"))
        assert retry.duplicate is True and retry.offset == 1
