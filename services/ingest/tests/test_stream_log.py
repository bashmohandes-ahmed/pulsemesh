"""Partitioned log: per-key ordering, dense offsets, honest dedupe."""
import threading

import pytest

from app.stream import PartitionedLog
from app.stream.errors import (
    InvalidPartitionKeyError,
    OffsetOutOfRangeError,
    UnknownPartitionError,
)


def test_append_returns_partition_and_offset():
    log = PartitionedLog(4)
    receipt = log.append("tenant-a", "device-1", {"temp": 21})
    assert receipt.partition == log.partition_for("tenant-a", "device-1")
    assert receipt.offset == 0
    assert receipt.duplicate is False
    assert receipt.record.value == {"temp": 21}


def test_offsets_are_dense_per_partition():
    log = PartitionedLog(1)  # one partition: every append lands together
    offsets = [log.append("t", f"d-{i}", i).offset for i in range(10)]
    assert offsets == list(range(10))
    assert log.high_watermark(0) == 10


def test_per_key_ordering_preserved_among_other_keys():
    log = PartitionedLog(8)
    for i in range(50):
        log.append("tenant-a", "device-1", i)
        log.append("tenant-a", f"other-{i}", "noise")
        log.append("tenant-b", "device-1", "other tenant, same device id")
    partition = log.partition_for("tenant-a", "device-1")
    records = log.fetch(partition, 0, limit=10_000)
    mine = [
        r.value
        for r in records
        if r.tenant_id == "tenant-a" and r.source_key == "device-1"
    ]
    assert mine == list(range(50))


def test_fetch_respects_from_offset_and_limit():
    log = PartitionedLog(1)
    for i in range(10):
        log.append("t", "d", i)
    assert [r.value for r in log.fetch(0, 3, limit=4)] == [3, 4, 5, 6]
    assert [r.value for r in log.fetch(0, 8, limit=100)] == [8, 9]


def test_fetch_at_high_watermark_is_empty_not_an_error():
    log = PartitionedLog(1)
    log.append("t", "d", "only")
    assert log.fetch(0, 1) == ()


def test_fetch_beyond_high_watermark_raises():
    log = PartitionedLog(1)
    log.append("t", "d", "only")
    with pytest.raises(OffsetOutOfRangeError) as excinfo:
        log.fetch(0, 2)
    assert excinfo.value.high_watermark == 1


@pytest.mark.parametrize("bad_offset", [-1, True, 1.5, "0"])
def test_fetch_rejects_bad_offsets(bad_offset):
    with pytest.raises(ValueError):
        PartitionedLog(1).fetch(0, bad_offset)


@pytest.mark.parametrize("bad_limit", [0, -5, True, "10"])
def test_fetch_rejects_bad_limits(bad_limit):
    with pytest.raises(ValueError):
        PartitionedLog(1).fetch(0, 0, limit=bad_limit)


@pytest.mark.parametrize("bad_partition", [-1, 4, True, "0"])
def test_unknown_partition_rejected(bad_partition):
    log = PartitionedLog(4)
    with pytest.raises(UnknownPartitionError):
        log.fetch(bad_partition, 0)
    with pytest.raises(UnknownPartitionError):
        log.high_watermark(bad_partition)


def test_global_sequence_increases_across_partitions():
    log = PartitionedLog(16)
    sequences = [
        log.append("t", f"device-{i}", i).record.sequence for i in range(100)
    ]
    assert sequences == list(range(100))
    assert log.total_records == 100


def test_partition_sizes_sum_to_total():
    log = PartitionedLog(8)
    for i in range(200):
        log.append("t", f"device-{i % 37}", i)
    assert sum(log.partition_sizes()) == 200
    assert len(log.partition_sizes()) == 8


def test_idempotent_retry_returns_original_and_stores_nothing():
    log = PartitionedLog(4)
    first = log.append("t", "d", {"v": 1}, idempotency_key="req-1")
    retry = log.append("t", "d", {"v": 1}, idempotency_key="req-1")
    assert retry.duplicate is True
    assert retry.record is first.record
    assert log.total_records == 1


def test_idempotency_keys_are_scoped_per_tenant():
    log = PartitionedLog(4)
    log.append("tenant-a", "d", 1, idempotency_key="req-1")
    other = log.append("tenant-b", "d", 2, idempotency_key="req-1")
    assert other.duplicate is False
    assert log.total_records == 2


def test_appends_without_idempotency_key_always_store():
    log = PartitionedLog(1)
    log.append("t", "d", "same value")
    log.append("t", "d", "same value")
    assert log.total_records == 2


def test_invalid_idempotency_key_rejected():
    with pytest.raises(InvalidPartitionKeyError):
        PartitionedLog(1).append("t", "d", 1, idempotency_key="  ")


def test_mapping_value_is_copied_on_append():
    log = PartitionedLog(1)
    payload = {"temp": 21}
    log.append("t", "d", payload)
    payload["temp"] = 999  # producer mutates its dict after sending
    assert log.fetch(0, 0)[0].value == {"temp": 21}


def test_concurrent_appends_keep_offsets_dense_and_unique():
    log = PartitionedLog(4)
    threads, per_thread = 8, 250

    def produce(worker: int) -> None:
        for i in range(per_thread):
            log.append("t", f"device-{worker}", i)

    workers = [threading.Thread(target=produce, args=(w,)) for w in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()

    assert log.total_records == threads * per_thread
    for partition in range(4):
        records = log.fetch(partition, 0, limit=threads * per_thread)
        assert [r.offset for r in records] == list(range(len(records)))
    # Each device's records stayed in that producer's send order.
    for worker in range(threads):
        partition = log.partition_for("t", f"device-{worker}")
        values = [
            r.value
            for r in log.fetch(partition, 0, limit=threads * per_thread)
            if r.source_key == f"device-{worker}"
        ]
        assert values == list(range(per_thread))
