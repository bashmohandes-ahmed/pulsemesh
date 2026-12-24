"""Ingest counters: exact under concurrency, snapshot is a copy."""
import threading

from app.metrics import IngestMetrics


def test_counters_track_each_outcome():
    metrics = IngestMetrics()
    metrics.record_accepted(duplicate=False)
    metrics.record_accepted(duplicate=True)
    metrics.record_rejected(3)
    metrics.record_batch(10)
    metrics.record_saturated()
    metrics.record_storage_error()
    snap = metrics.snapshot()
    assert snap.events_accepted_total == 1
    assert snap.events_duplicate_total == 1
    assert snap.events_rejected_total == 3
    assert snap.batches_total == 1
    assert snap.batch_items_total == 10
    assert snap.saturated_total == 1
    assert snap.storage_errors_total == 1


def test_snapshot_does_not_move_afterwards():
    metrics = IngestMetrics()
    before = metrics.snapshot()
    metrics.record_accepted(duplicate=False)
    assert before.events_accepted_total == 0
    assert metrics.snapshot().events_accepted_total == 1


def test_concurrent_increments_are_not_lost():
    metrics = IngestMetrics()

    def hammer():
        for _ in range(500):
            metrics.record_accepted(duplicate=False)

    threads = [threading.Thread(target=hammer) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert metrics.snapshot().events_accepted_total == 4000
