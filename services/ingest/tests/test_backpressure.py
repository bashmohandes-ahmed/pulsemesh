"""Admission gate: bounds, queueing, timeout, release semantics."""
import threading
import time

import pytest

from app.backpressure import AdmissionGate


def test_admits_up_to_max_inflight_then_rejects_without_queue():
    gate = AdmissionGate(max_inflight=2, max_queue=0, queue_wait_seconds=0)
    a, b = gate.acquire(), gate.acquire()
    assert a is not None and b is not None
    assert gate.acquire() is None
    stats = gate.stats()
    assert (stats.inflight, stats.rejected_total) == (2, 1)
    a.release()
    assert gate.acquire() is not None


def test_release_is_idempotent_and_never_over_admits():
    gate = AdmissionGate(max_inflight=1, max_queue=0, queue_wait_seconds=0)
    lease = gate.acquire()
    lease.release()
    lease.release()  # must not free a second, phantom slot
    held = gate.acquire()
    assert held is not None
    assert gate.acquire() is None
    assert gate.stats().inflight == 1


def test_lease_context_manager_releases_on_exception():
    gate = AdmissionGate(max_inflight=1, max_queue=0, queue_wait_seconds=0)
    with pytest.raises(RuntimeError):
        with gate.acquire():
            raise RuntimeError("boom")
    assert gate.stats().inflight == 0
    assert gate.acquire() is not None


def test_queued_writer_is_admitted_when_a_slot_frees():
    gate = AdmissionGate(max_inflight=1, max_queue=1, queue_wait_seconds=5)
    held = gate.acquire()
    admitted = []

    def waiter():
        lease = gate.acquire()
        admitted.append(lease)
        if lease is not None:
            lease.release()

    thread = threading.Thread(target=waiter)
    thread.start()
    # Wait until the waiter is actually queued, then free the slot.
    deadline = time.monotonic() + 2
    while gate.stats().queued != 1 and time.monotonic() < deadline:
        time.sleep(0.005)
    assert gate.stats().queued == 1
    held.release()
    thread.join(timeout=2)
    assert len(admitted) == 1 and admitted[0] is not None
    assert gate.stats().timed_out_total == 0


def test_queue_full_rejects_immediately_even_with_wait_budget():
    gate = AdmissionGate(max_inflight=1, max_queue=1, queue_wait_seconds=5)
    held = gate.acquire()
    waiter = threading.Thread(target=lambda: gate.acquire())
    waiter.start()
    deadline = time.monotonic() + 2
    while gate.stats().queued != 1 and time.monotonic() < deadline:
        time.sleep(0.005)
    started = time.monotonic()
    assert gate.acquire() is None
    assert time.monotonic() - started < 1  # did not wait
    assert gate.stats().rejected_total == 1
    held.release()
    waiter.join(timeout=2)


def test_wait_budget_expiry_counts_as_timeout_not_rejection():
    gate = AdmissionGate(
        max_inflight=1, max_queue=4, queue_wait_seconds=0.05
    )
    held = gate.acquire()
    started = time.monotonic()
    assert gate.acquire() is None
    elapsed = time.monotonic() - started
    assert 0.04 <= elapsed < 2
    stats = gate.stats()
    assert stats.timed_out_total == 1
    assert stats.rejected_total == 0
    assert stats.queued == 0  # waiter cleaned up after itself
    held.release()


def test_concurrent_writers_never_exceed_the_bound():
    gate = AdmissionGate(max_inflight=3, max_queue=64, queue_wait_seconds=5)
    lock = threading.Lock()
    current = peak = 0

    def worker():
        nonlocal current, peak
        with gate.acquire() as lease:
            assert lease is not None
            with lock:
                current += 1
                peak = max(peak, current)
            time.sleep(0.01)
            with lock:
                current -= 1

    threads = [threading.Thread(target=worker) for _ in range(24)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    assert peak <= 3
    assert gate.stats().admitted_total == 24
    assert gate.stats().inflight == 0


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_inflight": 0, "max_queue": 0, "queue_wait_seconds": 0},
        {"max_inflight": 1, "max_queue": -1, "queue_wait_seconds": 0},
        {"max_inflight": 1, "max_queue": 0, "queue_wait_seconds": -0.1},
    ],
)
def test_invalid_gate_configuration_fails_loudly(kwargs):
    with pytest.raises(ValueError):
        AdmissionGate(**kwargs)
