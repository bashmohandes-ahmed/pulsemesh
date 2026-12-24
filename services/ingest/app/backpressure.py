"""Bounded admission control for ingest writes (Day 4, ADR-0004).

The event log appends under one lock and fsyncs before acking, so
write throughput has a hard ceiling no matter how many requests are
in flight. Accepting unbounded concurrency past that ceiling does
not add throughput; it adds queueing latency inside the process,
memory held by parked requests, and timeouts that make clients
retry work that was about to succeed. This gate makes the bound
explicit instead:

- at most ``max_inflight`` writes execute at once;
- at most ``max_queue`` further writes may wait, and only for
  ``queue_wait`` seconds — a short wait absorbs a reconnect burst,
  a long one just moves the client's timeout inside our process;
- anything beyond that is rejected immediately so the handler can
  answer 503 + ``Retry-After`` and the client backs off with its
  idempotency keys intact, which is safe by the Day 3 contract.

Reads (count/latest/replay) are not gated: they are served from the
in-memory index, hold no fsync, and gating them would let a write
flood take down the very endpoints operators use to see it.

The gate is per-process, like the rate limiter (ADR-0002): with N
replicas the effective bound is N x configured. That is the right
shape for protecting one process's log; a global bound belongs to
the load balancer / Week 2 partitioning, not here.
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable


@dataclass(frozen=True)
class GateStats:
    """Point-in-time gate state plus lifetime counters."""

    max_inflight: int
    max_queue: int
    inflight: int
    queued: int
    admitted_total: int
    rejected_total: int  # queue full: never waited
    timed_out_total: int  # waited the full budget, still no slot


class Lease:
    """One admitted write slot. Release is idempotent: a handler
    that releases in a ``finally`` and again on an error path must
    not hand the same slot out twice."""

    __slots__ = ("_gate", "_released")

    def __init__(self, gate: "AdmissionGate") -> None:
        self._gate = gate
        self._released = False

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._gate._release()

    def __enter__(self) -> "Lease":
        return self

    def __exit__(self, *exc) -> None:
        self.release()


class AdmissionGate:
    """Thread-safe bounded semaphore with a bounded waiting room.

    The clock is injectable for the same reason as the rate
    limiter's: wait/timeout behaviour should be testable without
    sleeping. (The condition wait itself uses real time via the
    timeout passed to ``Condition.wait``; the injected clock only
    decides deadlines, which keeps fake-clock tests honest about
    ordering while real waits stay short.)
    """

    def __init__(
        self,
        max_inflight: int,
        max_queue: int,
        queue_wait_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_inflight < 1:
            raise ValueError(
                f"max_inflight must be >= 1, got {max_inflight}"
            )
        if max_queue < 0:
            raise ValueError(f"max_queue must be >= 0, got {max_queue}")
        if queue_wait_seconds < 0:
            raise ValueError(
                "queue_wait_seconds must be >= 0, got "
                f"{queue_wait_seconds}"
            )
        self._max_inflight = max_inflight
        self._max_queue = max_queue
        self._queue_wait = queue_wait_seconds
        self._clock = clock
        self._cond = threading.Condition()
        self._inflight = 0
        self._queued = 0
        self._admitted_total = 0
        self._rejected_total = 0
        self._timed_out_total = 0

    def acquire(self) -> Lease | None:
        """Take a write slot, waiting briefly if allowed.

        Returns ``None`` when saturated — queue full, or the wait
        budget expired. ``None`` is not an error in the gate; it is
        the backpressure signal the handler turns into 503.
        """
        with self._cond:
            if self._inflight < self._max_inflight and self._queued == 0:
                # Fast path. The queued==0 condition keeps a newcomer
                # from jumping ahead of writers already waiting.
                return self._admit_locked()
            if self._queued >= self._max_queue or self._queue_wait == 0:
                self._rejected_total += 1
                return None
            deadline = self._clock() + self._queue_wait
            self._queued += 1
            try:
                while self._inflight >= self._max_inflight:
                    remaining = deadline - self._clock()
                    if remaining <= 0:
                        self._timed_out_total += 1
                        return None
                    self._cond.wait(timeout=remaining)
                return self._admit_locked()
            finally:
                self._queued -= 1
                # If we timed out while a slot was free but another
                # waiter is still asleep, wake it so the slot is not
                # stranded until its own wait expires.
                self._cond.notify()

    def _admit_locked(self) -> Lease:
        self._inflight += 1
        self._admitted_total += 1
        return Lease(self)

    def _release(self) -> None:
        with self._cond:
            self._inflight -= 1
            self._cond.notify()

    def stats(self) -> GateStats:
        with self._cond:
            return GateStats(
                max_inflight=self._max_inflight,
                max_queue=self._max_queue,
                inflight=self._inflight,
                queued=self._queued,
                admitted_total=self._admitted_total,
                rejected_total=self._rejected_total,
                timed_out_total=self._timed_out_total,
            )
