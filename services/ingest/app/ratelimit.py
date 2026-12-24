"""Per-tenant rate limiting: one token bucket per tenant.

A token bucket allows short bursts (a device fleet reconnecting at
once) while enforcing a sustained rate — the shape real telemetry
traffic actually has. Buckets live in process memory: correct for a
single instance, and the seam where a shared store (Redis) slots in
when ingest scales out. Until then, each replica enforcing the full
tenant allowance means the effective limit is replicas x configured;
that trade-off is recorded in ADR-0002 rather than hidden.
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

from app.tenants import Tenant


@dataclass(frozen=True)
class RateDecision:
    allowed: bool
    limit: int  # bucket capacity (burst), for X-RateLimit-Limit
    remaining: int  # whole tokens left after this request
    retry_after: float  # seconds until one token is available; 0 if allowed


class _Bucket:
    __slots__ = ("tokens", "updated_at")

    def __init__(self, tokens: float, now: float) -> None:
        self.tokens = tokens
        self.updated_at = now


class RateLimiter:
    """Thread-safe token buckets keyed by tenant id.

    The clock is injectable so tests can advance time deterministically
    instead of sleeping.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: dict[str, _Bucket] = {}

    def acquire(self, tenant: Tenant, cost: int = 1) -> RateDecision:
        """Try to spend ``cost`` tokens for ``tenant``, atomically.

        Batch ingest (Day 4) charges one token per event in the
        batch, all-or-nothing: a batch that cannot pay for every
        item stores none of them, so a client never has to guess
        which prefix of its batch the limiter let through. A cost
        larger than the burst can never be satisfied and is
        rejected with a retry_after of one full refill period —
        the honest signal to split the batch (or raise burst).
        """
        if cost < 1:
            raise ValueError(f"cost must be >= 1, got {cost}")
        now = self._clock()
        with self._lock:
            bucket = self._buckets.get(tenant.id)
            if bucket is None:
                # New tenants start with a full bucket: they have not
                # sent anything yet, so there is nothing to punish.
                bucket = _Bucket(tokens=float(tenant.burst), now=now)
                self._buckets[tenant.id] = bucket

            # Refill for elapsed time, capped at burst so idle
            # tenants cannot bank an unbounded allowance. A clock
            # step backwards (NTP) must not drain or overfill.
            elapsed = max(0.0, now - bucket.updated_at)
            bucket.tokens = min(
                float(tenant.burst),
                bucket.tokens + elapsed * tenant.rate_per_sec,
            )
            bucket.updated_at = now

            if bucket.tokens >= cost:
                bucket.tokens -= cost
                return RateDecision(
                    allowed=True,
                    limit=tenant.burst,
                    remaining=int(bucket.tokens),
                    retry_after=0.0,
                )
            return RateDecision(
                allowed=False,
                limit=tenant.burst,
                remaining=0,
                retry_after=(cost - bucket.tokens) / tenant.rate_per_sec,
            )
