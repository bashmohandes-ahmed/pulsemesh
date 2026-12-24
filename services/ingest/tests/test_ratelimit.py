"""Token-bucket behaviour, driven by a fake clock (no sleeping)."""
from concurrent.futures import ThreadPoolExecutor

from app.ratelimit import RateLimiter
from app.tenants import Tenant


class FakeClock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def tenant(tenant_id="acme", rate=10.0, burst=3):
    return Tenant(id=tenant_id, rate_per_sec=rate, burst=burst)


def test_burst_allowed_then_rejected_with_retry_after():
    limiter = RateLimiter(clock=FakeClock())
    t = tenant(rate=10.0, burst=3)

    decisions = [limiter.acquire(t) for _ in range(3)]
    assert [d.allowed for d in decisions] == [True, True, True]
    assert [d.remaining for d in decisions] == [2, 1, 0]
    assert all(d.limit == 3 for d in decisions)

    denied = limiter.acquire(t)
    assert denied.allowed is False
    assert denied.remaining == 0
    # Empty bucket at 10 tokens/sec: one token in 0.1s.
    assert denied.retry_after == 0.1


def test_tokens_refill_over_time():
    clock = FakeClock()
    limiter = RateLimiter(clock=clock)
    t = tenant(rate=2.0, burst=1)

    assert limiter.acquire(t).allowed
    assert not limiter.acquire(t).allowed

    clock.advance(0.25)  # half a token: not enough yet
    denied = limiter.acquire(t)
    assert not denied.allowed
    assert denied.retry_after == 0.25

    clock.advance(0.25)  # one whole token now
    assert limiter.acquire(t).allowed


def test_idle_tenant_cannot_bank_more_than_burst():
    clock = FakeClock()
    limiter = RateLimiter(clock=clock)
    t = tenant(rate=100.0, burst=2)

    assert limiter.acquire(t).allowed
    clock.advance(3600)  # an hour idle
    assert limiter.acquire(t).remaining == 1  # capped at burst, spent one
    assert limiter.acquire(t).allowed
    assert not limiter.acquire(t).allowed


def test_buckets_are_isolated_per_tenant():
    limiter = RateLimiter(clock=FakeClock())
    noisy = tenant("noisy", rate=1.0, burst=1)
    quiet = tenant("quiet", rate=1.0, burst=1)

    assert limiter.acquire(noisy).allowed
    assert not limiter.acquire(noisy).allowed
    # One tenant exhausting its allowance must not starve another.
    assert limiter.acquire(quiet).allowed


def test_clock_stepping_backwards_does_not_break_bucket():
    clock = FakeClock()
    limiter = RateLimiter(clock=clock)
    t = tenant(rate=10.0, burst=2)

    assert limiter.acquire(t).allowed
    clock.advance(-60)  # NTP correction
    decision = limiter.acquire(t)
    assert decision.allowed and decision.remaining == 0


def test_concurrent_acquires_never_overspend():
    # Frozen clock: exactly `burst` of many racing requests may pass.
    limiter = RateLimiter(clock=FakeClock())
    t = tenant(rate=1.0, burst=50)

    with ThreadPoolExecutor(max_workers=16) as pool:
        decisions = list(pool.map(lambda _: limiter.acquire(t), range(200)))

    assert sum(d.allowed for d in decisions) == 50


def test_batch_cost_is_charged_atomically():
    # Day 4: one token per batch item, all-or-nothing. A batch that
    # cannot pay in full spends nothing.
    limiter = RateLimiter(clock=FakeClock())
    t = tenant(rate=1.0, burst=5)
    assert limiter.acquire(t, cost=5).allowed
    denied = limiter.acquire(t, cost=3)
    assert not denied.allowed
    assert denied.retry_after == 3.0  # 3 tokens at 1/sec


def test_failed_batch_charge_leaves_tokens_for_smaller_batch():
    clock = FakeClock()
    limiter = RateLimiter(clock=clock)
    t = tenant(rate=1.0, burst=5)
    assert limiter.acquire(t, cost=3).allowed
    assert not limiter.acquire(t, cost=3).allowed  # only 2 left
    decision = limiter.acquire(t, cost=2)
    assert decision.allowed and decision.remaining == 0


def test_cost_above_burst_can_never_pass_and_says_so():
    limiter = RateLimiter(clock=FakeClock())
    t = tenant(rate=2.0, burst=4)
    decision = limiter.acquire(t, cost=10)
    assert not decision.allowed
    # Even a full bucket is 6 tokens short: retry_after reflects
    # that, signalling "split the batch", not "wait a moment".
    assert decision.retry_after == 3.0
