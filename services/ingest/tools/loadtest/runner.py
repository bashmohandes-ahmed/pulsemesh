"""Closed-loop load driver (ADR-0005).

N workers each keep one request in flight: send, wait, send the
next. This answers "what does the service sustain at concurrency N,
and at what latency" — the question Day 4's gate limits need. It
does not model independent arrivals, and a stalled request removes
its worker from the offered load (coordinated omission), so tail
latencies here are a floor, not a promise. docs/load-testing.md
states both limits next to the numbers.

The driver talks HTTP through an httpx AsyncClient, so the same code
drives the app in-process (ASGI transport, no socket) or a real
uvicorn over the network via --base-url. In-process removes the
network and the server loop from the measurement; that is stated in
every result's metadata rather than hidden.
"""
from __future__ import annotations

import asyncio
import platform
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone

import httpx

from tools.loadtest.scenario import Scenario
from tools.loadtest.stats import LatencySummary, summarize


@dataclass(frozen=True)
class Sample:
    latency_ms: float
    status: int | None        # None = transport error / timeout
    events_accepted: int
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.status is not None and 200 <= self.status < 300


@dataclass
class RunResult:
    scenario: Scenario
    target: str               # "in-process (ASGI)" or the base URL
    log_mode: str             # "durable (fsync)", "memory", "remote"
    started_at: str           # ISO-8601 UTC
    duration_seconds: float   # measured phase only, warmup excluded
    warmup_sent: int
    samples: list[Sample] = field(default_factory=list)
    environment: dict = field(default_factory=dict)

    @property
    def latency(self) -> LatencySummary:
        return summarize([s.latency_ms for s in self.samples])

    @property
    def requests(self) -> int:
        return len(self.samples)

    @property
    def events_accepted(self) -> int:
        return sum(s.events_accepted for s in self.samples)

    @property
    def errors(self) -> int:
        return sum(1 for s in self.samples if not s.ok)

    @property
    def error_rate(self) -> float:
        return self.errors / self.requests if self.requests else 0.0

    @property
    def requests_per_second(self) -> float:
        return self.requests / self.duration_seconds

    @property
    def events_per_second(self) -> float:
        return self.events_accepted / self.duration_seconds

    @property
    def status_counts(self) -> dict[str, int]:
        counts = Counter(
            str(s.status) if s.status is not None else "transport-error"
            for s in self.samples
        )
        return dict(sorted(counts.items()))

    def to_dict(self) -> dict:
        return {
            "scenario": self.scenario.to_dict(),
            "target": self.target,
            "log_mode": self.log_mode,
            "started_at": self.started_at,
            "duration_seconds": round(self.duration_seconds, 4),
            "warmup_sent": self.warmup_sent,
            "requests": self.requests,
            "events_offered": self.scenario.events_offered,
            "events_accepted": self.events_accepted,
            "errors": self.errors,
            "error_rate": round(self.error_rate, 6),
            "status_counts": self.status_counts,
            "requests_per_second": round(self.requests_per_second, 2),
            "events_per_second": round(self.events_per_second, 2),
            "latency_ms": {
                k: (round(v, 3) if isinstance(v, float) else v)
                for k, v in self.latency.to_dict().items()
            },
            "environment": self.environment,
        }


def _accepted_from(status: int, body: object, batch_size: int) -> int:
    """Events the service says it stored, from its own response —
    never assumed from the request size."""
    if not isinstance(body, dict):
        return 0
    if batch_size == 1:
        return 1 if status == 202 and body.get("accepted") else 0
    summary = body.get("summary")
    if not isinstance(summary, dict):
        return 0
    accepted = summary.get("accepted", 0)
    duplicates = summary.get("duplicates", 0)
    if isinstance(accepted, int) and isinstance(duplicates, int):
        return accepted + duplicates
    return 0


async def _one_request(
    client: httpx.AsyncClient,
    scenario: Scenario,
    run_id: str,
    seq: int,
    headers: dict[str, str],
) -> Sample:
    path, payload = scenario.payload(run_id, seq)
    start = time.perf_counter()
    try:
        response = await client.post(
            path, json=payload, headers=headers,
            timeout=scenario.timeout_seconds,
        )
    except httpx.HTTPError as exc:
        # A timeout is a sample, not a crashed run: it is exactly the
        # tail behaviour a load test exists to reveal.
        return Sample(
            latency_ms=(time.perf_counter() - start) * 1000,
            status=None,
            events_accepted=0,
            error=f"{type(exc).__name__}: {exc}",
        )
    latency_ms = (time.perf_counter() - start) * 1000
    try:
        body = response.json()
    except ValueError:
        body = None
    return Sample(
        latency_ms=latency_ms,
        status=response.status_code,
        events_accepted=_accepted_from(
            response.status_code, body, scenario.batch_size
        ),
        error=None if 200 <= response.status_code < 300
        else f"HTTP {response.status_code}",
    )


async def _phase(
    client: httpx.AsyncClient,
    scenario: Scenario,
    run_id: str,
    total: int,
    seq_offset: int,
    headers: dict[str, str],
) -> list[Sample]:
    """Send `total` requests with scenario.concurrency workers."""
    samples: list[Sample] = []
    next_seq = 0

    async def worker() -> None:
        nonlocal next_seq
        while True:
            # No await between read and increment, so the event loop
            # makes this atomic without a lock.
            if next_seq >= total:
                return
            seq = seq_offset + next_seq
            next_seq += 1
            samples.append(
                await _one_request(client, scenario, run_id, seq, headers)
            )

    await asyncio.gather(
        *(worker() for _ in range(min(scenario.concurrency, total)))
    )
    return samples


async def run_load_test(
    client: httpx.AsyncClient,
    scenario: Scenario,
    *,
    target: str,
    log_mode: str,
    api_key: str | None = None,
    run_id: str | None = None,
) -> RunResult:
    """Warm up (unmeasured), then measure scenario.requests requests."""
    run_id = run_id or uuid.uuid4().hex[:12]
    headers = {"X-API-Key": api_key} if api_key else {}
    warmup = await _phase(
        client, scenario, f"{run_id}-warmup",
        scenario.warmup_requests, 0, headers,
    ) if scenario.warmup_requests else []

    started_at = datetime.now(timezone.utc).isoformat()
    start = time.perf_counter()
    samples = await _phase(
        client, scenario, run_id, scenario.requests, 0, headers
    )
    duration = time.perf_counter() - start
    return RunResult(
        scenario=scenario,
        target=target,
        log_mode=log_mode,
        started_at=started_at,
        duration_seconds=duration,
        warmup_sent=len(warmup),
        samples=samples,
        environment={
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "machine": platform.machine(),
            "processor_count": _cpu_count(),
            "driver": "closed-loop, in-process unless target is a URL",
        },
    )


def _cpu_count() -> int | None:
    import os

    return os.cpu_count()
