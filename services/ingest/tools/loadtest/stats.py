"""Latency statistics for load-test samples.

Percentiles use linear interpolation between closest ranks (the
NumPy default), stated here because "p99" without a method is not a
reproducible number. Everything is computed from the raw samples we
kept, never from a streaming approximation, so a published result
can be recomputed from its JSON.
"""
from __future__ import annotations

import math
from dataclasses import asdict, dataclass

# Histogram upper bounds in ms; the last bucket is "above 1000".
BUCKETS_MS: tuple[float, ...] = (
    1, 2, 5, 10, 20, 50, 100, 200, 500, 1000,
)


def percentile(sorted_values: list[float], q: float) -> float:
    """The q-th percentile (0..100) of already-sorted values."""
    if not sorted_values:
        raise ValueError("percentile of no samples")
    if not 0.0 <= q <= 100.0:
        raise ValueError(f"q must be 0..100, got {q}")
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (q / 100.0) * (len(sorted_values) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_values[int(rank)]
    frac = rank - low
    return sorted_values[low] * (1 - frac) + sorted_values[high] * frac


@dataclass(frozen=True)
class LatencySummary:
    count: int
    min_ms: float
    mean_ms: float
    stdev_ms: float
    p50_ms: float
    p90_ms: float
    p95_ms: float
    p99_ms: float
    p999_ms: float
    max_ms: float
    histogram: dict[str, int]

    def to_dict(self) -> dict:
        return asdict(self)


def _histogram(values: list[float]) -> dict[str, int]:
    buckets = {f"<={b:g}": 0 for b in BUCKETS_MS}
    buckets[">1000"] = 0
    for v in values:
        for b in BUCKETS_MS:
            if v <= b:
                buckets[f"<={b:g}"] += 1
                break
        else:
            buckets[">1000"] += 1
    return buckets


def summarize(latencies_ms: list[float]) -> LatencySummary:
    """Summarise request latencies; refuses an empty sample set so a
    run that sent nothing can never publish a row of zeros."""
    if not latencies_ms:
        raise ValueError("cannot summarise zero samples")
    if any(v < 0 for v in latencies_ms):
        raise ValueError("latencies must be non-negative")
    ordered = sorted(latencies_ms)
    n = len(ordered)
    mean = sum(ordered) / n
    variance = sum((v - mean) ** 2 for v in ordered) / n
    return LatencySummary(
        count=n,
        min_ms=ordered[0],
        mean_ms=mean,
        stdev_ms=math.sqrt(variance),
        p50_ms=percentile(ordered, 50),
        p90_ms=percentile(ordered, 90),
        p95_ms=percentile(ordered, 95),
        p99_ms=percentile(ordered, 99),
        p999_ms=percentile(ordered, 99.9),
        max_ms=ordered[-1],
        histogram=_histogram(ordered),
    )
