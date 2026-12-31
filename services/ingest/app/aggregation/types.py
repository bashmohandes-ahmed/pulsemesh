"""Shared types for windowed aggregation.

Everything handed back to a caller is a frozen dataclass, same rule
as the stream package: an emitted aggregate is a fact, and letting a
caller mutate it would rewrite what another thread already read.
Validation lives in ``MetricEvent`` itself so an invalid event
cannot exist long enough to reach the aggregator — bad data is
rejected at construction, not discovered mid-window.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum

from .errors import InvalidEventError
from .windows import Window, _require_event_time_ms

# Length limits mirror the ingest schema (tenant 64, device/metric
# 128) so a key that ingest accepted is always aggregatable, and a
# runaway producer cannot grow aggregator state with megabyte keys.
_MAX_TENANT_LEN = 64
_MAX_SOURCE_LEN = 128
_MAX_METRIC_LEN = 128
_MAX_EVENT_ID_LEN = 256


def _require_key_part(name: str, value: object, max_len: int) -> str:
    if not isinstance(value, str) or not value.strip():
        raise InvalidEventError(f"{name} must be a non-blank string, got {value!r}")
    if len(value) > max_len:
        raise InvalidEventError(
            f"{name} must be at most {max_len} characters, got {len(value)}"
        )
    return value


@dataclass(frozen=True, order=True)
class AggregationKey:
    """The identity a window aggregates over: tenant, source, metric.

    Tenant is part of the key, not metadata: two tenants reporting a
    metric with the same name from a source with the same id must
    never share a window. Ordering is defined so emission order can
    be deterministic (see the aggregator).
    """

    tenant_id: str
    source: str
    metric: str

    def __post_init__(self) -> None:
        _require_key_part("tenant_id", self.tenant_id, _MAX_TENANT_LEN)
        _require_key_part("source", self.source, _MAX_SOURCE_LEN)
        _require_key_part("metric", self.metric, _MAX_METRIC_LEN)


@dataclass(frozen=True)
class MetricEvent:
    """One numeric observation at an event time.

    ``event_id`` is the producer's idempotency key, scoped per tenant
    (matching ingest): the aggregator uses it to absorb at-least-once
    redelivery while the id is retained. ``value`` must be finite —
    one NaN folded into a sum poisons the window, and an infinity
    makes min/max/mean meaningless. ``event_time_ms`` is when the
    observation happened at the source, not when it arrived; that
    distinction is the whole point of watermarks.
    """

    event_id: str
    tenant_id: str
    source: str
    metric: str
    value: float
    event_time_ms: int

    def __post_init__(self) -> None:
        _require_key_part("event_id", self.event_id, _MAX_EVENT_ID_LEN)
        # Reuse the key validation so the two can never drift apart.
        AggregationKey(self.tenant_id, self.source, self.metric)
        if isinstance(self.value, bool) or not isinstance(self.value, (int, float)):
            raise InvalidEventError(
                f"value must be a number, got {self.value!r}"
            )
        if not math.isfinite(self.value):
            raise InvalidEventError(f"value must be finite, got {self.value!r}")
        # Normalise ints to float once, here, so aggregates never
        # depend on which numeric type a producer happened to send.
        object.__setattr__(self, "value", float(self.value))
        _require_event_time_ms(self.event_time_ms)

    @property
    def key(self) -> AggregationKey:
        return AggregationKey(self.tenant_id, self.source, self.metric)


@dataclass(frozen=True)
class WindowAggregate:
    """The final (or current) aggregate for one key in one window.

    ``total`` is a float64 sum: telemetry-grade, not accounting-grade.
    Summation order can move the last bits, so consumers comparing
    aggregates should compare with tolerance. Exact decimal
    accounting is a different system's job.
    """

    key: AggregationKey
    window: Window
    count: int
    total: float
    minimum: float
    maximum: float

    @property
    def mean(self) -> float:
        # count is always >= 1: windows only exist once an event has
        # landed in them, and empty windows are never emitted.
        return self.total / self.count


class AddOutcome(str, Enum):
    """What happened to one event offered to the aggregator."""

    ACCEPTED = "accepted"  # folded into every window it belongs to
    DUPLICATE = "duplicate"  # event id already seen; nothing changed
    LATE = "late"  # every window already finalised; side output only
    PARTIALLY_LATE = "partially_late"  # some windows open, some finalised


@dataclass(frozen=True)
class AddResult:
    """The outcome of one ``add`` call, with per-window counts.

    Counts are per window, not per event, because hopping windows
    fan one event out: an event can be accepted into two windows and
    late for a third, and the caller deserves to see that split
    rather than a single boolean.
    """

    outcome: AddOutcome
    windows_accepted: int = 0
    windows_late: int = 0


@dataclass(frozen=True)
class LateEvent:
    """An event that arrived after at least one of its windows closed.

    This is the side output: data that did not make it into an
    emitted aggregate, kept visible instead of silently dropped or
    retroactively merged. ``missed_windows`` says exactly which
    emitted results this event is absent from; ``watermark_ms`` is
    the watermark at arrival, for diagnosing how late "late" was.
    """

    event: MetricEvent
    missed_windows: tuple[Window, ...]
    watermark_ms: int


@dataclass(frozen=True)
class AggregatorStats:
    """Point-in-time counters; see docs/aggregation.md for semantics."""

    watermark_ms: int | None  # None until the first advance
    open_windows: int
    accepted_total: int
    duplicate_total: int
    late_total: int  # events late for at least one window
    late_windows_total: int  # (event, window) pairs missed
    emitted_total: int
    dedupe_entries: int
    dedupe_evicted_total: int  # ids forgotten early due to the cap
    late_buffered: int
    late_dropped_total: int  # side-output entries dropped at the cap
