"""In-memory time-series store for emitted window aggregates (Day 11).

Week 3 starts with storage. The store holds Day 9 ``WindowAggregate``
facts keyed by (tenant, source, metric) series, one point per window,
and answers the two questions a dashboard asks: "give me the points
in this range" and "give me this range downsampled to a coarser
step". Downsampling recombines count/total/min/max exactly, so a
downsampled mean is the true weighted mean of the underlying events,
never a mean of means.

Honest limits, stated up front: in-memory and single-process (a
restart loses every point), no durability, no compression, no query
API yet. Retention is explicit: the caller prunes by age or caps
points per series, and every eviction is counted, never silent.
"""
from __future__ import annotations

import bisect
import math
import threading
from dataclasses import dataclass
from enum import Enum

from ..aggregation.types import AggregationKey, WindowAggregate
from .errors import ConflictingPointError, InvalidPointError, InvalidQueryError

_MAX_STEP_MS = 31 * 24 * 3600 * 1000  # a month; coarser is a report, not a chart
_MAX_RANGE_MS = 366 * 24 * 3600 * 1000


class AppendOutcome(str, Enum):
    STORED = "stored"
    DUPLICATE = "duplicate"  # identical redelivery; nothing changed


@dataclass(frozen=True)
class SeriesPoint:
    """One stored window aggregate, flattened for query results."""

    key: AggregationKey
    start_ms: int
    end_ms: int
    count: int
    total: float
    minimum: float
    maximum: float

    @property
    def mean(self) -> float:
        return self.total / self.count


@dataclass(frozen=True)
class DownsampledPoint:
    """Several windows recombined into one step bucket.

    ``windows`` says how many stored windows fed the bucket, so a
    chart can distinguish a full bucket from a partial one at the
    edges of retention instead of treating both as equally solid.
    """

    key: AggregationKey
    bucket_start_ms: int
    bucket_end_ms: int
    windows: int
    count: int
    total: float
    minimum: float
    maximum: float

    @property
    def mean(self) -> float:
        return self.total / self.count


@dataclass(frozen=True)
class SeriesSummary:
    """Discovery view of one stored series (Day 12).

    Bounds are the earliest window start and the latest window
    end actually stored, so a dashboard can offer a range picker
    that matches the data instead of guessing.
    """

    key: AggregationKey
    points: int
    first_start_ms: int
    last_end_ms: int


@dataclass(frozen=True)
class StoreStats:
    series: int
    points: int
    stored: int
    duplicates: int
    conflicts: int
    pruned: int
    evicted: int


def _require_int(name: str, value: object, *, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise InvalidQueryError(
            f"{name} must be an int >= {minimum}, got {value!r}"
        )
    return value


def _validate_point(agg: WindowAggregate) -> SeriesPoint:
    if not isinstance(agg, WindowAggregate):
        raise InvalidPointError(f"expected WindowAggregate, got {type(agg).__name__}")
    if isinstance(agg.count, bool) or not isinstance(agg.count, int) or agg.count < 1:
        raise InvalidPointError(f"count must be a positive int, got {agg.count!r}")
    for name in ("total", "minimum", "maximum"):
        v = getattr(agg, name)
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            raise InvalidPointError(f"{name} must be finite, got {v!r}")
    if agg.minimum > agg.maximum:
        raise InvalidPointError(
            f"minimum {agg.minimum} exceeds maximum {agg.maximum}"
        )
    # The mean of real observations lies inside [min, max]; outside it
    # the aggregate is corrupt, and storing it would poison every
    # downsample that includes it. Small tolerance for float summation.
    mean = agg.total / agg.count
    tol = 1e-9 * max(1.0, abs(agg.minimum), abs(agg.maximum))
    if mean < agg.minimum - tol or mean > agg.maximum + tol:
        raise InvalidPointError(
            f"mean {mean} outside [minimum, maximum] "
            f"[{agg.minimum}, {agg.maximum}]; aggregate is inconsistent"
        )
    return SeriesPoint(
        key=agg.key,
        start_ms=agg.window.start_ms,
        end_ms=agg.window.end_ms,
        count=agg.count,
        total=float(agg.total),
        minimum=float(agg.minimum),
        maximum=float(agg.maximum),
    )


class TimeSeriesStore:
    """Thread-safe store of window aggregates, one point per window.

    Points may arrive out of order (a late-finalised window lands
    after its neighbours) and are kept sorted by window start.
    ``max_points_per_series`` bounds memory per series; overflow
    evicts the oldest points and counts them. ``None`` means the
    caller owns retention entirely via :meth:`prune`.
    """

    def __init__(self, max_points_per_series: int | None = None) -> None:
        if max_points_per_series is not None:
            _require_int("max_points_per_series", max_points_per_series, minimum=1)
        self._cap = max_points_per_series
        self._lock = threading.Lock()
        # key -> (sorted starts, points parallel to starts)
        self._series: dict[AggregationKey, tuple[list[int], list[SeriesPoint]]] = {}
        self._stored = self._duplicates = self._conflicts = 0
        self._pruned = self._evicted = 0

    def append(self, agg: WindowAggregate) -> AppendOutcome:
        point = _validate_point(agg)
        with self._lock:
            starts, points = self._series.setdefault(point.key, ([], []))
            i = bisect.bisect_left(starts, point.start_ms)
            # Same start can hold several window sizes (hopping); the
            # identity is (start, end), so scan the equal-start run.
            j = i
            while j < len(points) and points[j].start_ms == point.start_ms:
                if points[j].end_ms == point.end_ms:
                    if points[j] == point:
                        self._duplicates += 1
                        return AppendOutcome.DUPLICATE
                    self._conflicts += 1
                    raise ConflictingPointError(
                        f"window [{point.start_ms}, {point.end_ms}) for "
                        f"{point.key} already stored with different values"
                    )
                j += 1
            starts.insert(j, point.start_ms)
            points.insert(j, point)
            self._stored += 1
            if self._cap is not None:
                overflow = len(points) - self._cap
                if overflow > 0:
                    del starts[:overflow]
                    del points[:overflow]
                    self._evicted += overflow
            return AppendOutcome.STORED

    def query(
        self,
        tenant_id: str,
        metric: str,
        start_ms: int,
        end_ms: int,
        source: str | None = None,
    ) -> tuple[SeriesPoint, ...]:
        """Points whose window starts in ``[start_ms, end_ms)``.

        Tenant is mandatory and exact: there is no cross-tenant query,
        by construction rather than by a filter someone can forget.
        Results are ordered by (key, start, end). Empty ranges and
        unknown series return ``()`` — absence of data is not an
        error, and no zero points are fabricated for gaps.
        """
        self._validate_range(start_ms, end_ms)
        with self._lock:
            out: list[SeriesPoint] = []
            for key in sorted(self._matching_keys(tenant_id, metric, source)):
                starts, points = self._series[key]
                lo = bisect.bisect_left(starts, start_ms)
                hi = bisect.bisect_left(starts, end_ms)
                out.extend(points[lo:hi])
            return tuple(out)

    def downsample(
        self,
        tenant_id: str,
        metric: str,
        start_ms: int,
        end_ms: int,
        step_ms: int,
        source: str | None = None,
    ) -> tuple[DownsampledPoint, ...]:
        """Recombine points into epoch-aligned ``step_ms`` buckets.

        A point joins the bucket containing its window start. Buckets
        with no points are absent, not zero. The recombined mean is
        weighted by event count because count/total/min/max are
        carried through, which is the whole reason aggregates store
        those four numbers instead of just a mean.
        """
        self._validate_range(start_ms, end_ms)
        _require_int("step_ms", step_ms, minimum=1)
        if step_ms > _MAX_STEP_MS:
            raise InvalidQueryError(f"step_ms {step_ms} exceeds one month")
        points = self.query(tenant_id, metric, start_ms, end_ms, source)
        buckets: dict[tuple[AggregationKey, int], DownsampledPoint] = {}
        for p in points:
            bucket = (p.start_ms // step_ms) * step_ms
            cur = buckets.get((p.key, bucket))
            if cur is None:
                buckets[(p.key, bucket)] = DownsampledPoint(
                    key=p.key, bucket_start_ms=bucket,
                    bucket_end_ms=bucket + step_ms, windows=1,
                    count=p.count, total=p.total,
                    minimum=p.minimum, maximum=p.maximum,
                )
            else:
                buckets[(p.key, bucket)] = DownsampledPoint(
                    key=p.key, bucket_start_ms=bucket,
                    bucket_end_ms=bucket + step_ms,
                    windows=cur.windows + 1,
                    count=cur.count + p.count,
                    total=cur.total + p.total,
                    minimum=min(cur.minimum, p.minimum),
                    maximum=max(cur.maximum, p.maximum),
                )
        return tuple(buckets[k] for k in sorted(buckets))

    def series_summaries(
        self, tenant_id: str
    ) -> tuple[SeriesSummary, ...]:
        """Every series stored for one tenant, sorted by key.

        Tenant-exact like every other read: another tenant's
        series are not listed, counted or hinted at. An unknown
        tenant returns ``()``.
        """
        # Validate the tenant identity the same way queries do,
        # so a blank tenant is a caller bug, not an empty result.
        try:
            AggregationKey(tenant_id, "probe", "probe")
        except Exception as exc:
            raise InvalidQueryError(str(exc)) from exc
        with self._lock:
            out = []
            for key in sorted(self._series):
                if key.tenant_id != tenant_id:
                    continue
                _, points = self._series[key]
                if not points:
                    continue
                out.append(SeriesSummary(
                    key=key,
                    points=len(points),
                    first_start_ms=points[0].start_ms,
                    last_end_ms=max(p.end_ms for p in points),
                ))
            return tuple(out)

    def prune(self, before_ms: int) -> int:
        """Drop points whose window ended at or before ``before_ms``.

        Retention by window end, not start: a point is only expired
        once its whole window is older than the cutoff. Returns the
        number pruned; empty series are removed so ``stats`` and key
        scans do not accumulate ghosts.
        """
        _require_int("before_ms", before_ms, minimum=0)
        removed = 0
        with self._lock:
            for key in list(self._series):
                starts, points = self._series[key]
                keep = [p for p in points if p.end_ms > before_ms]
                removed += len(points) - len(keep)
                if keep:
                    self._series[key] = ([p.start_ms for p in keep], keep)
                else:
                    del self._series[key]
            self._pruned += removed
        return removed

    def stats(self) -> StoreStats:
        with self._lock:
            return StoreStats(
                series=len(self._series),
                points=sum(len(p) for _, p in self._series.values()),
                stored=self._stored,
                duplicates=self._duplicates,
                conflicts=self._conflicts,
                pruned=self._pruned,
                evicted=self._evicted,
            )

    def _matching_keys(self, tenant_id, metric, source):
        # Reuse AggregationKey validation for the query identity.
        try:
            if source is not None:
                key = AggregationKey(tenant_id, source, metric)
                return [key] if key in self._series else []
            AggregationKey(tenant_id, "probe", metric)  # validate tenant/metric
        except Exception as exc:
            raise InvalidQueryError(str(exc)) from exc
        return [
            k for k in self._series
            if k.tenant_id == tenant_id and k.metric == metric
        ]

    @staticmethod
    def _validate_range(start_ms: int, end_ms: int) -> None:
        _require_int("start_ms", start_ms, minimum=0)
        _require_int("end_ms", end_ms, minimum=0)
        if end_ms <= start_ms:
            raise InvalidQueryError(
                f"end_ms ({end_ms}) must be after start_ms ({start_ms})"
            )
        if end_ms - start_ms > _MAX_RANGE_MS:
            raise InvalidQueryError("range exceeds one year; page the query")
