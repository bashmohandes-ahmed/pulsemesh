"""Query service over the Day 11 time-series store (Day 12).

The store answers "points in range" and "range downsampled"; a
dashboard and an HTTP client need a little more contract than that:

- a bounded response. A year of one-minute windows is ~525k points;
  returning them because a client asked is how a query API becomes
  a denial-of-service against itself. Responses cap at
  ``MAX_POINTS`` and say so (``truncated`` + ``total_points``)
  instead of silently dropping the tail — a chart that quietly
  ends early looks like the data ended.
- series discovery, so a dashboard can offer the metrics that
  actually exist for a tenant instead of making the user guess
  names.
- one validation surface. Every bad query fails as
  :class:`InvalidQueryError` with a client-safe message, whether
  the rule lives here or in the store, so the HTTP layer maps one
  exception type to 422.

Tenant isolation is inherited from the store: every method names
exactly one tenant, and there is no cross-tenant call to misuse.
The HTTP layer resolves that tenant from the API key (ADR-0002);
this service never trusts a tenant named by a payload on its own —
that check belongs to the caller, and the API tests pin it.

Honest limits: the store is still in-memory and single-process
(Day 11), and nothing feeds it from ingest yet — the aggregation
worker that will append emitted windows is not wired, for the
same durability reason as Days 8–11. A query against a fresh
process returns an empty series list, and says so.
"""
from __future__ import annotations

from dataclasses import dataclass

from ..timeseries import InvalidQueryError, TimeSeriesStore

# One chart cannot usefully draw more than a few thousand points,
# and one response should not be able to allocate unbounded
# memory. Clients that need more must downsample (step_ms) or
# page by narrowing the range — both keep the cost explicit.
MAX_POINTS = 5_000


@dataclass(frozen=True)
class SeriesInfo:
    """One series a tenant actually has, for discovery UIs."""

    source: str
    metric: str
    points: int
    first_start_ms: int
    last_end_ms: int


@dataclass(frozen=True)
class QueryPoint:
    """One chart point: a stored window, or a downsampled bucket.

    ``windows`` is 1 for a raw window point and the number of
    windows recombined into a bucket otherwise, so a partial
    bucket at a retention edge is visible as partial (Day 11).
    """

    source: str
    start_ms: int
    end_ms: int
    windows: int
    count: int
    total: float
    minimum: float
    maximum: float

    @property
    def mean(self) -> float:
        return self.total / self.count


@dataclass(frozen=True)
class QueryResult:
    tenant_id: str
    metric: str
    start_ms: int
    end_ms: int
    step_ms: int | None
    points: tuple[QueryPoint, ...]
    total_points: int
    truncated: bool


class QueryService:
    """Bounded, tenant-scoped reads over a ``TimeSeriesStore``."""

    def __init__(
        self, store: TimeSeriesStore, *, max_points: int = MAX_POINTS
    ) -> None:
        if isinstance(max_points, bool) or not isinstance(max_points, int) \
                or max_points < 1:
            raise InvalidQueryError(
                f"max_points must be a positive int, got {max_points!r}"
            )
        self._store = store
        self._max_points = max_points

    @property
    def max_points(self) -> int:
        return self._max_points

    def list_series(self, tenant_id: str) -> tuple[SeriesInfo, ...]:
        """Every series stored for one tenant, sorted by
        (source, metric). Unknown tenants get ``()`` — absence of
        data is not an error, and answering 404 would let a caller
        probe which tenants exist."""
        return tuple(
            SeriesInfo(
                source=s.key.source,
                metric=s.key.metric,
                points=s.points,
                first_start_ms=s.first_start_ms,
                last_end_ms=s.last_end_ms,
            )
            for s in self._store.series_summaries(tenant_id)
        )

    def query(
        self,
        tenant_id: str,
        metric: str,
        start_ms: int,
        end_ms: int,
        *,
        source: str | None = None,
        step_ms: int | None = None,
    ) -> QueryResult:
        """Points (or downsampled buckets) for one metric.

        Half-open on window/bucket start, gaps absent rather than
        zero-filled — the Day 11 contract, unchanged. With
        ``step_ms`` the store recombines count/total/min/max, so
        bucket means stay count-weighted. The result is capped at
        ``max_points`` in deterministic (source, start) order and
        reports ``truncated`` when the cap bit.
        """
        if step_ms is not None:
            raw = self._store.downsample(
                tenant_id, metric, start_ms, end_ms, step_ms,
                source=source,
            )
            points = tuple(
                QueryPoint(
                    source=p.key.source,
                    start_ms=p.bucket_start_ms,
                    end_ms=p.bucket_end_ms,
                    windows=p.windows,
                    count=p.count,
                    total=p.total,
                    minimum=p.minimum,
                    maximum=p.maximum,
                )
                for p in raw
            )
        else:
            raw = self._store.query(
                tenant_id, metric, start_ms, end_ms, source=source
            )
            points = tuple(
                QueryPoint(
                    source=p.key.source,
                    start_ms=p.start_ms,
                    end_ms=p.end_ms,
                    windows=1,
                    count=p.count,
                    total=p.total,
                    minimum=p.minimum,
                    maximum=p.maximum,
                )
                for p in raw
            )
        total = len(points)
        truncated = total > self._max_points
        if truncated:
            points = points[: self._max_points]
        return QueryResult(
            tenant_id=tenant_id,
            metric=metric,
            start_ms=start_ms,
            end_ms=end_ms,
            step_ms=step_ms,
            points=points,
            total_points=total,
            truncated=truncated,
        )
