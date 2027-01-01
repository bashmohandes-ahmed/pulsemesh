"""Day 12: query service semantics over the Day 11 store.

Pins what a dashboard relies on: series discovery is tenant-exact,
range queries stay half-open with gaps absent, downsampled means
stay count-weighted, and the point cap reports truncation instead
of silently ending the chart.
"""
import pytest

from app.aggregation.types import AggregationKey, WindowAggregate
from app.aggregation.windows import Window
from app.query import MAX_POINTS, QueryService
from app.timeseries import InvalidQueryError, TimeSeriesStore

KEY = AggregationKey("t1", "dev-1", "cpu")
OTHER_TENANT = AggregationKey("t2", "dev-1", "cpu")
OTHER_SOURCE = AggregationKey("t1", "dev-2", "cpu")
OTHER_METRIC = AggregationKey("t1", "dev-1", "mem")


def agg(start, *, key=KEY, size=60_000, count=2, total=30.0,
        lo=10.0, hi=20.0):
    return WindowAggregate(
        key, Window(start, start + size), count, total, lo, hi
    )


def service_with(*points, **kw):
    store = TimeSeriesStore()
    for p in points:
        store.append(p)
    return QueryService(store, **kw)


def test_list_series_discovers_only_own_tenant():
    svc = service_with(
        agg(0), agg(60_000), agg(0, key=OTHER_TENANT),
        agg(0, key=OTHER_METRIC), agg(0, key=OTHER_SOURCE),
    )
    series = svc.list_series("t1")
    assert [(s.source, s.metric, s.points) for s in series] == [
        ("dev-1", "cpu", 2),
        ("dev-1", "mem", 1),
        ("dev-2", "cpu", 1),
    ]
    cpu = series[0]
    assert cpu.first_start_ms == 0 and cpu.last_end_ms == 120_000


def test_list_series_unknown_tenant_is_empty_not_error():
    svc = service_with(agg(0))
    assert svc.list_series("nobody") == ()


def test_list_series_blank_tenant_is_caller_bug():
    svc = service_with(agg(0))
    with pytest.raises(InvalidQueryError):
        svc.list_series("  ")


def test_query_half_open_and_gaps_absent():
    svc = service_with(agg(0), agg(120_000))
    result = svc.query("t1", "cpu", 0, 180_000)
    # No fabricated zero at 60_000: absence is not a measurement.
    assert [p.start_ms for p in result.points] == [0, 120_000]
    assert result.points[0].mean == 15.0
    assert result.points[0].windows == 1
    assert result.total_points == 2 and result.truncated is False
    edge = svc.query("t1", "cpu", 60_000, 120_000)
    assert edge.points == ()


def test_query_source_filter_and_tenant_isolation():
    svc = service_with(
        agg(0), agg(0, key=OTHER_SOURCE), agg(0, key=OTHER_TENANT),
    )
    both = svc.query("t1", "cpu", 0, 60_000)
    assert [p.source for p in both.points] == ["dev-1", "dev-2"]
    one = svc.query("t1", "cpu", 0, 60_000, source="dev-2")
    assert [p.source for p in one.points] == ["dev-2"]
    assert svc.query("t2", "cpu", 0, 60_000).points[0].source == "dev-1"
    assert svc.query("t3", "cpu", 0, 60_000).points == ()


def test_downsample_mean_is_count_weighted():
    # 1 event at 100, then 99 events averaging ~10: mean-of-means
    # would say ~55, the truth is (100 + 990) / 100 = 10.9.
    svc = service_with(
        agg(0, count=1, total=100.0, lo=100.0, hi=100.0),
        agg(60_000, count=99, total=990.0, lo=5.0, hi=15.0),
    )
    result = svc.query("t1", "cpu", 0, 120_000, step_ms=120_000)
    assert len(result.points) == 1
    bucket = result.points[0]
    assert bucket.windows == 2 and bucket.count == 100
    assert bucket.mean == pytest.approx(10.9)
    assert bucket.minimum == 5.0 and bucket.maximum == 100.0
    assert result.step_ms == 120_000


def test_truncation_is_reported_not_silent():
    svc = service_with(
        *[agg(i * 60_000) for i in range(10)], max_points=4
    )
    result = svc.query("t1", "cpu", 0, 600_000)
    assert len(result.points) == 4
    assert result.total_points == 10 and result.truncated is True
    # Deterministic head of the range, so paging by narrowing the
    # range is stable.
    assert [p.start_ms for p in result.points] == [
        0, 60_000, 120_000, 180_000
    ]


def test_exactly_at_cap_is_not_truncated():
    svc = service_with(
        *[agg(i * 60_000) for i in range(4)], max_points=4
    )
    result = svc.query("t1", "cpu", 0, 240_000)
    assert len(result.points) == 4 and result.truncated is False


def test_invalid_queries_raise_one_error_type():
    svc = service_with(agg(0))
    with pytest.raises(InvalidQueryError):
        svc.query("t1", "cpu", 60_000, 60_000)  # empty range
    with pytest.raises(InvalidQueryError):
        svc.query("t1", "cpu", -1, 60_000)
    with pytest.raises(InvalidQueryError):
        svc.query("t1", "  ", 0, 60_000)  # blank metric
    with pytest.raises(InvalidQueryError):
        svc.query("t1", "cpu", 0, 60_000, step_ms=0)
    with pytest.raises(InvalidQueryError):
        QueryService(TimeSeriesStore(), max_points=0)
    with pytest.raises(InvalidQueryError):
        QueryService(TimeSeriesStore(), max_points=True)


def test_default_cap_is_documented_constant():
    svc = QueryService(TimeSeriesStore())
    assert svc.max_points == MAX_POINTS == 5_000
