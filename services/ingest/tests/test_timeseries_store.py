"""Day 11: time-series store semantics.

Pins the contract a dashboard will rely on: immutable points,
duplicate absorption, tenant isolation by construction, weighted
downsampling, gaps absent rather than zero, counted retention.
"""
import threading

import pytest

from app.aggregation.types import AggregationKey, WindowAggregate
from app.aggregation.windows import Window
from app.timeseries import (
    AppendOutcome,
    ConflictingPointError,
    InvalidPointError,
    InvalidQueryError,
    TimeSeriesStore,
)

KEY = AggregationKey("t1", "dev-1", "cpu")


def agg(start, *, key=KEY, size=60_000, count=2, total=30.0, lo=10.0, hi=20.0):
    return WindowAggregate(key, Window(start, start + size), count, total, lo, hi)


def store_with(*points, **kw):
    s = TimeSeriesStore(**kw)
    for p in points:
        s.append(p)
    return s


def test_append_and_query_round_trip():
    s = store_with(agg(0), agg(60_000))
    pts = s.query("t1", "cpu", 0, 120_000)
    assert [p.start_ms for p in pts] == [0, 60_000]
    assert pts[0].mean == 15.0 and pts[0].count == 2


def test_out_of_order_appends_query_sorted():
    s = store_with(agg(120_000), agg(0), agg(60_000))
    assert [p.start_ms for p in s.query("t1", "cpu", 0, 180_000)] == [0, 60_000, 120_000]


def test_range_is_half_open_on_window_start():
    s = store_with(agg(0), agg(60_000), agg(120_000))
    assert [p.start_ms for p in s.query("t1", "cpu", 60_000, 120_000)] == [60_000]


def test_identical_redelivery_is_duplicate_not_double():
    s = TimeSeriesStore()
    assert s.append(agg(0)) is AppendOutcome.STORED
    assert s.append(agg(0)) is AppendOutcome.DUPLICATE
    assert s.stats().points == 1 and s.stats().duplicates == 1


def test_conflicting_redelivery_refused_and_counted():
    s = store_with(agg(0))
    with pytest.raises(ConflictingPointError):
        s.append(agg(0, total=40.0, hi=30.0))
    assert s.stats().conflicts == 1
    assert s.query("t1", "cpu", 0, 60_000)[0].total == 30.0  # original stands


def test_same_start_different_window_size_coexists():
    s = store_with(agg(0, size=60_000), agg(0, size=300_000))
    assert [p.end_ms for p in s.query("t1", "cpu", 0, 60_000)] == [60_000, 300_000]


def test_tenant_isolation_by_construction():
    other = AggregationKey("t2", "dev-1", "cpu")
    s = store_with(agg(0), agg(0, key=other, total=100.0, lo=50.0, hi=50.0))
    pts = s.query("t1", "cpu", 0, 60_000)
    assert len(pts) == 1 and pts[0].total == 30.0
    assert s.query("nobody", "cpu", 0, 60_000) == ()


def test_source_filter_and_multi_source_order():
    a = AggregationKey("t1", "dev-a", "cpu")
    b = AggregationKey("t1", "dev-b", "cpu")
    s = store_with(agg(0, key=b), agg(0, key=a))
    assert [p.key.source for p in s.query("t1", "cpu", 0, 60_000)] == ["dev-a", "dev-b"]
    assert [p.key.source for p in s.query("t1", "cpu", 0, 60_000, source="dev-b")] == ["dev-b"]
    assert s.query("t1", "cpu", 0, 60_000, source="ghost") == ()


def test_metric_is_exact():
    s = store_with(agg(0))
    assert s.query("t1", "mem", 0, 60_000) == ()


@pytest.mark.parametrize("kw", [
    dict(count=0), dict(count=-1), dict(count=True),
    dict(total=float("nan")), dict(lo=float("inf")),
    dict(lo=25.0, hi=20.0),                 # min above max
    dict(total=100.0),                      # mean 50 outside [10, 20]
    dict(total=0.0),                        # mean 0 below min
])
def test_invalid_points_rejected(kw):
    with pytest.raises(InvalidPointError):
        TimeSeriesStore().append(agg(0, **kw))


def test_non_aggregate_rejected():
    with pytest.raises(InvalidPointError):
        TimeSeriesStore().append({"not": "an aggregate"})


def test_downsample_weighted_mean_not_mean_of_means():
    # Window A: 100 events averaging 10. Window B: 1 event of 110.
    # True mean = 1110/101 ~ 10.99; mean-of-means would say 60.
    s = store_with(
        agg(0, count=100, total=1000.0, lo=10.0, hi=10.0),
        agg(60_000, count=1, total=110.0, lo=110.0, hi=110.0),
    )
    (bucket,) = s.downsample("t1", "cpu", 0, 300_000, 300_000)
    assert bucket.windows == 2 and bucket.count == 101
    assert bucket.mean == pytest.approx(1110.0 / 101)
    assert bucket.minimum == 10.0 and bucket.maximum == 110.0
    assert (bucket.bucket_start_ms, bucket.bucket_end_ms) == (0, 300_000)


def test_downsample_buckets_epoch_aligned_and_gaps_absent():
    s = store_with(agg(0), agg(600_000))
    buckets = s.downsample("t1", "cpu", 0, 900_000, 300_000)
    assert [b.bucket_start_ms for b in buckets] == [0, 600_000]  # no zero bucket at 300k


def test_downsample_step_smaller_than_window():
    s = store_with(agg(0), agg(60_000))
    buckets = s.downsample("t1", "cpu", 0, 120_000, 60_000)
    assert [b.windows for b in buckets] == [1, 1]


@pytest.mark.parametrize("args", [
    (60_000, 60_000, 60_000), (120_000, 60_000, 60_000),
    (0, 60_000, 0), (0, 60_000, -5), (0, 60_000, True),
    (-1, 60_000, 60_000), (0, 400 * 24 * 3600 * 1000, 60_000),
    (0, 60_000, 40 * 24 * 3600 * 1000),
])
def test_invalid_queries_rejected(args):
    s = store_with(agg(0))
    with pytest.raises(InvalidQueryError):
        s.downsample("t1", "cpu", *args)


def test_blank_tenant_or_metric_rejected():
    s = store_with(agg(0))
    with pytest.raises(InvalidQueryError):
        s.query(" ", "cpu", 0, 60_000)
    with pytest.raises(InvalidQueryError):
        s.query("t1", "", 0, 60_000)


def test_prune_by_window_end_and_series_cleanup():
    s = store_with(agg(0), agg(60_000), agg(120_000))
    assert s.prune(60_000) == 1          # window [0,60k) ended at cutoff
    assert s.prune(90_000) == 0          # [60k,120k) not fully expired
    assert s.prune(10**9) == 2
    st = s.stats()
    assert st.points == 0 and st.series == 0 and st.pruned == 3


def test_cap_evicts_oldest_and_counts():
    s = TimeSeriesStore(max_points_per_series=2)
    for start in (0, 60_000, 120_000):
        s.append(agg(start))
    assert [p.start_ms for p in s.query("t1", "cpu", 0, 180_000)] == [60_000, 120_000]
    assert s.stats().evicted == 1


def test_cap_is_per_series():
    other = AggregationKey("t1", "dev-2", "cpu")
    s = TimeSeriesStore(max_points_per_series=1)
    s.append(agg(0)); s.append(agg(0, key=other)); s.append(agg(60_000))
    assert s.stats().points == 2 and s.stats().evicted == 1


def test_invalid_cap_rejected():
    with pytest.raises(InvalidQueryError):
        TimeSeriesStore(max_points_per_series=0)


def test_concurrent_appends_lose_nothing():
    s = TimeSeriesStore()
    def worker(base):
        for i in range(50):
            s.append(agg((base + i) * 60_000))
    threads = [threading.Thread(target=worker, args=(n * 50,)) for n in range(4)]
    for t in threads: t.start()
    for t in threads: t.join()
    assert s.stats().points == 200
    starts = [p.start_ms for p in s.query("t1", "cpu", 0, 200 * 60_000)]
    assert starts == sorted(starts) and len(set(starts)) == 200


def test_stats_counts():
    s = store_with(agg(0), agg(60_000))
    s.append(agg(0))
    st = s.stats()
    assert (st.series, st.points, st.stored, st.duplicates) == (1, 2, 2, 1)
