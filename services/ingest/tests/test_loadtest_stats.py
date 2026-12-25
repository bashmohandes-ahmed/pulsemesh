import pytest

from tools.loadtest.stats import percentile, summarize


def test_percentile_interpolates_between_ranks():
    values = [0.0, 10.0, 20.0, 30.0]
    assert percentile(values, 0) == 0.0
    assert percentile(values, 50) == 15.0
    assert percentile(values, 100) == 30.0


def test_percentile_single_sample():
    assert percentile([7.5], 99) == 7.5


def test_percentile_rejects_bad_input():
    with pytest.raises(ValueError):
        percentile([], 50)
    with pytest.raises(ValueError):
        percentile([1.0], 101)


def test_summarize_known_distribution():
    s = summarize([float(i) for i in range(1, 101)])  # 1..100 ms
    assert s.count == 100
    assert s.min_ms == 1 and s.max_ms == 100
    assert s.mean_ms == pytest.approx(50.5)
    assert s.p50_ms == pytest.approx(50.5)
    assert s.p99_ms == pytest.approx(99.01)
    assert sum(s.histogram.values()) == 100
    assert s.histogram["<=1"] == 1
    assert s.histogram[">1000"] == 0


def test_summarize_refuses_empty_or_negative():
    with pytest.raises(ValueError):
        summarize([])
    with pytest.raises(ValueError):
        summarize([1.0, -0.5])
