"""EWMA anomaly detector: warmup, scoring order, flat baselines."""
import math
import threading

import pytest

from app.anomaly import EwmaAnomalyDetector


def warmed(alpha=0.1, threshold=3.0, min_samples=30, level=100.0):
    detector = EwmaAnomalyDetector(
        alpha=alpha, threshold=threshold, min_samples=min_samples
    )
    # Alternating ±1 around the level gives a small, stable variance.
    for i in range(min_samples):
        detector.observe(level + (1.0 if i % 2 else -1.0))
    return detector


def test_warmup_never_flags():
    detector = EwmaAnomalyDetector(min_samples=30)
    for _ in range(29):
        assert not detector.observe(100.0).is_anomaly
    # Even a wild value during warmup is folded in, not flagged.
    assert not detector.observe(10_000.0).is_anomaly


def test_spike_after_warmup_is_flagged_with_signed_z():
    detector = warmed()
    up = detector.observe(200.0)
    assert up.is_anomaly
    assert up.z_score > 3.0
    assert up.samples == 30

    detector = warmed()
    down = detector.observe(0.0)
    assert down.is_anomaly
    assert down.z_score < -3.0


def test_typical_value_is_not_flagged():
    detector = warmed()
    assessment = detector.observe(100.5)
    assert not assessment.is_anomaly
    assert abs(assessment.z_score) < 3.0


def test_scoring_happens_before_folding_in():
    # The reported baseline must not include the observation itself,
    # or a spike would partly excuse itself.
    detector = warmed()
    before = detector.snapshot()
    assessment = detector.observe(200.0)
    assert assessment.mean == pytest.approx(before.mean)
    assert assessment.stddev == pytest.approx(before.stddev)
    assert detector.snapshot().mean > before.mean


def test_flat_baseline_flags_any_deviation():
    detector = EwmaAnomalyDetector(min_samples=10)
    for _ in range(10):
        detector.observe(42.0)
    assert not detector.observe(42.0).is_anomaly
    deviation = detector.observe(43.0)
    assert deviation.is_anomaly
    assert deviation.z_score == math.inf


def test_level_shift_eventually_becomes_normal():
    detector = warmed()
    # Sustained new level: early observations flag, then EWMA adapts.
    flags = [detector.observe(130.0).is_anomaly for _ in range(200)]
    assert flags[0]
    assert not flags[-1]
    assert detector.snapshot().mean == pytest.approx(130.0, abs=0.5)


def test_anomalies_are_counted_and_reset_clears():
    detector = warmed()
    detector.observe(500.0)
    assert detector.snapshot().anomalies_total == 1
    detector.reset()
    snap = detector.snapshot()
    assert (snap.samples, snap.anomalies_total) == (0, 0)
    assert not detector.observe(500.0).is_anomaly  # warmup again


def test_non_finite_values_are_rejected_without_poisoning():
    detector = warmed()
    for bad in (math.nan, math.inf, -math.inf):
        with pytest.raises(ValueError):
            detector.observe(bad)
    assert detector.snapshot().samples == 30
    assert math.isfinite(detector.snapshot().mean)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"alpha": 0.0},
        {"alpha": 1.5},
        {"threshold": 0.0},
        {"threshold": -1.0},
        {"min_samples": 1},
    ],
)
def test_invalid_config_is_rejected(kwargs):
    with pytest.raises(ValueError):
        EwmaAnomalyDetector(**kwargs)


def test_concurrent_observations_are_not_lost():
    detector = EwmaAnomalyDetector(min_samples=2)

    def hammer():
        for _ in range(500):
            detector.observe(10.0)

    threads = [threading.Thread(target=hammer) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert detector.snapshot().samples == 4000
