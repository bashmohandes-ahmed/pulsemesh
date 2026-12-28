"""EWMA anomaly detection for metric streams (Week 2, roadmap item).

One detector per stream (e.g. per tenant, per event type). Each
observation is scored against the exponentially weighted mean and
variance of the observations *before* it, then folded into the
statistics — so a spike cannot inflate the baseline it is judged
against and mask itself.

Design choices, deliberately boring:

- EWMA (West 1979 incremental form) instead of a sliding window:
  O(1) memory and time per stream, no window to size, and recent
  behaviour weighs more than last week's, which is what an alert
  rule wants.
- A warmup period (``min_samples``): a fresh stream has no baseline,
  and paging on the third event ever seen teaches operators to
  ignore the pager. Warmup observations still update the baseline.
- Scoring before updating, and no clipping of anomalous values:
  a sustained level shift *should* become the new normal over time,
  at a rate set by ``alpha``. Alert rules that need "never adapt"
  should freeze the detector (``observe`` is the only mutator, so
  not calling it is the freeze).
- Non-finite values are rejected, not absorbed: one NaN folded into
  an EWMA poisons the stream forever.

This is detection, not alerting: turning assessments into pages
(dedup, severity, routing) belongs to the alert rules engine.
"""
from __future__ import annotations

import math
import threading
from dataclasses import dataclass


@dataclass(frozen=True)
class AnomalyAssessment:
    """The verdict on one observation, scored before it was folded in."""

    value: float
    mean: float  # baseline mean before this observation (0.0 if none yet)
    stddev: float  # baseline EWMA stddev before this observation
    z_score: float  # signed; math.inf when baseline variance is zero
    is_anomaly: bool
    samples: int  # observations folded in before this one


@dataclass(frozen=True)
class DetectorSnapshot:
    samples: int
    mean: float
    stddev: float
    anomalies_total: int


class EwmaAnomalyDetector:
    """Thread-safe EWMA z-score detector for a single stream.

    ``alpha`` is the EWMA smoothing factor in (0, 1]: higher adapts
    faster and forgets sooner. ``threshold`` is the |z| at or above
    which an observation is anomalous. ``min_samples`` observations
    must be folded in before anything can be flagged.
    """

    def __init__(
        self,
        *,
        alpha: float = 0.1,
        threshold: float = 3.0,
        min_samples: int = 30,
    ) -> None:
        if not 0.0 < alpha <= 1.0:
            raise ValueError(f"alpha must be in (0, 1], got {alpha!r}")
        if not math.isfinite(threshold) or threshold <= 0:
            raise ValueError(f"threshold must be positive, got {threshold!r}")
        if min_samples < 2:
            raise ValueError(
                f"min_samples must be >= 2 (variance needs a pair), got {min_samples!r}"
            )
        self._alpha = alpha
        self._threshold = threshold
        self._min_samples = min_samples
        self._lock = threading.Lock()
        self._samples = 0
        self._mean = 0.0
        self._variance = 0.0
        self._anomalies_total = 0

    def observe(self, value: float) -> AnomalyAssessment:
        """Score ``value`` against the current baseline, then fold it in."""
        if not math.isfinite(value):
            raise ValueError(f"value must be finite, got {value!r}")
        with self._lock:
            mean_before = self._mean
            stddev_before = math.sqrt(self._variance)
            samples_before = self._samples

            if samples_before == 0:
                z_score = 0.0
            elif stddev_before == 0.0:
                # A perfectly flat baseline: any deviation is
                # infinitely many stddevs away. Same value is not.
                z_score = 0.0 if value == mean_before else math.copysign(
                    math.inf, value - mean_before
                )
            else:
                z_score = (value - mean_before) / stddev_before

            is_anomaly = (
                samples_before >= self._min_samples
                and abs(z_score) >= self._threshold
            )
            if is_anomaly:
                self._anomalies_total += 1

            # Fold in (West's incremental EWMA mean/variance).
            if samples_before == 0:
                self._mean = value
                self._variance = 0.0
            else:
                delta = value - self._mean
                self._mean += self._alpha * delta
                self._variance = (1.0 - self._alpha) * (
                    self._variance + self._alpha * delta * delta
                )
            self._samples += 1

            return AnomalyAssessment(
                value=value,
                mean=mean_before,
                stddev=stddev_before,
                z_score=z_score,
                is_anomaly=is_anomaly,
                samples=samples_before,
            )

    def snapshot(self) -> DetectorSnapshot:
        with self._lock:
            return DetectorSnapshot(
                samples=self._samples,
                mean=self._mean,
                stddev=math.sqrt(self._variance),
                anomalies_total=self._anomalies_total,
            )

    def reset(self) -> None:
        """Forget the baseline (e.g. after a known deploy changes the
        stream's level). The detector re-enters warmup."""
        with self._lock:
            self._samples = 0
            self._mean = 0.0
            self._variance = 0.0
            self._anomalies_total = 0
