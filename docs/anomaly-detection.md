# Anomaly detection (EWMA)

Week 2 roadmap item: anomaly detection v1. The detector lives in
`services/ingest/app/anomaly.py` and is a pure, per-stream component —
it is not wired into the ingest path yet. Wiring (which streams, what
an alert rule does with an assessment) belongs with the alert rules
engine, so detection can be judged on its own first.

## How it works

One `EwmaAnomalyDetector` per stream (per tenant, per event type, …).
Each observation is scored against the exponentially weighted mean
and variance of the observations **before** it, then folded into the
baseline:

```python
from app.anomaly import EwmaAnomalyDetector

detector = EwmaAnomalyDetector(alpha=0.1, threshold=3.0, min_samples=30)
assessment = detector.observe(events_per_minute)
if assessment.is_anomaly:
    ...  # assessment.z_score is signed; mean/stddev are the baseline used
```

- **EWMA, not a sliding window** — O(1) memory/time per stream, recent
  behaviour weighs more. `alpha` sets the adaptation rate: higher
  forgets sooner.
- **Warmup** — nothing is flagged until `min_samples` observations
  have been folded in. A fresh stream has no baseline worth paging on.
- **Score before folding in** — a spike cannot inflate the baseline it
  is judged against and mask itself.
- **Level shifts adapt** — a sustained new level flags at first, then
  becomes the new normal at a rate set by `alpha`. To freeze a
  baseline (e.g. during an incident), stop calling `observe`.
- **Flat baselines** — if the baseline variance is zero, any deviation
  is flagged with `z_score = ±inf`; the same value is not flagged.
- **Non-finite values are rejected** (`ValueError`) rather than
  absorbed: one NaN folded into an EWMA poisons the stream forever.

## Tuning notes

- `threshold=3.0` (≈3σ) is a starting point, not a law. Noisy streams
  want 4–5; quiet, high-stakes streams can go lower with a longer
  warmup.
- `alpha=0.1` gives an effective memory of roughly the last ~20
  observations. For per-minute metrics that is ~20 minutes of context.
- The detector is thread-safe; `snapshot()` exposes samples, mean,
  stddev and the anomaly count for health/debug endpoints, and
  `reset()` re-enters warmup after a known level change (a deploy).

## Try it

```bash
cd services/ingest
.venv/bin/python examples/anomaly_demo.py
```

The demo feeds a stable stream, a spike, and a sustained level shift,
and prints each assessment so the warmup → flag → adapt arc is visible.
