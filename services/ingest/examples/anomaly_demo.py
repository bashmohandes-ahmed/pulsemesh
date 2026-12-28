"""Runnable demo of the EWMA anomaly detector.

    cd services/ingest
    .venv/bin/python examples/anomaly_demo.py

Feeds a stable stream (warmup), one spike, then a sustained level
shift, printing each assessment: watch the spike flag immediately
and the level shift flag, then stop flagging as the baseline adapts.
"""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

from app.anomaly import EwmaAnomalyDetector  # noqa: E402


def show(label: str, detector: EwmaAnomalyDetector, values: list[float]) -> None:
    for value in values:
        a = detector.observe(value)
        flag = "ANOMALY" if a.is_anomaly else "ok"
        print(
            f"{label:12} value={a.value:7.1f} baseline={a.mean:7.2f}±{a.stddev:5.2f} "
            f"z={a.z_score:+8.2f} samples={a.samples:3d} {flag}"
        )


def main() -> None:
    detector = EwmaAnomalyDetector(alpha=0.1, threshold=3.0, min_samples=30)
    show("warmup", detector, [100.0 + (1.0 if i % 2 else -1.0) for i in range(30)])
    show("spike", detector, [200.0, 100.0])
    # Fresh detector for the shift: the spike above legitimately
    # widened the first detector's variance, which would hide it.
    detector = EwmaAnomalyDetector(alpha=0.1, threshold=3.0, min_samples=30)
    for i in range(30):
        detector.observe(100.0 + (1.0 if i % 2 else -1.0))
    show("level shift", detector, [130.0] * 12)
    snap = detector.snapshot()
    print(
        f"\nsnapshot: samples={snap.samples} mean={snap.mean:.2f} "
        f"stddev={snap.stddev:.2f} anomalies_total={snap.anomalies_total}"
    )


if __name__ == "__main__":
    main()
