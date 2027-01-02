"""Day 13: ingest -> aggregation -> time-series pipeline.

The dashboard finally charts real ingested data: stored metric
events aggregate into windows, finalised windows land in the query
store, duplicates/late/non-metric events are counted honestly,
and startup replay rebuilds the store from the durable log.
"""
import time

from fastapi.testclient import TestClient

from app.config import Settings
from app.eventlog import MemoryEventLog
from app.main import create_app
from app.pipeline import Pipeline
from app.timeseries import TimeSeriesStore

# A fixed past epoch minute so windows are deterministic and the
# far-future guard never bites.
BASE = 1_700_000_040_000  # aligned to a 60s boundary


def metric(ts_ms, value, key, **over):
    event = {
        "tenant_id": "acme",
        "device_id": "sensor-1",
        "kind": "metric",
        "name": "cpu.load",
        "value": value,
        "ts_ms": ts_ms,
        "tags": {},
        "idempotency_key": key,
    }
    event.update(over)
    return event


def test_window_finalises_into_store_after_lateness():
    store = TimeSeriesStore()
    pipe = Pipeline(store, window_ms=60_000, allowed_lateness_ms=30_000)
    pipe.feed(metric(BASE + 1_000, 10.0, "a"))
    pipe.feed(metric(BASE + 2_000, 20.0, "b"))
    # Nothing finalised yet: event time has not moved past the
    # window end + lateness.
    assert store.stats().points == 0
    # An event 91s later pushes the watermark past [BASE, BASE+60s).
    pipe.feed(metric(BASE + 91_000, 99.0, "c"))
    assert store.stats().points == 1
    summaries = store.series_summaries("acme")
    assert len(summaries) == 1
    assert summaries[0].key.source == "sensor-1"
    assert summaries[0].key.metric == "cpu.load"
    stats = pipe.stats()
    assert stats.fed_total == 3 and stats.emitted_total == 1
    assert stats.watermark_ms == BASE + 61_000


def test_duplicate_late_and_non_metric_are_counted_not_merged():
    store = TimeSeriesStore()
    pipe = Pipeline(store, window_ms=60_000, allowed_lateness_ms=0)
    pipe.feed(metric(BASE, 5.0, "dup"))
    pipe.feed(metric(BASE, 5.0, "dup"))          # duplicate key
    pipe.feed(metric(BASE + 120_000, 1.0, "later"))  # finalises BASE
    pipe.feed(metric(BASE + 1_000, 7.0, "late"))     # too late
    pipe.feed(metric(BASE + 121_000, None, "log",
                     kind="log"))                     # non-metric
    pipe.feed({"kind": "metric", "value": "hot"})     # malformed
    stats = pipe.stats()
    assert stats.duplicate_total == 1
    assert stats.late_total == 1
    assert stats.skipped_total == 2
    # The stored point is the original 5.0 alone: the duplicate did
    # not double it and the late 7.0 was not merged into history.
    points = store.query("acme", "cpu.load", BASE, BASE + 60_000,
                         source="sensor-1")
    assert len(points) == 1
    assert points[0].count == 1 and points[0].total == 5.0


def test_replay_rebuilds_store_from_log():
    log = MemoryEventLog()
    for event in (metric(BASE, 2.0, "r1"),
                  metric(BASE + 1_000, 4.0, "r2"),
                  metric(BASE + 200_000, 8.0, "r3")):
        log.append(event)
    store = TimeSeriesStore()
    pipe = Pipeline(store, window_ms=60_000, allowed_lateness_ms=0)
    assert pipe.replay(log) == 3
    assert pipe.stats().replayed_total == 3
    points = store.query("acme", "cpu.load", BASE, BASE + 60_000,
                         source="sensor-1")
    assert len(points) == 1 and points[0].count == 2
    assert points[0].total == 6.0
    # Replay again over the same store: dedupe makes it a no-op.
    pipe.replay(log)
    assert store.stats().points == 1


def test_ingested_events_reach_query_api_and_dashboard_data():
    settings = Settings(entries=(), auth_enabled=False,
                        aggregation_window_ms=60_000,
                        allowed_lateness_ms=0)
    client = TestClient(create_app(settings))
    now_minute = int(time.time() * 1000) // 60_000 * 60_000
    old = now_minute - 180_000
    for i, value in enumerate((10.0, 30.0)):
        r = client.post("/v1/events", json=metric(
            old + i * 1_000, value, f"e2e-{i}"))
        assert r.status_code == 202
    # A current event advances the watermark past the old window.
    r = client.post("/v1/events", json=metric(
        now_minute, 1.0, "e2e-now"))
    assert r.status_code == 202

    series = client.get("/v1/metrics/series",
                        params={"tenant_id": "acme"}).json()
    assert series["series"], "dashboard data must not be empty"
    assert series["series"][0]["metric"] == "cpu.load"

    body = client.get("/v1/metrics/query", params={
        "tenant_id": "acme", "metric": "cpu.load",
        "start_ms": old, "end_ms": old + 60_000}).json()
    assert len(body["points"]) == 1
    assert body["points"][0]["count"] == 2
    assert body["points"][0]["total"] == 40.0

    health = client.get("/healthz").json()
    assert health["pipeline"]["emitted_total"] >= 1
    assert health["pipeline"]["window_ms"] == 60_000
    assert "cpu.load" not in str(health["pipeline"])


def test_batch_events_feed_pipeline_once():
    settings = Settings(entries=(), auth_enabled=False,
                        aggregation_window_ms=60_000,
                        allowed_lateness_ms=0)
    app = create_app(settings)
    client = TestClient(app)
    now_minute = int(time.time() * 1000) // 60_000 * 60_000
    old = now_minute - 180_000
    batch = {"events": [metric(old, 3.0, "batch-1"),
                        metric(old, 3.0, "batch-1"),  # duplicate
                        metric(now_minute, 1.0, "batch-now")]}
    r = client.post("/v1/events/batch", json=batch)
    assert r.status_code == 202
    stats = app.state.pipeline.stats()
    assert stats.fed_total == 2  # duplicate never reaches pipeline
    points = app.state.timeseries_store.query(
        "acme", "cpu.load", old, old + 60_000, source="sensor-1")
    assert len(points) == 1 and points[0].count == 1
