import time

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)
NOW = int(time.time() * 1000)


def event(**over):
    base = {
        "tenant_id": "acme",
        "device_id": "sensor-1",
        "kind": "metric",
        "name": "cpu.load",
        "value": 0.42,
        "ts_ms": NOW,
    }
    base.update(over)
    return base


def test_healthz():
    r = client.get("/healthz")
    assert r.status_code == 200 and r.json()["status"] == "ok"


def test_accepts_valid_event():
    r = client.post("/v1/events", json=event())
    assert r.status_code == 202 and r.json()["accepted"] is True


def test_idempotent_retry_stored_once():
    e = event(idempotency_key="fixed-key-1")
    assert client.post("/v1/events", json=e).json()["duplicate"] is False
    assert client.post("/v1/events", json=e).json()["duplicate"] is True


def test_rejects_far_future_timestamp():
    r = client.post("/v1/events", json=event(ts_ms=NOW + 10 * 60 * 1000))
    assert r.status_code == 422


def test_rejects_unknown_kind():
    r = client.post("/v1/events", json=event(kind="banana"))
    assert r.status_code == 422
