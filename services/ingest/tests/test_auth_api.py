"""End-to-end auth + rate limiting through the HTTP API."""
import time

from fastapi.testclient import TestClient

from app.config import Settings, TenantKeyEntry, load_settings
from app.main import create_app
from app.tenants import Tenant

NOW = int(time.time() * 1000)
ACME_KEY = "pm_live_acme-test-key-0123456789"
GLOBEX_KEY = "pm_live_globex-test-key-0123456789"
TINY_KEY = "pm_live_tiny-test-key-0123456789"


def make_client() -> TestClient:
    settings = Settings(
        entries=(
            TenantKeyEntry(Tenant("acme", 1000.0, 1000), ACME_KEY),
            TenantKeyEntry(Tenant("globex", 1000.0, 1000), GLOBEX_KEY),
            # Deliberately tiny allowance for the 429 test; the slow
            # refill means the test cannot flake on timing.
            TenantKeyEntry(Tenant("tiny", 0.01, 2), TINY_KEY),
        ),
        auth_enabled=True,
    )
    return TestClient(create_app(settings))


def event(tenant_id="acme", **over):
    base = {
        "tenant_id": tenant_id,
        "device_id": "sensor-1",
        "kind": "metric",
        "name": "cpu.load",
        "value": 0.42,
        "ts_ms": NOW,
    }
    base.update(over)
    return base


def auth(key):
    return {"X-API-Key": key}


# --- authentication -------------------------------------------------------

def test_missing_key_is_401_on_all_v1_routes():
    client = make_client()
    assert client.post("/v1/events", json=event()).status_code == 401
    assert client.get("/v1/events/count").status_code == 401
    assert client.get("/v1/events/latest").status_code == 401
    assert client.get("/v1/events/replay").status_code == 401


def test_invalid_key_is_401():
    client = make_client()
    r = client.post(
        "/v1/events", json=event(), headers=auth("pm_live_wrong-key-00000000")
    )
    assert r.status_code == 401


def test_healthz_is_public_and_reports_auth():
    client = make_client()
    r = client.get("/healthz")  # no key at all
    assert r.status_code == 200
    assert r.json()["auth_enabled"] is True


def test_valid_key_accepted_with_rate_limit_headers():
    client = make_client()
    r = client.post("/v1/events", json=event(), headers=auth(ACME_KEY))
    assert r.status_code == 202
    # Day 3: the ack carries the durable log offset.
    assert r.json() == {"accepted": True, "duplicate": False, "offset": 0}
    assert r.headers["X-RateLimit-Limit"] == "1000"
    assert r.headers["X-RateLimit-Remaining"] == "999"


def test_writing_as_another_tenant_is_403_and_stores_nothing():
    client = make_client()
    r = client.post(
        "/v1/events", json=event("globex"), headers=auth(ACME_KEY)
    )
    assert r.status_code == 403
    count = client.get("/v1/events/count", headers=auth(GLOBEX_KEY))
    assert count.json()["stored"] == 0


# --- tenant scoping -------------------------------------------------------

def test_count_and_latest_are_scoped_to_the_caller():
    client = make_client()
    client.post("/v1/events", json=event("acme", name="a1"), headers=auth(ACME_KEY))
    client.post("/v1/events", json=event("acme", name="a2"), headers=auth(ACME_KEY))
    client.post(
        "/v1/events", json=event("globex", name="g1"), headers=auth(GLOBEX_KEY)
    )

    assert client.get("/v1/events/count", headers=auth(ACME_KEY)).json() == {
        "stored": 2
    }
    assert client.get("/v1/events/count", headers=auth(GLOBEX_KEY)).json() == {
        "stored": 1
    }

    latest = client.get("/v1/events/latest", headers=auth(GLOBEX_KEY)).json()
    assert [e["name"] for e in latest] == ["g1"]


def test_idempotency_keys_are_scoped_per_tenant():
    client = make_client()
    shared = {"idempotency_key": "boot-1"}
    r1 = client.post(
        "/v1/events", json=event("acme", **shared), headers=auth(ACME_KEY)
    )
    r2 = client.post(
        "/v1/events", json=event("globex", **shared), headers=auth(GLOBEX_KEY)
    )
    # Same key, different tenants: both are first deliveries.
    assert r1.json()["duplicate"] is False
    assert r2.json()["duplicate"] is False
    # Same tenant retrying is still a duplicate.
    r3 = client.post(
        "/v1/events", json=event("acme", **shared), headers=auth(ACME_KEY)
    )
    assert r3.json()["duplicate"] is True


# --- rate limiting --------------------------------------------------------

def test_rate_limit_returns_429_with_retry_after():
    client = make_client()
    headers = auth(TINY_KEY)
    assert client.post(
        "/v1/events", json=event("tiny"), headers=headers
    ).status_code == 202
    assert client.post(
        "/v1/events", json=event("tiny"), headers=headers
    ).status_code == 202

    r = client.post("/v1/events", json=event("tiny"), headers=headers)
    assert r.status_code == 429
    assert int(r.headers["Retry-After"]) >= 1
    assert r.headers["X-RateLimit-Limit"] == "2"
    assert r.headers["X-RateLimit-Remaining"] == "0"


def test_rate_limit_is_per_tenant_not_global():
    client = make_client()
    for _ in range(2):
        client.post("/v1/events", json=event("tiny"), headers=auth(TINY_KEY))
    assert client.post(
        "/v1/events", json=event("tiny"), headers=auth(TINY_KEY)
    ).status_code == 429
    # acme's allowance is untouched by tiny exhausting its own.
    assert client.post(
        "/v1/events", json=event("acme"), headers=auth(ACME_KEY)
    ).status_code == 202


# --- developer mode + env wiring ------------------------------------------

def test_dev_mode_needs_no_key_and_says_so():
    client = TestClient(create_app(Settings.disabled()))
    assert client.get("/healthz").json()["auth_enabled"] is False
    r = client.post("/v1/events", json=event())
    assert r.status_code == 202
    assert "X-RateLimit-Limit" not in r.headers


def test_create_app_reads_keys_from_environment(monkeypatch):
    monkeypatch.setenv(
        "PULSEMESH_API_KEYS", f"acme:{ACME_KEY}:100:200"
    )
    # Pin the log to memory: this test is about env wiring, and the
    # default durable path would leak state between test runs.
    monkeypatch.setenv("PULSEMESH_EVENT_LOG", "memory")
    assert load_settings().auth_enabled is True
    client = TestClient(create_app())  # no explicit settings
    assert client.post("/v1/events", json=event()).status_code == 401
    assert client.post(
        "/v1/events", json=event(), headers=auth(ACME_KEY)
    ).status_code == 202
