"""Day 3 through the HTTP API: offsets, restart, replay, health."""
import time

from fastapi.testclient import TestClient

from app.config import Settings, TenantKeyEntry
from app.eventlog import MemoryEventLog
from app.eventlog.errors import AppendFailedError
from app.main import create_app
from app.tenants import Tenant

NOW = int(time.time() * 1000)
ACME_KEY = "pm_live_acme-test-key-0123456789"
GLOBEX_KEY = "pm_live_globex-test-key-0123456789"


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


def authed_settings(path=None):
    return Settings(
        entries=(
            TenantKeyEntry(Tenant("acme", 1000.0, 1000), ACME_KEY),
            TenantKeyEntry(Tenant("globex", 1000.0, 1000), GLOBEX_KEY),
        ),
        auth_enabled=True,
        event_log_path=str(path) if path else None,
    )


def test_post_returns_increasing_offsets_and_duplicate_original():
    client = TestClient(create_app(Settings.disabled()))
    r1 = client.post("/v1/events", json=event(idempotency_key="a"))
    r2 = client.post("/v1/events", json=event(idempotency_key="b"))
    retry = client.post("/v1/events", json=event(idempotency_key="a"))
    assert r1.json() == {"accepted": True, "duplicate": False, "offset": 0}
    assert r2.json()["offset"] == 1
    assert retry.json() == {"accepted": True, "duplicate": True, "offset": 0}
    assert client.get("/v1/events/count").json() == {"stored": 2}


def test_events_survive_restart_with_dedupe_and_reads(tmp_path):
    path = tmp_path / "events.log"
    settings = authed_settings(path)

    first_app = create_app(settings)
    client = TestClient(first_app)
    client.post("/v1/events", json=event(name="before-restart",
                                         idempotency_key="boot-1"),
                headers=auth(ACME_KEY))
    client.post("/v1/events", json=event("globex", name="g1"),
                headers=auth(GLOBEX_KEY))
    first_app.state.event_log.close()  # simulate process exit

    second_app = create_app(settings)  # recovery replays the log
    client = TestClient(second_app)
    assert client.get("/v1/events/count",
                      headers=auth(ACME_KEY)).json() == {"stored": 1}
    latest = client.get("/v1/events/latest",
                        headers=auth(ACME_KEY)).json()
    assert [e["name"] for e in latest] == ["before-restart"]
    # The pre-restart delivery is still recognised as a duplicate.
    retry = client.post(
        "/v1/events",
        json=event(name="before-restart", idempotency_key="boot-1"),
        headers=auth(ACME_KEY),
    )
    assert retry.json() == {
        "accepted": True, "duplicate": True, "offset": 0,
    }
    health = client.get("/healthz").json()["event_log"]
    assert health["mode"] == "file"
    assert health["durable"] is True
    assert health["records"] == 2
    assert health["next_offset"] == 2
    assert health["recovery"]["records_recovered"] == 2
    assert health["recovery"]["truncated_bytes"] == 0
    second_app.state.event_log.close()


def test_healthz_reports_torn_tail_truncation(tmp_path):
    path = tmp_path / "events.log"
    settings = authed_settings(path)
    app = create_app(settings)
    TestClient(app).post("/v1/events", json=event(),
                         headers=auth(ACME_KEY))
    app.state.event_log.close()
    with open(path, "ab") as fh:  # crash mid-write of the next event
        fh.write(b"\x00\x00\x10\x00partial")

    app = create_app(settings)
    health = TestClient(app).get("/healthz").json()["event_log"]
    assert health["records"] == 1
    assert health["recovery"]["truncated_bytes"] > 0
    assert health["recovery"]["reason"]
    app.state.event_log.close()


def test_healthz_memory_mode_says_not_durable():
    client = TestClient(create_app(Settings.disabled()))
    health = client.get("/healthz").json()["event_log"]
    assert health["mode"] == "memory"
    assert health["durable"] is False
    assert health["records"] == 0


def test_replay_endpoint_pages_and_scopes_to_tenant():
    client = TestClient(create_app(authed_settings()))
    for i in range(5):
        client.post("/v1/events", json=event(name=f"a{i}"),
                    headers=auth(ACME_KEY))
        client.post("/v1/events", json=event("globex", name=f"g{i}"),
                    headers=auth(GLOBEX_KEY))

    page1 = client.get(
        "/v1/events/replay?from_offset=0&limit=2",
        headers=auth(ACME_KEY),
    ).json()
    assert [r["offset"] for r in page1["records"]] == [0, 2]
    assert page1["next_offset"] == 3  # resume after last returned

    page2 = client.get(
        f"/v1/events/replay?from_offset={page1['next_offset']}&limit=100",
        headers=auth(ACME_KEY),
    ).json()
    assert [r["offset"] for r in page2["records"]] == [4, 6, 8]
    # Short page = caught up: next_offset is the log tail, so a
    # polling consumer picks up future appends without rescanning.
    assert page2["next_offset"] == 10
    assert all(
        r["event"]["tenant_id"] == "acme" for r in page2["records"]
    )

    # Caught-up poll: empty page, cursor stays at the tail.
    page3 = client.get(
        "/v1/events/replay?from_offset=10", headers=auth(ACME_KEY)
    ).json()
    assert page3 == {"records": [], "next_offset": 10}


def test_replay_validates_arguments():
    client = TestClient(create_app(Settings.disabled()))
    assert client.get(
        "/v1/events/replay?from_offset=-1").status_code == 422
    assert client.get("/v1/events/replay?limit=0").status_code == 422
    assert client.get("/v1/events/replay?limit=1001").status_code == 422


class FailingLog(MemoryEventLog):
    def append(self, event):
        raise AppendFailedError("disk full")


def test_append_failure_is_503_never_a_false_ack():
    app = create_app(Settings.disabled(), event_log=FailingLog())
    client = TestClient(app)
    r = client.post("/v1/events", json=event())
    assert r.status_code == 503
    assert client.get("/v1/events/count").json() == {"stored": 0}


def test_oversized_event_is_413():
    client = TestClient(create_app(Settings.disabled()))
    r = client.post(
        "/v1/events",
        json=event(tags={"blob": "x" * 1_100_000}),
    )
    assert r.status_code == 413
    assert client.get("/v1/events/count").json() == {"stored": 0}


def test_importing_main_does_not_open_the_log(tmp_path):
    # The module-level app is lazy: importing app.main (as tests and
    # tooling do) must not create the default data/ log file. Only
    # serving (uvicorn app.main:app) opens it.
    import os
    import subprocess
    import sys
    from pathlib import Path

    ingest_dir = Path(__file__).resolve().parent.parent
    env = {**os.environ, "PYTHONPATH": str(ingest_dir)}
    env.pop("PULSEMESH_EVENT_LOG", None)
    subprocess.run(
        [sys.executable, "-c", "import app.main"],
        cwd=tmp_path, env=env, check=True,
        capture_output=True, text=True,
    )
    assert not (tmp_path / "data").exists()
