"""POST /v1/events/batch end to end: envelope, quota, saturation."""
import time

from fastapi.testclient import TestClient

from app.config import Settings, TenantKeyEntry
from app.eventlog import MemoryEventLog
from app.eventlog.errors import AppendFailedError
from app.main import create_app
from app.tenants import Tenant

NOW = int(time.time() * 1000)
KEY = "pm_live_test-key-with-enough-length"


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


def dev_client(**settings_over):
    settings = Settings(
        entries=(), auth_enabled=False, **settings_over
    )
    return TestClient(create_app(settings))


def auth_client(rate=100.0, burst=200, **settings_over):
    settings = Settings(
        entries=(
            TenantKeyEntry(
                tenant=Tenant(id="acme", rate_per_sec=rate, burst=burst),
                key=KEY,
            ),
        ),
        auth_enabled=True,
        **settings_over,
    )
    return TestClient(create_app(settings))


def test_batch_accepts_and_reports_offsets_in_order():
    client = dev_client()
    r = client.post(
        "/v1/events/batch",
        json={"events": [event(idempotency_key="a"),
                         event(idempotency_key="b")]},
    )
    assert r.status_code == 202
    body = r.json()
    assert body["summary"] == {
        "received": 2, "accepted": 2, "duplicates": 0,
        "rejected": 0, "errors": 0, "not_attempted": 0,
    }
    assert [x["offset"] for x in body["results"]] == [0, 1]
    assert client.get("/v1/events/count").json() == {"stored": 2}


def test_partial_failure_stores_the_good_items():
    client = dev_client()
    r = client.post(
        "/v1/events/batch",
        json={"events": [
            event(idempotency_key="good-1"),
            event(kind="banana"),
            "not-an-object",
            event(idempotency_key="good-2"),
        ]},
    )
    assert r.status_code == 202
    results = r.json()["results"]
    assert [x["status"] for x in results] == [
        "accepted", "rejected", "rejected", "accepted",
    ]
    assert results[1]["error_code"] == "validation"
    assert "kind" in results[1]["error"]
    assert client.get("/v1/events/count").json() == {"stored": 2}


def test_validation_error_does_not_echo_submitted_values():
    client = dev_client()
    secret = "s3cr3t-tag-value"
    r = client.post(
        "/v1/events/batch",
        json={"events": [event(kind="banana", tags={"k": secret})]},
    )
    assert r.status_code == 422  # every item rejected
    assert secret not in r.text


def test_duplicate_inside_and_across_batches():
    client = dev_client()
    payload = {"events": [event(idempotency_key="same"),
                          event(idempotency_key="same")]}
    first = client.post("/v1/events/batch", json=payload).json()
    assert [x["status"] for x in first["results"]] == [
        "accepted", "duplicate",
    ]
    assert first["results"][0]["offset"] == first["results"][1]["offset"]
    again = client.post("/v1/events/batch", json=payload).json()
    assert again["summary"]["duplicates"] == 2
    assert client.get("/v1/events/count").json() == {"stored": 1}


def test_retrying_a_distinct_batch_preserves_offsets_and_count():
    client = dev_client()
    payload = {"events": [
        event(idempotency_key="reading-a", ts_ms=1700000000000, value=0.2),
        event(idempotency_key="reading-b", ts_ms=1700000001000, value=0.7),
    ]}

    first = client.post("/v1/events/batch", json=payload)
    assert first.status_code == 202
    assert first.json()["summary"]["accepted"] == 2
    offsets = [item["offset"] for item in first.json()["results"]]
    assert offsets == [0, 1]
    count = client.get("/v1/events/count").json()
    assert count == {"stored": 2}

    retry = client.post("/v1/events/batch", json=payload)
    assert retry.status_code == 202
    body = retry.json()
    assert body["summary"]["duplicates"] == 2
    assert [item["status"] for item in body["results"]] == ["duplicate", "duplicate"]
    assert [item["offset"] for item in body["results"]] == offsets
    assert client.get("/v1/events/count").json() == count


def test_envelope_rules():
    client = dev_client(batch_max_events=2)
    assert client.post("/v1/events/batch", json={}).status_code == 422
    assert client.post(
        "/v1/events/batch", json={"events": []}
    ).status_code == 422
    assert client.post(
        "/v1/events/batch", json={"events": "nope"}
    ).status_code == 422
    assert client.post(
        "/v1/events/batch",
        json={"events": [event()], "extra": 1},
    ).status_code == 422
    too_many = client.post(
        "/v1/events/batch", json={"events": [event()] * 3}
    )
    assert too_many.status_code == 413
    assert "split" in too_many.json()["detail"]


def test_body_byte_limit_is_413_before_parsing_items():
    client = dev_client(batch_max_bytes=1024)
    big = event(tags={"blob": "x" * 5000})
    r = client.post("/v1/events/batch", json={"events": [big]})
    assert r.status_code == 413
    assert client.get("/v1/events/count").json() == {"stored": 0}


def test_malformed_json_is_422():
    client = dev_client()
    r = client.post(
        "/v1/events/batch",
        content=b"{not json",
        headers={"Content-Type": "application/json"},
    )
    assert r.status_code == 422


def test_batch_requires_auth_and_scopes_tenant_per_item():
    client = auth_client()
    assert client.post(
        "/v1/events/batch", json={"events": [event()]}
    ).status_code == 401
    r = client.post(
        "/v1/events/batch",
        json={"events": [
            event(idempotency_key="mine"),
            event(tenant_id="globex", idempotency_key="theirs"),
        ]},
        headers={"X-API-Key": KEY},
    )
    assert r.status_code == 202
    results = r.json()["results"]
    assert results[0]["status"] == "accepted"
    assert results[1]["status"] == "rejected"
    assert results[1]["error_code"] == "tenant_mismatch"


def test_quota_is_charged_per_event_all_or_nothing():
    # Burst of 3: a 4-event batch cannot pay, stores nothing.
    client = auth_client(rate=0.001, burst=3)
    headers = {"X-API-Key": KEY}
    r = client.post(
        "/v1/events/batch",
        json={"events": [event(idempotency_key=f"k{i}") for i in range(4)]},
        headers=headers,
    )
    assert r.status_code == 429
    assert "Retry-After" in r.headers
    count = client.get("/v1/events/count", headers=headers)
    # count itself costs 1 token; stored must still be 0.
    assert count.json() == {"stored": 0}
    ok = client.post(
        "/v1/events/batch",
        json={"events": [event(idempotency_key="x"),
                         event(idempotency_key="y")]},
        headers=headers,
    )
    assert ok.status_code == 202
    assert ok.headers["X-RateLimit-Remaining"] == "0"


def test_saturated_gate_answers_503_with_retry_after():
    settings = Settings(
        entries=(), auth_enabled=False,
        ingest_max_inflight=1, ingest_max_queue=0,
        ingest_queue_wait_ms=0,
    )
    app = create_app(settings)
    client = TestClient(app)
    held = app.state.admission_gate.acquire()
    try:
        r = client.post("/v1/events/batch", json={"events": [event()]})
        assert r.status_code == 503
        assert r.headers["Retry-After"] == "1"
        single = client.post("/v1/events", json=event())
        assert single.status_code == 503
        # Reads are not gated: operators can still see the service.
        assert client.get("/healthz").status_code == 200
        assert client.get("/v1/events/count").status_code == 200
    finally:
        held.release()
    assert client.post(
        "/v1/events/batch", json={"events": [event()]}
    ).status_code == 202
    health = client.get("/healthz").json()["ingest"]
    assert health["saturated_total"] == 2


class FlakyLog(MemoryEventLog):
    """Fails appends after the first, like a disk filling mid-batch."""

    def __init__(self):
        super().__init__()
        self.calls = 0

    def append(self, event):
        self.calls += 1
        if self.calls > 1:
            raise AppendFailedError("simulated storage failure")
        return super().append(event)


def test_storage_failure_mid_batch_is_partial_202():
    app = create_app(Settings.disabled(), event_log=FlakyLog())
    client = TestClient(app)
    r = client.post(
        "/v1/events/batch",
        json={"events": [event(idempotency_key=f"s{i}") for i in range(3)]},
    )
    assert r.status_code == 202
    assert [x["status"] for x in r.json()["results"]] == [
        "accepted", "error", "not_attempted",
    ]
    health = client.get("/healthz").json()["ingest"]
    assert health["storage_errors_total"] == 1


def test_healthz_reports_limits_and_counters():
    client = dev_client(batch_max_events=7, ingest_max_inflight=3)
    client.post("/v1/events/batch", json={"events": [event(), event()]})
    client.post("/v1/events", json=event())
    ingest = client.get("/healthz").json()["ingest"]
    assert ingest["batch_max_events"] == 7
    assert ingest["max_inflight"] == 3
    assert ingest["batches_total"] == 1
    assert ingest["batch_items_total"] == 2
    assert ingest["events_accepted_total"] == 3
    assert ingest["inflight"] == 0 and ingest["queued"] == 0


def test_batch_response_content_length_matches_body_at_asgi_level():
    """Regression (issue #2, found by Shivam Gupta): quota headers were
    copied from an empty Response, leaking content-length: 0 into the
    202 JSON response; real HTTP framing then dropped the summary.
    TestClient does not enforce framing, so assert on raw ASGI."""
    import asyncio
    import json as jsonlib

    app = create_app(Settings(entries=(), auth_enabled=False))
    payload = jsonlib.dumps({"events": [event()]}).encode()
    scope = {
        "type": "http", "asgi": {"version": "3.0"},
        "http_version": "1.1", "method": "POST", "scheme": "http",
        "path": "/v1/events/batch", "raw_path": b"/v1/events/batch",
        "query_string": b"", "root_path": "",
        "headers": [
            (b"host", b"test"),
            (b"content-type", b"application/json"),
            (b"content-length", str(len(payload)).encode()),
        ],
        "client": ("test", 1234), "server": ("test", 80),
    }
    messages = []
    sent = False

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": payload,
                    "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)

    asyncio.run(app(scope, receive, send))
    start = next(m for m in messages
                 if m["type"] == "http.response.start")
    body = b"".join(
        m.get("body", b"") for m in messages
        if m["type"] == "http.response.body"
    )
    assert start["status"] == 202
    headers = {k.decode().lower(): v.decode()
               for k, v in start["headers"]}
    assert int(headers["content-length"]) == len(body) > 0
    assert jsonlib.loads(body)["summary"]["accepted"] == 1
