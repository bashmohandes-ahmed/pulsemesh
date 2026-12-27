"""Middleware + access log, end to end through the real app:
ids correlate across response headers, error bodies and log
lines; secrets and payloads never appear in any of them."""
import json
import logging
import time

import pytest
from fastapi.testclient import TestClient

from app.config import Settings, TenantKeyEntry, load_settings
from app.main import create_app
from app.observability.formatter import JsonLogFormatter
from app.tenants import Tenant

NOW = int(time.time() * 1000)
API_KEY = "pm_live_" + "k" * 40
TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"


class ListHandler(logging.Handler):
    """Collects formatted lines, so assertions run on exactly what
    would land in the log file, not on record internals."""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.setFormatter(JsonLogFormatter("ingest"))
        self.lines = []

    def emit(self, record):
        self.lines.append(json.loads(self.format(record)))


@pytest.fixture()
def access_lines():
    handler = ListHandler()
    logger = logging.getLogger("pulsemesh.ingest.access")
    logger.addHandler(handler)
    try:
        yield handler.lines
    finally:
        logger.removeHandler(handler)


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


def dev_client():
    return TestClient(create_app(Settings.disabled()))


def test_response_echoes_ids_and_access_log_correlates(access_lines):
    client = dev_client()
    response = client.post(
        "/v1/events",
        json=event(),
        headers={
            "X-Request-ID": "client-req-1234",
            "traceparent": TRACEPARENT,
        },
    )
    assert response.status_code == 202
    assert response.headers["x-request-id"] == "client-req-1234"
    traceparent = response.headers["traceparent"]
    parts = traceparent.split("-")
    assert parts[1] == "4bf92f3577b34da6a3ce929d0e0e4736"  # same trace
    assert parts[2] != "00f067aa0ba902b7"  # fresh child span

    assert len(access_lines) == 1
    line = access_lines[0]
    assert line["event"] == "http_request"
    assert line["request_id"] == "client-req-1234"
    assert line["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert line["span_id"] == parts[2]
    assert line["parent_span_id"] == "00f067aa0ba902b7"
    assert line["method"] == "POST"
    assert line["route"] == "/v1/events"
    assert line["status"] == 202
    assert line["outcome"] == "success"
    assert line["level"] == "INFO"
    assert line["duration_ms"] >= 0
    # Developer mode: no authenticated tenant, so no tenant field.
    assert "tenant_id" not in line


def test_ids_generated_when_absent(access_lines):
    response = dev_client().get("/healthz")
    assert response.headers["x-request-id"]
    assert response.headers["traceparent"].startswith("00-")
    line = access_lines[0]
    assert line["request_id"] == response.headers["x-request-id"]
    assert line["route"] == "/healthz"


@pytest.mark.parametrize("bad_id", [
    "x", "has space-1234", "a" * 200,
])
def test_invalid_request_id_replaced_not_echoed(access_lines, bad_id):
    response = dev_client().get(
        "/healthz", headers={"X-Request-ID": bad_id}
    )
    assert response.headers["x-request-id"] != bad_id
    assert access_lines[0]["request_id"] == (
        response.headers["x-request-id"]
    )
    assert bad_id not in json.dumps(access_lines)


def test_invalid_traceparent_replaced_not_echoed(access_lines):
    response = dev_client().get(
        "/healthz", headers={"traceparent": "garbage-trace"}
    )
    assert "garbage-trace" not in response.headers["traceparent"]
    assert "garbage-trace" not in json.dumps(access_lines)
    assert access_lines[0]["trace_id"] in (
        response.headers["traceparent"]
    )


def test_unmatched_route_logs_template_not_raw_path(access_lines):
    # Scanner-chosen paths must not land in logs verbatim.
    response = dev_client().get("/wp-admin/secret-probe-1234")
    assert response.status_code == 404
    line = access_lines[0]
    assert line["route"] == "unmatched"
    assert line["status"] == 404
    assert line["outcome"] == "client_error"
    assert line["level"] == "WARNING"
    assert "secret-probe" not in json.dumps(access_lines)
    # Error body carries the request id for support correlation.
    assert response.json()["request_id"] == (
        response.headers["x-request-id"]
    )


def test_authenticated_tenant_logged_key_never_logged(access_lines):
    settings = Settings(
        entries=(TenantKeyEntry(
            tenant=Tenant(id="acme", rate_per_sec=100, burst=200),
            key=API_KEY,
        ),),
        auth_enabled=True,
    )
    client = TestClient(create_app(settings))
    response = client.post(
        "/v1/events", json=event(),
        headers={"X-API-Key": API_KEY},
    )
    assert response.status_code == 202
    assert access_lines[0]["tenant_id"] == "acme"
    assert API_KEY not in json.dumps(access_lines)


def test_failed_auth_logs_no_tenant_and_no_key(access_lines):
    settings = load_settings({
        "PULSEMESH_EVENT_LOG": "memory",
        "PULSEMESH_API_KEYS": f"acme:{API_KEY}:100:200",
    })
    client = TestClient(create_app(settings))
    response = client.post(
        "/v1/events",
        json=event(tenant_id="globex"),
        headers={"X-API-Key": "pm_live_wrong-key-value-123456"},
    )
    assert response.status_code == 401
    line = access_lines[0]
    assert line["status"] == 401
    # Neither the attempted key nor the payload's tenant claim is
    # logged: only an authenticated tenant may appear.
    assert "tenant_id" not in line
    assert "pm_live_wrong" not in json.dumps(access_lines)
    assert API_KEY not in json.dumps(access_lines)


def test_event_payload_never_in_access_log(access_lines):
    client = dev_client()
    response = client.post(
        "/v1/events",
        json=event(tags={"note": "payload-secret-marker-1234"}),
    )
    assert response.status_code == 202
    assert "payload-secret-marker" not in json.dumps(access_lines)


def test_error_body_shape_kept_plus_request_id(access_lines):
    client = dev_client()
    response = client.get("/v1/events/latest?limit=0")
    assert response.status_code == 422
    body = response.json()
    assert body["detail"] == "limit must be 1..100"
    assert body["request_id"] == response.headers["x-request-id"]
    assert access_lines[0]["request_id"] == body["request_id"]


def test_validation_error_does_not_echo_input(access_lines):
    client = dev_client()
    response = client.post(
        "/v1/events",
        json=event(kind="banana",
                   tags={"k": "payload-secret-marker-1234"}),
    )
    assert response.status_code == 422
    body = response.json()
    assert isinstance(body["detail"], list)
    assert body["detail"][0]["loc"] == ["body", "kind"]
    # FastAPI's default would echo the submitted event here.
    assert "input" not in body["detail"][0]
    assert "payload-secret-marker" not in json.dumps(body)
    assert body["request_id"] == response.headers["x-request-id"]


def test_unhandled_exception_logged_generic_500(access_lines):
    app = create_app(Settings.disabled())

    @app.get("/boom")
    def boom():
        raise RuntimeError(f"db exploded near {API_KEY}")

    client = TestClient(app, raise_server_exceptions=False)
    response = client.get(
        "/boom", headers={"X-Request-ID": "boom-req-12345"}
    )
    assert response.status_code == 500
    body = response.json()
    # Generic body: no exception text, no internals, but the id
    # that finds the log lines.
    assert body == {
        "detail": "internal server error",
        "request_id": "boom-req-12345",
    }
    assert response.headers["x-request-id"] == "boom-req-12345"
    assert API_KEY not in response.text

    events = [line["event"] for line in access_lines]
    assert events == ["unhandled_exception", "http_request"]
    error_line, access_line = access_lines
    assert error_line["level"] == "ERROR"
    assert error_line["error_type"] == "RuntimeError"
    assert API_KEY not in json.dumps(access_lines)
    assert access_line["status"] == 500
    assert access_line["outcome"] == "error"
    assert access_line["route"] == "/boom"
    # Both lines join on the same ids.
    assert error_line["request_id"] == access_line["request_id"]
    assert error_line["trace_id"] == access_line["trace_id"]


def test_one_access_line_per_request(access_lines):
    client = dev_client()
    client.get("/healthz")
    client.post("/v1/events", json=event())
    client.get("/v1/events/count")
    assert [line["route"] for line in access_lines] == [
        "/healthz", "/v1/events", "/v1/events/count",
    ]
    assert len({line["request_id"] for line in access_lines}) == 3
