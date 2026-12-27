"""Formatters: the JSON envelope is a contract (docs/observability.md);
these tests pin its field names and the redaction behaviour."""
import json
import logging
import re

from app.observability.context import (
    bind_context,
    bind_tenant,
    reset_context,
    start_request_context,
)
from app.observability.formatter import JsonLogFormatter, TextLogFormatter

FAKE_KEY = "pm_live_" + "y" * 40


def make_record(message="hello", level=logging.INFO, **extra):
    record = logging.LogRecord(
        name="pulsemesh.ingest.access",
        level=level,
        pathname=__file__,
        lineno=1,
        msg=message,
        args=(),
        exc_info=extra.pop("exc_info", None),
    )
    for key, value in extra.items():
        setattr(record, key, value)
    return record


def test_json_envelope_fields():
    line = JsonLogFormatter("ingest").format(
        make_record("http_request", event="http_request", status=202)
    )
    payload = json.loads(line)
    assert payload["level"] == "INFO"
    assert payload["service"] == "ingest"
    assert payload["logger"] == "pulsemesh.ingest.access"
    assert payload["message"] == "http_request"
    assert payload["event"] == "http_request"
    assert payload["status"] == 202
    # ISO 8601 UTC, millisecond precision, sortable.
    assert re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", payload["ts"]
    )
    # No request bound: correlation fields are absent, not null.
    assert "request_id" not in payload
    assert "tenant_id" not in payload


def test_json_carries_correlation_ids_and_tenant():
    context = start_request_context(
        "req-12345678",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )
    token = bind_context(context)
    try:
        bind_tenant("acme")
        payload = json.loads(
            JsonLogFormatter("ingest").format(make_record())
        )
    finally:
        reset_context(token)
    assert payload["request_id"] == "req-12345678"
    assert payload["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert payload["span_id"] == context.span_id
    assert payload["parent_span_id"] == "00f067aa0ba902b7"
    assert payload["tenant_id"] == "acme"


def test_json_redacts_message_extras_and_nested():
    payload = json.loads(JsonLogFormatter("ingest").format(
        make_record(
            f"failed with {FAKE_KEY}",
            api_key=FAKE_KEY,
            headers={"x-api-key": FAKE_KEY},
            auth_enabled=True,
        )
    ))
    assert FAKE_KEY not in json.dumps(payload)
    assert payload["api_key"] == "[redacted]"
    assert payload["headers"]["x-api-key"] == "[redacted]"
    # Posture flags are not secrets and must stay readable.
    assert payload["auth_enabled"] is True


def test_json_exception_fields_are_redacted():
    try:
        raise RuntimeError(f"upstream rejected {FAKE_KEY}")
    except RuntimeError:
        import sys
        record = make_record(
            "unhandled_exception", level=logging.ERROR,
            exc_info=sys.exc_info(),
        )
    payload = json.loads(JsonLogFormatter("ingest").format(record))
    assert payload["error_type"] == "RuntimeError"
    assert FAKE_KEY not in payload["error_message"]


def test_json_survives_non_serialisable_extra():
    # Logging must never crash the request it describes.
    payload = json.loads(JsonLogFormatter("ingest").format(
        make_record(thing=object())
    ))
    assert "thing" in payload


def test_text_format_carries_same_ids():
    context = start_request_context("req-12345678", None)
    token = bind_context(context)
    try:
        line = TextLogFormatter("ingest").format(
            make_record("http_request", status=202, api_key=FAKE_KEY)
        )
    finally:
        reset_context(token)
    assert "INFO" in line
    assert "ingest" in line
    assert "http_request" in line
    assert "request_id=req-12345678" in line
    assert f"trace_id={context.trace_id}" in line
    assert "status=202" in line
    assert FAKE_KEY not in line
