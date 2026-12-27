"""Redaction: the pipeline-level guarantee that credentials never
reach a log line, even when a call site passes them by mistake."""
import pytest

from app.observability.redaction import (
    REDACTED,
    is_secret_field_name,
    redact_any,
    redact_headers,
    redact_text,
    redact_value,
)

FAKE_KEY = "pm_live_" + "x" * 40


@pytest.mark.parametrize("name", [
    "api_key", "apiKey", "apikey", "x-api-key", "X-API-Key",
    "authorization", "Authorization", "password", "user_password",
    "secret", "client_secret", "access_token", "refresh_token",
    "cookie", "session_id", "credentials", "idempotency_key",
])
def test_secret_field_names(name):
    assert is_secret_field_name(name)
    assert redact_value(name, "whatever") == REDACTED


@pytest.mark.parametrize("name", [
    # Posture/count fields we log on purpose must survive: a
    # redactor that eats the useful fields gets switched off.
    "auth_enabled", "tokens_used", "key_count", "tenant_id",
    "request_id", "trace_id", "status", "duration_ms", "route",
    "event_log_mode", "records",
])
def test_harmless_field_names_survive(name):
    assert not is_secret_field_name(name)


def test_nested_secrets_are_redacted():
    payload = {
        "headers": {"x-api-key": FAKE_KEY, "content-type": "json"},
        "items": [{"password": "hunter2"}, {"name": "cpu.load"}],
        "tenant_id": "acme",
    }
    redacted = redact_any(payload)
    assert redacted["headers"]["x-api-key"] == REDACTED
    assert redacted["headers"]["content-type"] == "json"
    assert redacted["items"][0]["password"] == REDACTED
    assert redacted["items"][1]["name"] == "cpu.load"
    assert redacted["tenant_id"] == "acme"
    assert FAKE_KEY not in str(redacted)


def test_api_key_scrubbed_from_free_text():
    text = f"auth failed for key {FAKE_KEY} from 10.0.0.1"
    redacted = redact_text(text)
    assert FAKE_KEY not in redacted
    assert REDACTED in redacted
    assert "10.0.0.1" in redacted


def test_bearer_token_scrubbed_from_free_text():
    redacted = redact_text("header was Bearer abc.def-123_xyz")
    assert "abc.def-123_xyz" not in redacted
    assert f"Bearer {REDACTED}" in redacted


@pytest.mark.parametrize("text", [
    "api_key=hunter2secret",
    "password: hunter2secret",
    "'x-api-key': 'hunter2secret'",
    '"access_token": "hunter2secret"',
])
def test_key_value_secrets_scrubbed_from_free_text(text):
    assert "hunter2secret" not in redact_text(text)


def test_ordinary_text_is_untouched():
    text = "batch accepted tenant=acme items=100 status=202"
    assert redact_text(text) == text


def test_redact_headers():
    headers = redact_headers({
        "x-api-key": FAKE_KEY,
        "authorization": "Bearer abc",
        "x-request-id": "req-12345678",
    })
    assert headers["x-api-key"] == REDACTED
    assert headers["authorization"] == REDACTED
    assert headers["x-request-id"] == "req-12345678"


def test_non_string_values_pass_through():
    assert redact_any({"status": 202, "ok": True, "ratio": 0.5}) == {
        "status": 202, "ok": True, "ratio": 0.5,
    }
