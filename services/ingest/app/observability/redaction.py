"""Secret redaction for log output (Day 6, ADR-0006).

The rule is *never log* API keys, credentials, or event payloads.
Call sites are written to honour it, but a rule that depends on
every future call site remembering is not a control — so the
logging pipeline itself redacts, as defence in depth:

- any structured field whose *name* looks secret-bearing
  (``api_key``, ``x-api-key``, ``authorization``, ``password``,
  ``access_token``, ...) has its value replaced, recursively;
- any string value that *looks like* one of our credentials
  (``pm_live_...`` API keys, ``Bearer ...`` tokens) is scrubbed
  wherever it appears, including inside exception messages, which
  is where secrets most often leak by accident (a client error
  quoting the request it failed on).

Redaction replaces, it does not drop the field: seeing
``"api_key": "[redacted]"`` in a log line tells the reader the
field was present and deliberately withheld, which is itself
diagnostic. It never tries to be clever about partial masking —
the last four characters of a key are still key material.
"""
from __future__ import annotations

import re
from typing import Any

REDACTED = "[redacted]"

# Field-name parts that mark a value as secret. Matching is on
# whole parts (split on non-alphanumerics) so "tokens_used" and
# "key_count" survive while "access_token" and "api_key" do not.
# "key" alone is included: in this codebase a bare "key" field is
# far more likely to be a credential than a metric, and the cost of
# redacting a harmless count is trivial next to leaking a key.
_SECRET_NAME_PARTS = {
    "apikey",
    # Not bare "auth": auth_enabled is a posture flag we log on
    # purpose, and "authorization" below covers the credential.
    "authorization",
    "cookie",
    "credential",
    "credentials",
    "key",
    "passwd",
    "password",
    "secret",
    "session",
    "token",
}

_NAME_SPLIT_RE = re.compile(r"[^a-z0-9]+")

# Our own API keys (app.security.generate_api_key) and bearer
# tokens, scrubbed from free text. The pm_live_ pattern is the one
# that matters most: it is the only credential this service issues,
# so it is the one most likely to be quoted back at us in an error.
_API_KEY_RE = re.compile(r"pm_live_[A-Za-z0-9_\-]+")
_BEARER_RE = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._\-]+")
# key=value / "key": "value" shapes in free text, e.g. a config dump
# or an exception quoting a header dict.
_KV_SECRET_RE = re.compile(
    r"(?i)\b(api[_-]?key|x-api-key|authorization|password|secret|"
    r"access[_-]?token)[\"']?(\s*[:=]\s*)"
    r"(\"[^\"]*\"|'[^']*'|[^\s,;}\]]+)"
)

# A trailing count/limit part makes the field a measurement of a
# secret-ish thing, not the thing itself: key_count and
# tokens_used are numbers we want in logs.
_MEASUREMENT_SUFFIXES = {"count", "limit", "remaining", "total", "used"}


def is_secret_field_name(name: str) -> bool:
    parts = [p for p in _NAME_SPLIT_RE.split(name.lower()) if p]
    if parts and parts[-1] in _MEASUREMENT_SUFFIXES:
        return False
    if any(part in _SECRET_NAME_PARTS for part in parts):
        return True
    # "apikey" written without a separator, or camelCase "apiKey"
    # (which lowercases to one part that is not in the set above
    # unless spelled exactly "apikey").
    joined = "".join(parts)
    return "apikey" in joined or joined.endswith("password")


def redact_text(text: str) -> str:
    """Scrub credential-shaped substrings from free text."""
    text = _API_KEY_RE.sub(REDACTED, text)
    text = _BEARER_RE.sub(f"Bearer {REDACTED}", text)
    text = _KV_SECRET_RE.sub(
        lambda m: f"{m.group(1)}{m.group(2)}{REDACTED}", text
    )
    return text


def redact_value(name: str, value: Any) -> Any:
    """Redact one structured field by name, recursing into
    containers so a nested ``{"headers": {"x-api-key": ...}}``
    cannot smuggle a secret past a top-level check."""
    if is_secret_field_name(name):
        return REDACTED
    return redact_any(value)


def redact_any(value: Any) -> Any:
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        return {
            str(k): redact_value(str(k), v) for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_any(item) for item in value]
    return value


def redact_headers(headers: dict[str, str]) -> dict[str, str]:
    """Headers as they may appear in a log line. We do not log
    request headers today; this exists so that if a future debug
    line does, the safe helper is the obvious one to reach for."""
    return {name: redact_value(name, value)
            for name, value in headers.items()}
