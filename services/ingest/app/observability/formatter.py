"""Log formatters: one JSON object per line, or readable text.

JSON is the production default because logs are consumed by
machines first (grep/jq today, a log platform tomorrow) and a field
that exists only inside a prose sentence cannot be filtered on.
Every line carries the same envelope — ``ts``, ``level``,
``service``, ``logger``, ``message`` — plus the request correlation
ids when a request context is bound, plus whatever structured
fields the call site passed via ``extra=``. Field names are
documented in docs/observability.md and are a contract: renaming
one breaks saved queries, so treat additions as cheap and renames
as breaking changes.

Text format exists for local development, where a human is reading
the terminal and JSON is friction. It carries the same ids, just
flattened, so switching format never loses correlation.

Both formatters redact (app.observability.redaction): the message,
every extra field, and exception text. Formatting is the last
point every line passes through, which makes it the right place
for a control that must not depend on call sites remembering.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from app.observability.context import current_context
from app.observability.redaction import redact_any, redact_text

# LogRecord attributes that are machinery, not call-site fields.
# Anything else on the record arrived via extra= and is a
# structured field the caller meant to log.
_STANDARD_ATTRS = frozenset({
    "args", "asctime", "created", "exc_info", "exc_text",
    "filename", "funcName", "levelname", "levelno", "lineno",
    "module", "msecs", "message", "msg", "name", "pathname",
    "process", "processName", "relativeCreated", "stack_info",
    "thread", "threadName", "taskName",
})


def _timestamp(record: logging.LogRecord) -> str:
    # ISO 8601 UTC with milliseconds and a Z suffix: sortable as a
    # string, unambiguous across the timezones a distributed system
    # inevitably spans, and precise enough to order lines within a
    # request. Local time in logs is how incident timelines go wrong.
    moment = datetime.fromtimestamp(record.created, tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + (
        f"{moment.microsecond // 1000:03d}Z"
    )


def _extra_fields(record: logging.LogRecord) -> dict[str, Any]:
    return {
        key: value
        for key, value in record.__dict__.items()
        if key not in _STANDARD_ATTRS and not key.startswith("_")
    }


def _correlation_fields() -> dict[str, Any]:
    context = current_context()
    if context is None:
        return {}
    fields: dict[str, Any] = {
        "request_id": context.request_id,
        "trace_id": context.trace_id,
        "span_id": context.span_id,
    }
    if context.parent_span_id is not None:
        fields["parent_span_id"] = context.parent_span_id
    if context.tenant_id is not None:
        # Only the authenticated tenant (see context.bind_tenant):
        # an operator-chosen id, safe to log, and the field that
        # makes "show me everything tenant X did" one filter.
        fields["tenant_id"] = context.tenant_id
    return fields


def _exception_fields(record: logging.LogRecord) -> dict[str, Any]:
    if not record.exc_info or record.exc_info[0] is None:
        return {}
    exc_type, exc_value, _tb = record.exc_info
    return {
        "error_type": exc_type.__name__,
        # Exception messages quote inputs (URLs, headers, payloads);
        # redact before they reach the log file.
        "error_message": redact_text(str(exc_value)),
    }


class JsonLogFormatter(logging.Formatter):
    """One JSON object per line. ``default=str`` keeps a stray
    non-serialisable extra field from crashing the log call —
    logging must never take down the request it describes."""

    def __init__(self, service: str) -> None:
        super().__init__()
        self._service = service

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": _timestamp(record),
            "level": record.levelname,
            "service": self._service,
            "logger": record.name,
            "message": redact_text(record.getMessage()),
        }
        payload.update(_correlation_fields())
        # Extra fields are redacted as a whole mapping so nested
        # secret-named keys are caught, not just top-level ones.
        payload.update(redact_any(_extra_fields(record)))
        payload.update(_exception_fields(record))
        if record.stack_info:
            payload["stack"] = redact_text(record.stack_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


class TextLogFormatter(logging.Formatter):
    """``ts LEVEL service message key=value ...`` for local dev.

    Same envelope and ids as JSON, flattened. Values with spaces
    are quoted so the line stays roughly parseable by eye."""

    def __init__(self, service: str) -> None:
        super().__init__()
        self._service = service

    def format(self, record: logging.LogRecord) -> str:
        parts = [
            _timestamp(record),
            record.levelname,
            self._service,
            redact_text(record.getMessage()),
        ]
        fields = _correlation_fields()
        fields.update(redact_any(_extra_fields(record)))
        fields.update(_exception_fields(record))
        for key, value in fields.items():
            text = str(value)
            if any(ch.isspace() for ch in text):
                text = json.dumps(text)
            parts.append(f"{key}={text}")
        line = " ".join(parts)
        if record.exc_info and record.exc_info[0] is not None:
            line += "\n" + redact_text(self.formatException(
                record.exc_info))
        return line
