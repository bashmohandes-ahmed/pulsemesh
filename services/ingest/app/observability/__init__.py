"""Observability for the ingest service (Day 6, ADR-0006).

Structured JSON logging, W3C trace-context propagation, request
ids, and secret redaction — the pieces that make one request
followable through the logs. See docs/observability.md for the
field contract and how to correlate lines.
"""
from app.observability.context import (
    RequestContext,
    bind_tenant,
    current_context,
    parse_traceparent,
    resolve_request_id,
    start_request_context,
)
from app.observability.logging_config import (
    access_logger,
    app_logger,
    configure_logging,
)
from app.observability.middleware import RequestContextMiddleware

__all__ = [
    "RequestContext",
    "RequestContextMiddleware",
    "access_logger",
    "app_logger",
    "bind_tenant",
    "configure_logging",
    "current_context",
    "parse_traceparent",
    "resolve_request_id",
    "start_request_context",
]
