"""ASGI middleware: correlation ids + one access log per request.

Pure ASGI rather than Starlette's BaseHTTPMiddleware, for two
reasons that matter here. BaseHTTPMiddleware runs the downstream
app in a separate task and buffers through a stream, which
complicates context propagation and adds latency to every request;
and it cannot reliably inject headers on error responses it did
not produce. Wrapping ``send`` directly keeps this layer thin: it
observes the response start, stamps two headers, and otherwise
stays out of the way.

Responsibilities, in order:

1. Resolve the request context (honour a valid inbound
   ``X-Request-ID`` / ``traceparent``, replace malformed ones —
   see app.observability.context) and bind it for the request.
2. Stamp ``X-Request-ID`` and ``traceparent`` on the response, so
   the caller can quote the exact id we logged under.
3. Emit exactly one structured access-log line when the response
   completes: method, route *template* (never the raw path — raw
   paths carry ids, which bloats log cardinality and can carry
   tenant data), status, duration, outcome, and the authenticated
   tenant when there is one. No headers, no query string, no body:
   the access log must be safe to ship to a log platform as-is.
4. Turn an unhandled exception into a logged 500 with a generic
   body. The client learns nothing about internals; the log line
   carries the exception type/message (redacted) and the ids that
   join it to the access line.
"""
from __future__ import annotations

import json
import logging
import time
from typing import Any, Awaitable, Callable

from app.observability.context import (
    bind_context,
    reset_context,
    start_request_context,
)

Scope = dict[str, Any]
Message = dict[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]


def _header(scope: Scope, name: bytes) -> str | None:
    for key, value in scope.get("headers", []):
        if key.lower() == name:
            # latin-1 is the ASGI header decoding; validation in
            # context.py rejects anything outside its alphabet, so
            # a lossy decode here cannot smuggle bytes into logs.
            return value.decode("latin-1")
    return None


def _outcome(status: int) -> str:
    if status < 400:
        return "success"
    if status < 500:
        return "client_error"
    return "server_error"


def _level_for(status: int) -> int:
    # 4xx is the client's problem but still worth seeing at WARNING
    # (a spike of 401s/429s is an operational signal); 5xx is ours.
    if status >= 500:
        return logging.ERROR
    if status >= 400:
        return logging.WARNING
    return logging.INFO


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp, logger: logging.Logger) -> None:
        self._app = app
        self._logger = logger

    async def __call__(
        self, scope: Scope, receive: Receive, send: Send
    ) -> None:
        if scope["type"] != "http":
            # Lifespan/websocket scopes get no access log and no
            # request context; there is no request to correlate.
            await self._app(scope, receive, send)
            return

        context = start_request_context(
            _header(scope, b"x-request-id"),
            _header(scope, b"traceparent"),
        )
        # Also on the scope, for code that already holds the scope
        # (exception handlers) and should not need the ContextVar.
        scope["pulsemesh_request_context"] = context
        token = bind_context(context)
        started = time.perf_counter()
        status = 500
        response_started = False

        async def send_with_ids(message: Message) -> None:
            nonlocal status, response_started
            if message["type"] == "http.response.start":
                response_started = True
                status = message["status"]
                headers = [
                    (k, v) for k, v in message.get("headers", [])
                    if k.lower() not in (b"x-request-id", b"traceparent")
                ]
                headers.append(
                    (b"x-request-id", context.request_id.encode())
                )
                headers.append(
                    (b"traceparent", context.traceparent().encode())
                )
                message = {**message, "headers": headers}
            await send(message)

        try:
            await self._app(scope, receive, send_with_ids)
        except Exception:
            # Unhandled: FastAPI's own handlers already converted
            # HTTPExceptions and validation errors, so anything
            # reaching here is a bug or a dead dependency. Log it
            # with context, answer generically.
            self._logger.exception(
                "unhandled_exception",
                extra={"event": "unhandled_exception"},
            )
            if response_started:
                # Headers (and possibly body bytes) are already on
                # the wire; a second response would corrupt the
                # stream. Let the server close the connection.
                self._emit_access(scope, 500, started, outcome="error")
                raise
            status = 500
            await self._send_internal_error(send_with_ids, context)
            self._emit_access(scope, status, started, outcome="error")
        else:
            self._emit_access(scope, status, started)
        finally:
            reset_context(token)

    async def _send_internal_error(self, send: Send, context) -> None:
        body = json.dumps({
            "detail": "internal server error",
            "request_id": context.request_id,
        }).encode()
        await send({
            "type": "http.response.start",
            "status": 500,
            "headers": [(b"content-type", b"application/json")],
        })
        await send({"type": "http.response.body", "body": body})

    def _emit_access(
        self,
        scope: Scope,
        status: int,
        started: float,
        outcome: str | None = None,
    ) -> None:
        route = scope.get("route")
        # The matched route template ("/v1/events"), set by the
        # router. Unmatched requests (404s, probes) log "unmatched"
        # rather than the raw path a scanner chose.
        route_template = getattr(route, "path", None) or "unmatched"
        self._logger.log(
            _level_for(status),
            "http_request",
            extra={
                "event": "http_request",
                "method": scope.get("method", ""),
                "route": route_template,
                "status": status,
                "duration_ms": round(
                    (time.perf_counter() - started) * 1000, 3
                ),
                "outcome": outcome or _outcome(status),
            },
        )
