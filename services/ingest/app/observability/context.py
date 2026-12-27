"""Request-scoped correlation context (Day 6, ADR-0006).

Two different identifiers ride on every request, and they answer
different questions:

- ``request_id`` identifies *this* HTTP request to *this* service.
  A client may supply one (``X-Request-ID``) so a support ticket can
  quote the id from its own logs; we echo it back and stamp it on
  every log line the request produces. It is not a tracing concept
  and means nothing to other services.
- ``trace_id``/``span_id`` follow W3C Trace Context
  (``traceparent`` header): the trace id is shared by every service
  handling one end-to-end operation, the span id identifies our
  piece of it. When a valid inbound ``traceparent`` arrives we keep
  its trace id and mint a fresh child span; the response carries
  our span so the caller can parent its next hop correctly.

Both inbound values are attacker-controlled strings that end up in
log files, so both are validated strictly and *replaced*, never
echoed, when malformed. An unvalidated request id is a log-injection
primitive (newlines forge log lines; a 10 KB header bloats every
line that stamps it), which is why the accepted alphabet is small.

The context lives in a ``ContextVar`` so it follows the request
across ``await`` points and into Starlette's threadpool (anyio
copies the context for sync handlers) without threading a parameter
through every function that might log.
"""
from __future__ import annotations

import re
import secrets
import uuid
from contextvars import ContextVar, Token
from dataclasses import dataclass

# 8..128 chars of a log/URL/header-safe alphabet. The floor stops
# trivially colliding ids ("1", "test"); the ceiling bounds the cost
# of stamping the id on every line. UUIDs, ULIDs and the
# "<service>-<hex>" shapes other systems generate all fit.
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{8,128}$")

# W3C traceparent: version-traceid-parentid-flags, all lowercase hex.
# Version "ff" is forbidden by the spec; we only understand "00" and
# treat anything else as absent rather than guessing at semantics a
# future version might change.
_TRACEPARENT_RE = re.compile(
    r"^(?P<version>[0-9a-f]{2})-(?P<trace_id>[0-9a-f]{32})-"
    r"(?P<span_id>[0-9a-f]{16})-(?P<flags>[0-9a-f]{2})$"
)

_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16


@dataclass
class RequestContext:
    """Correlation ids for one request. Mutable only so the auth
    dependency can bind the tenant once the API key resolves —
    middleware runs before auth, so it cannot know the tenant yet,
    and the access log (emitted after the handler) must still see
    it. The object identity is what the ContextVar copies share."""

    request_id: str
    trace_id: str
    span_id: str
    parent_span_id: str | None = None
    sampled: bool = True
    tenant_id: str | None = None

    def traceparent(self) -> str:
        """Our span as a W3C ``traceparent`` header value, for the
        response and for any downstream call this request makes."""
        flags = "01" if self.sampled else "00"
        return f"00-{self.trace_id}-{self.span_id}-{flags}"


_current: ContextVar[RequestContext | None] = ContextVar(
    "pulsemesh_request_context", default=None
)


def current_context() -> RequestContext | None:
    """The context bound to this task/thread, if any. Log lines
    emitted outside a request (startup, CLI) simply omit the ids."""
    return _current.get()


def bind_context(context: RequestContext) -> Token:
    return _current.set(context)


def reset_context(token: Token) -> None:
    _current.reset(token)


def bind_tenant(tenant_id: str) -> None:
    """Attach the authenticated tenant to the current context.

    Tenant ids are safe to log: they are operator-chosen identifiers
    from config (validated to a log-safe alphabet in app.config),
    not credentials and not payload data. Only ever call this with
    the tenant the API key resolved to — never with a tenant_id
    taken from a request body, which an unauthenticated caller
    controls and could use to poison another tenant's log trail.
    """
    context = _current.get()
    if context is not None:
        context.tenant_id = tenant_id


def is_valid_request_id(value: str | None) -> bool:
    return value is not None and _REQUEST_ID_RE.match(value) is not None


def new_request_id() -> str:
    return uuid.uuid4().hex


def resolve_request_id(inbound: str | None) -> str:
    """Honour a well-formed inbound id, replace anything else.

    Replacing (rather than 400ing) keeps a buggy or hostile client
    from breaking ingest over a header that is only diagnostic; the
    response header always carries the id we actually logged under,
    so correlation still works from the client's side.
    """
    if is_valid_request_id(inbound):
        return inbound  # type: ignore[return-value]
    return new_request_id()


@dataclass(frozen=True)
class InboundTrace:
    trace_id: str
    parent_span_id: str
    sampled: bool


def parse_traceparent(value: str | None) -> InboundTrace | None:
    """Parse a W3C ``traceparent`` header, or return None.

    Strict on purpose: uppercase hex, all-zero ids, version ``ff``
    and trailing fields are all invalid per the spec, and a lenient
    parser would propagate ids other tracing systems then reject —
    splitting one trace into two half-traces that never join up.
    """
    if not value:
        return None
    match = _TRACEPARENT_RE.match(value.strip())
    if match is None:
        return None
    if match["version"] == "ff" or match["version"] != "00":
        return None
    if match["trace_id"] == _ZERO_TRACE_ID:
        return None
    if match["span_id"] == _ZERO_SPAN_ID:
        return None
    flags = int(match["flags"], 16)
    return InboundTrace(
        trace_id=match["trace_id"],
        parent_span_id=match["span_id"],
        sampled=bool(flags & 0x01),
    )


def _new_trace_id() -> str:
    # token_hex can theoretically return all zeros (2^-128); the
    # spec forbids the zero id, so loop rather than special-case.
    while True:
        candidate = secrets.token_hex(16)
        if candidate != _ZERO_TRACE_ID:
            return candidate


def _new_span_id() -> str:
    while True:
        candidate = secrets.token_hex(8)
        if candidate != _ZERO_SPAN_ID:
            return candidate


def start_request_context(
    inbound_request_id: str | None,
    inbound_traceparent: str | None,
) -> RequestContext:
    """Build the context for one inbound request.

    A valid inbound trace continues (same trace id, new child span,
    sampled flag honoured); anything else starts a fresh trace. We
    never echo an inbound span id as our own — two services claiming
    one span corrupts the trace tree.
    """
    inbound = parse_traceparent(inbound_traceparent)
    if inbound is not None:
        return RequestContext(
            request_id=resolve_request_id(inbound_request_id),
            trace_id=inbound.trace_id,
            span_id=_new_span_id(),
            parent_span_id=inbound.parent_span_id,
            sampled=inbound.sampled,
        )
    return RequestContext(
        request_id=resolve_request_id(inbound_request_id),
        trace_id=_new_trace_id(),
        span_id=_new_span_id(),
    )


def child_traceparent(inbound_traceparent: str) -> str:
    """A fresh child ``traceparent`` for an outbound call.

    Used by the reference client: each attempt gets its own span
    under the caller's trace. Raises ValueError on a malformed
    header — client-side, a bad traceparent is a programming error
    in our own code, and failing loudly beats silently starting a
    disconnected trace. (Server-side we replace instead; see
    ``resolve_request_id`` for why the asymmetry is deliberate.)
    """
    inbound = parse_traceparent(inbound_traceparent)
    if inbound is None:
        raise ValueError(
            "traceparent must be a valid W3C traceparent header "
            "(00-<32 hex>-<16 hex>-<2 hex>)"
        )
    flags = "01" if inbound.sampled else "00"
    return f"00-{inbound.trace_id}-{_new_span_id()}-{flags}"


def new_traceparent() -> str:
    """A root ``traceparent`` for an outbound call with no parent."""
    return f"00-{_new_trace_id()}-{_new_span_id()}-01"
