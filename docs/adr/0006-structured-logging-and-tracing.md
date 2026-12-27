# ADR-0006: Structured JSON logging, request ids, W3C trace context

Date: 2026-12-27 · Status: accepted

## Context

Days 1–5 built a service that is careful about what it promises
(fsync before ack, fail-fast backpressure, per-item batch results)
but, when something went wrong, had almost nothing to say: no
request correlation, no access log, and FastAPI's defaults as the
only error surface. /healthz counters (Day 4) answer "is
backpressure firing?" but not "what happened to *this* request the
client is complaining about?" — the first question of every
support conversation and every incident.

## Decision

An `app/observability` package, stdlib-only, wired in as the
outermost ASGI middleware:

- **JSON logs, one object per line, to stderr.** Logs are filtered
  by machines before they are read by humans; a field that exists
  only inside a prose sentence cannot be filtered on. Text format
  (`PULSEMESH_LOG_FORMAT=text`) exists for local terminals and
  carries the same fields. The platform captures stderr; the
  process never manages files or rotation.
- **Two ids, two jobs.** `request_id` (`X-Request-ID`) identifies
  one HTTP request to this service and is what a client quotes in
  a bug report; `trace_id`/`span_id` (W3C `traceparent`) join this
  request to the end-to-end operation across services. Conflating
  them (using the trace id as the request id) breaks the support
  flow the moment a client retries: retries are new requests under
  one trace, and each needs its own id. The reference client mints
  a fresh request id and child span per attempt for exactly this
  reason.
- **Inbound ids are validated and replaced, never echoed, when
  malformed.** Both headers are attacker-controlled strings that
  land in log files: an unvalidated request id is a log-injection
  primitive (newlines forge lines) and a cardinality/bloat vector.
  Request ids must be 8–128 chars of `[A-Za-z0-9._-]`; traceparent
  parsing is strict W3C (lowercase hex, non-zero ids, version 00).
  Replacing instead of 400ing keeps a buggy client from breaking
  ingest over a diagnostic header; the response always carries the
  id we actually logged under. Client-side the asymmetry flips:
  our own client raises on a malformed traceparent, because there
  it is a programming error, not hostile input.
- **One access-log line per request**: method, route *template*
  (never the raw path — raw paths carry ids and scanner-chosen
  strings), status, `duration_ms`, outcome, and the authenticated
  tenant when there is one. No headers, no query string, no body.
  The access log must be safe to ship to a log platform as-is.
- **Tenant only from the API key.** `tenant_id` in logs is the
  tenant the key resolved to, bound by the auth dependency —
  never a `tenant_id` from a payload, which an unauthenticated
  caller controls and could use to poison another tenant's trail.
- **Never logged, enforced in the pipeline**: API keys,
  credentials, event payloads. Call sites honour this, and the
  formatter redacts as defence in depth — secret-named fields
  recursively, `pm_live_...`/`Bearer ...` shapes in free text and
  exception messages. A rule depending on every future call site
  remembering is not a control.
- **Error bodies gain `request_id` as a sibling of `detail`** —
  backwards compatible for clients parsing `detail` today.
  Validation errors stop echoing submitted input (FastAPI's
  default), the same field-and-rule-only rule batch item errors
  already followed. Unhandled exceptions become a logged 500 with
  a generic body; internals go to the log, not the client.
- **Pure ASGI middleware**, not BaseHTTPMiddleware: wrapping
  `send` directly avoids the extra task/buffering, keeps
  ContextVar propagation into threadpool handlers intact, and can
  stamp headers on error responses routing itself produced.

## Alternatives considered

- **structlog / loguru**: good libraries, but the envelope,
  redaction and context rules are the design; the formatter that
  implements them is ~100 lines of stdlib. A dependency earns its
  place when we need processors/samplers we would otherwise
  reinvent — not yet.
- **OpenTelemetry SDK now**: the right long-term answer for traces
  and metrics export, and `traceparent` propagation today is what
  makes adopting it later non-breaking. Today there is one service
  and no collector; shipping an SDK with nowhere to export is
  ceremony. Revisit in Week 4 with SLO dashboards.
- **Sampling access logs**: none yet. At Day 5 volumes (~1k
  requests/s single-event, in-process) one line per request is
  cheap, and sampled logs are useless for the "what happened to
  this request" question. The `sampled` flag from inbound
  traceparent is honoured and propagated so sampling can be
  introduced later without changing the wire contract. Health
  checks are logged like everything else for now; if their volume
  ever dominates, that is the first line to sample, with the
  decision recorded here.
- **Logging request/response bodies at DEBUG**: rejected outright,
  not deferred. Bodies are tenant payloads; a debug flag that
  dumps them will be switched on during an incident, which is
  exactly when logs get pasted into tickets.

## Consequences

- Every response carries `X-Request-ID` and `traceparent`;
  clients (ours included) should log both.
- Log field names are a contract (docs/observability.md): adding
  fields is cheap, renaming breaks saved queries.
- Log volume is one line per request plus startup/exception
  lines; at sustained high request rates this needs the sampling
  decision above, revisited with real deployment numbers.
- Tests constructing apps now emit startup/access lines to stderr;
  pytest captures them, and the noise is the price of the real
  pipeline running in tests instead of a mock.
