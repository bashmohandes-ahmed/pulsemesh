# Observability: logs, request ids, traces

Day 6 (ADR-0006). Every request to ingest gets a request id and a
W3C trace context; every log line the request produces carries
them; the response echoes them. That is the whole mechanism — this
page is the field contract and how to use it.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `PULSEMESH_LOG_LEVEL` | `INFO` | `DEBUG`/`INFO`/`WARNING`/`ERROR`/`CRITICAL`. Invalid values fail startup. |
| `PULSEMESH_LOG_FORMAT` | `json` | `json` (production) or `text` (local terminal). Same fields either way. |
| `PULSEMESH_SERVICE_NAME` | `ingest` | Stamped as `service` on every line. 1–64 chars of letters, digits, `. _ -`. |

Logs go to **stderr**, one JSON object per line. The platform
(container runtime, systemd) captures and ships them; the process
never opens log files.

## The access log

Exactly one line per HTTP request, logger
`pulsemesh.ingest.access`, `message`/`event` = `http_request`.
A real line (authenticated single-event ingest):

```json
{"ts": "2026-12-27T11:03:11.807Z", "level": "INFO", "service": "ingest", "logger": "pulsemesh.ingest.access", "message": "http_request", "request_id": "client-req-1234", "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "73b1e89b72f8758f", "parent_span_id": "00f067aa0ba902b7", "tenant_id": "acme", "event": "http_request", "method": "POST", "route": "/v1/events", "status": 202, "duration_ms": 4.254, "outcome": "success"}
```

### Fields

Envelope, on every line:

| Field | Meaning |
|---|---|
| `ts` | ISO 8601 UTC, millisecond precision (`...Z`). Sortable as a string. |
| `level` | `DEBUG`/`INFO`/`WARNING`/`ERROR`/`CRITICAL`. Access lines: INFO <400, WARNING 4xx, ERROR 5xx. |
| `service` | `PULSEMESH_SERVICE_NAME`. |
| `logger` | e.g. `pulsemesh.ingest`, `pulsemesh.ingest.access`. |
| `message` | Short event name, not prose (`http_request`, `service_started`, `unhandled_exception`). |
| `event` | Same value as `message` for structured events; filter on either. |

Correlation, present when a request context is bound:

| Field | Meaning |
|---|---|
| `request_id` | This HTTP request. Client-supplied if valid, else generated. Echoed in the `X-Request-ID` response header and in error bodies. |
| `trace_id` | W3C trace id shared across services for one operation. |
| `span_id` | Our span within the trace; returned in the response `traceparent`. |
| `parent_span_id` | The caller's span, when a valid inbound `traceparent` was sent. Absent for root requests. |
| `tenant_id` | The tenant the API key resolved to. Absent in developer mode and on failed auth. Never taken from a payload. |

Access-line fields: `method`, `route` (the matched route
*template*, e.g. `/v1/events/batch`; `unmatched` for 404s — raw
paths are never logged), `status`, `duration_ms` (wall time in
the middleware, so it includes handler and threadpool time),
`outcome` (`success` / `client_error` / `server_error` / `error`
for unhandled exceptions).

Exception lines (`unhandled_exception`, ERROR) add `error_type`
and `error_message` (redacted). A `service_started` line at boot
records version, `auth_enabled`, event-log mode/durability and
log settings — the first line to check in a fresh deployment.

Field names are a contract: additions are cheap, renames break
saved queries and are treated as breaking changes.

## Correlating a request

1. **From a client report**: take the `X-Request-ID` response
   header (or `request_id` in an error body) and filter
   `request_id == "<id>"`. You get the access line and any error
   line for exactly that attempt.
2. **Across services**: filter `trace_id == "<id>"`. The caller's
   span is `parent_span_id`; our response `traceparent` carries
   our `span_id` for the next hop.
3. **Per tenant**: filter `tenant_id == "<id>"` (authenticated
   requests only — failed-auth attempts deliberately carry no
   tenant, so they cannot be attributed to a tenant they merely
   claimed).

With `jq` against a captured stream:

```bash
jq 'select(.request_id == "client-req-1234")' ingest.log
jq 'select(.outcome != "success") | {ts, route, status, tenant_id}' ingest.log
```

## Sending ids as a client

- `X-Request-ID`: optional. 8–128 chars of letters, digits,
  `. _ -`. Anything else is **replaced**, not echoed (the response
  header always shows the id actually logged under). Mint a fresh
  id per attempt — retries are distinct requests; the trace is
  what joins them.
- `traceparent`: optional, W3C format
  `00-<32 hex trace id>-<16 hex span id>-<2 hex flags>`. Valid
  values continue the trace under a fresh child span; malformed
  values are ignored and a fresh trace starts. The `sampled`
  flag is honoured and propagated.
- The reference client (`app/client.py`) does all of this: pass
  `traceparent=`/`request_id=` to continue a caller's context,
  and read `SendReport.request_ids` for the ids to quote.

## What is never logged

API keys and credentials, request/response bodies and event
payloads, headers, query strings, raw paths. This is enforced in
the logging pipeline, not just by convention: secret-named fields
(`api_key`, `x-api-key`, `authorization`, `password`, `*_token`,
…) are redacted recursively, and `pm_live_...` / `Bearer ...`
shapes are scrubbed from free text and exception messages,
replaced with `[redacted]`. Error responses follow the same rule:
validation errors name field and rule, never echo submitted
input; unhandled exceptions return a generic
`{"detail": "internal server error", "request_id": ...}`.

## Limits, stated plainly

- No sampling yet: one access line per request, health checks
  included. Fine at current volumes; revisit with deployment
  numbers before sustained high request rates (ADR-0006).
- No trace/metric export (OTLP/Prometheus) yet — propagation is
  in place so adopting an exporter later is non-breaking.
  Counters remain on `/healthz` (Day 4).
- `duration_ms` is middleware wall time on one process; it is not
  a distributed latency breakdown.
