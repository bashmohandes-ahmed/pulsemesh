# Build Log

One shipped increment per day. Each entry: what shipped, why, and what was learned.

## Day 1 — 2026-12-21 · Foundation

- Repository, README with target architecture and public SLOs.
- ADR-0001: event-stream-first architecture.
- Ingest service skeleton: health endpoint, telemetry event schema with strict validation, in-memory sink, unit tests, CI workflow.
- Roadmap for the next 30 days.

Learned: writing the SLOs and ADRs *before* the code forces every later decision to justify itself.

## Day 2 — 2026-12-22 · API keys + per-tenant rate limiting

- `PULSEMESH_API_KEYS` config (`tenant:key:rate_per_sec:burst`), parsed
  and validated at startup; malformed config fails loudly without ever
  echoing a secret. Unset means developer mode (auth off), reported by
  `/healthz` as `auth_enabled: false` instead of failing silently.
- API-key auth on every `/v1` route: keys generated with a `pm_live_`
  prefix, stored only as SHA-256 hashes, compared in constant time.
  The key decides the tenant — writing as another tenant is a 403,
  reads are scoped to the caller, and idempotency keys are now
  per-tenant so tenants cannot swallow each other's events.
- Per-tenant token-bucket rate limiting with `X-RateLimit-*` headers
  and 429 + `Retry-After`; injectable clock so refill behaviour is
  tested deterministically, plus a concurrency test proving the
  bucket never overspends.
- App factory (`create_app(settings)`) so tests build isolated
  instances instead of sharing module globals.
- ADR-0002 (keys vs OAuth2/mTLS, token bucket vs fixed window,
  in-memory limiter trade-off), docs/authentication.md with rotation
  procedure, `.env.example`.

files: 20 in repo (19 + CI workflow), 42 tests passing

Learned: the interesting decisions were the failure modes, not the
happy path — what a misconfigured deployment should do (fail loud,
report `auth_enabled`), what a 403 should cost (no quota), and what
timing a rejected key reveals (nothing, if you compare properly).

## Day 3 — 2026-12-23 · Durable append-only event log + replay

- `app/eventlog` package replaces the in-memory sink: length+CRC32
  framed, versioned JSON records in one append-only file, fsynced
  before the 202 ack (which now carries the record's monotonic
  offset). Write/fsync failure rolls back and returns 503 — a 503
  means "unknown, retry with the same idempotency key", and dedupe
  resolves it; never a false ack.
- Crash recovery is mechanical: startup scans frames, rebuilds the
  dedupe/count/position index (idempotency and reads survive
  restarts), and truncates the first torn/corrupt frame and
  everything after it. `/healthz` reports mode, durability, record
  count and exactly what recovery truncated.
- Replay API (`GET /v1/events/replay?from_offset=&limit=`,
  tenant-scoped, `next_offset` cursor) — the consumer contract Week
  2 stream processing builds on. Count/latest now read from the log.
- Config: `PULSEMESH_EVENT_LOG` (durable file by default,
  `memory`/`off` for tests/dev with `durable: false` on /healthz,
  empty value fails startup), `PULSEMESH_EVENT_LOG_FSYNC`.
  Importing `app.main` no longer opens the log (lazy module app).
- Retention/compaction: pure policy (max records/bytes, newest
  always kept) + atomic rewrite with a checkpoint frame so offsets
  are never reused; dedupe-horizon warning in the runbook.
  Operator CLI `python -m app.eventlog` (inspect/verify/replay/
  compact, read commands never truncate).
- ADR-0003 (framing vs NDJSON, why not SQLite/Kafka yet,
  single-writer and fsync-throughput trade-offs stated),
  docs/event-log.md runbook, `.gitignore` for runtime data.

files: 41 in repo (40 + CI workflow), 134 tests passing

Learned: durability is mostly deciding what failure *means* — what
a 503 promises (unknown, retry safely), what recovery may keep
(the valid prefix, never "skip and resync"), and what a default
must never do silently (fall back to memory). The framing code is
the easy part; those three contracts are the design.

## Day 4 — 2026-12-24 · Batching + backpressure

- `POST /v1/events/batch`: envelope `{"events": [...]}` bounded by
  `PULSEMESH_BATCH_MAX_EVENTS` (500) and `PULSEMESH_BATCH_MAX_BYTES`
  (4 MiB raw body, checked before parsing). A batch is not a
  transaction — per-item results by index (`accepted`/`duplicate`
  with offset, `rejected` with stable error code, `error` /
  `not_attempted` when storage fails mid-batch and processing
  stops instead of hammering a failing log). Overall 202 if
  anything stored/deduped, 422 if every item rejected, 503 if
  storage failed before anything was stored. Validation errors
  name the field and rule, never echo submitted values.
- Quota charged per event, atomically: the token bucket learned
  `acquire(cost=...)`, so a batch pays one token per item
  all-or-nothing before anything is stored — batching cannot
  multiply a tenant's allowance, and a batch bigger than the
  burst gets an honest 429 + `Retry-After` saying "split".
- Bounded admission gate (`app/backpressure.py`) in front of every
  write, single or batch: 32 in flight, 64 queued, 250 ms wait
  (all configurable, validated at startup). Beyond that, immediate
  503 + `Retry-After` — saturation is detected before quota is
  spent, and reads stay ungated so operators can still see the
  service while writes shed load.
- `/healthz` gains an `ingest` block: configured limits, gate
  occupancy, lifetime counters (accepted/duplicate/rejected,
  batches/items, saturated, storage errors). No per-tenant labels;
  cardinality must not grow with tenant count.
- Reference client (`app/client.py`): chunking, idempotency keys
  assigned before the first attempt, capped `Retry-After` waits,
  retries only `error`/`not_attempted` items, surfaces permanent
  rejects instead of retrying them forever.
- ADR-0004 (why not all-or-nothing, 207, unbounded queues, or
  group-commit yet), docs/batching.md sender/operator guide.

files: 53 in repo (52 + CI workflow), 193 tests passing

Learned: backpressure is a contract about *where the queue
lives*. The sender already has a buffer; accepting unbounded
in-process queueing just moves that queue somewhere with worse
visibility and turns overload into timeouts and retry storms.
Failing fast with `Retry-After` is not refusing work — it is
telling the truth about capacity while idempotency keys make the
retry free.

## Day 5 — 2026-12-25 · Load-test harness + first numbers

- `tools/loadtest/` package: scenarios as JSON data (single-events,
  batch-100), closed-loop runner driving the real FastAPI app
  in-process (ASGI) or a running server via `--base-url`, warmup
  sent but never measured, idempotency keys unique per run so
  traffic never dedupes against itself, accepted counts taken from
  the service's own responses. Stats module (percentiles by linear
  interpolation from raw samples, fixed-bucket histogram), report
  module (JSON + Markdown from one dict, error-rate/p99 budgets as
  CI exit codes), CLI with durable/memory log modes.
- First measured numbers, single run per scenario on a shared VM
  (4 vCPU), in-process — a baseline, not a capacity claim
  (docs/loadtest-results/2026-12-25-day5.{md,json}): single events
  durable+fsync 978/s at concurrency 1 (p50 0.87 ms), 850/s at
  concurrency 16 (p99 30.44 ms), 934/s in-memory at concurrency 16;
  batch-100 durable 13,369 events/s (p99 80.01 ms/request). Zero
  errors in all four runs.
- ADR-0005 (closed vs open loop, coordinated omission stated,
  why not k6/Locust yet), docs/load-testing.md with method, the
  numbers, and what they do not prove.

files: 73 in repo (72 + CI workflow), 217 tests passing

Learned: concurrency past saturation buys latency, not throughput —
16 workers were *slower* than 1 for single events (850 vs 978/s)
while mean latency grew 1.0 → 18.7 ms, because the single-writer
log serialises and the extra workers only queue. Batching is the
real lever (~15.7× events/s). Publishing the caveats next to the
numbers (shared VM, in-process driver, one run) is part of the
measurement, not modesty.

## Day 6 — 2026-12-27 · Structured logging + request tracing IDs

- `app/observability` package (stdlib only): request context with
  strict validation — inbound `X-Request-ID` (8–128 chars,
  log-safe alphabet) and W3C `traceparent` are honoured when
  well-formed and *replaced*, never echoed, when malformed, because
  both are attacker-controlled strings that land in log files.
  Valid traces continue under a fresh child span; the sampled flag
  propagates.
- Pure-ASGI middleware (outermost): binds the context, stamps
  `X-Request-ID` + `traceparent` on every response, emits exactly
  one JSON access-log line per request (method, route template —
  never raw path — status, `duration_ms`, outcome, authenticated
  tenant only), and turns unhandled exceptions into a logged 500
  with a generic body. Error bodies keep the existing
  `{"detail": ...}` shape and gain a sibling `request_id`;
  validation errors no longer echo submitted input.
- JSON log formatter (text format for local terminals) with a
  documented field contract, and redaction enforced in the
  pipeline: secret-named fields recursively, `pm_live_...` /
  `Bearer ...` shapes in free text and exception messages. API
  keys, headers, query strings and event payloads are never
  logged — by construction, and by test.
- Config: `PULSEMESH_LOG_LEVEL` / `PULSEMESH_LOG_FORMAT` /
  `PULSEMESH_SERVICE_NAME`, validated fail-loud at startup like
  every other setting; one `service_started` line states the
  posture. Reference client propagates ids (fresh request id and
  child span per attempt, one trace per `send_events`, server ids
  collected on the report) and rejects malformed caller ids at
  construction.
- ADR-0006 (why JSON, request id vs trace id, no sampling yet,
  what is never logged), docs/observability.md field contract
  with a real captured access line.

files: 88 in repo (excluding .venv, caches and the runtime event
log), 333 tests passing

Learned: the access log is a security surface, not just a
diagnostic one. Every field decision — route template not raw
path, tenant from the key not the payload, redaction in the
formatter not at call sites — was about what an attacker or a
careless future call site could put into a file that gets shipped
to a log platform and pasted into tickets. Correlation is the
feature; not leaking is the design.

## Day 7 — 2026-12-28 · Week 1 postmortem + demo

- `tools/demo/` package: one command (`python -m tools.demo`)
  drives the real ingest app end to end — health, authentication
  (missing/wrong key → 401), tenant scoping (403), single event
  with offset + tracing/rate-limit headers, idempotent retry
  returning the original offset, a mixed batch (valid + duplicate
  + invalid + tenant-mismatch, per-item summary checked exactly),
  readback (count/latest/replay), rate limiting (burst-3 tenant:
  202,202,202,429,429 with `Retry-After`), and `/healthz` counter
  deltas matching the traffic. Steps record pass/fail/skip
  instead of asserting, so a misconfigured target reports every
  mismatch; exit 0/2/1 for pass/check-failure/usage. In-process
  by default (auth on, in-memory log, demo keys labelled
  not-a-secret, logs quiet unless `--verbose`); `--base-url`
  drives a running server, checking deltas against a snapshot so
  pre-existing data does not break it, with `--run-id` to avoid
  deduping against a previous run and the rate-limit step
  honestly skipped without a sacrificial noisy tenant.
- Deterministic synthetic telemetry (`tools/demo/synthetic.py`):
  seeded per event index, so slicing is consistent and the same
  seed produces byte-identical traffic anywhere; six synthetic
  cell sites, metrics + heartbeats, every event tagged
  `synthetic: true`. No synthetic value is ever presented as a
  measurement.
- docs/demo.md (what each step proves, real captured output,
  live-server caveats), docs/week1-postmortem.md: Days 1–6
  reviewed against only the recorded numbers — Day 5 load results
  cited with their caveats, SLOs stated as not yet demonstrated,
  the Day 6 date slip, single-writer ceiling, per-process rate
  limiting, untested saturation defaults, thin load evidence,
  and Week 2 risks (exactly-once semantics first). README gains
  a Demo section; roadmap Week 1 complete.

files: 101 in repo (excluding .venv, caches and the runtime event
log), 357 tests passing

Learned: a demo is a contract test wearing a friendly face. The
first run failed its own rate-limit step — synthetic events at
index 10000 carried timestamps 2.8 hours in the future and the
service correctly rejected them — which is the demo doing its
job before a reader had to. Writing the postmortem also forced
the honest sentence the numbers had been avoiding: p99 under the
SLO target in-process is not the SLO demonstrated, and saying so
in the repo is worth more than the number.
