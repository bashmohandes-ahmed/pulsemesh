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
