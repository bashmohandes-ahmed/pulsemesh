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
