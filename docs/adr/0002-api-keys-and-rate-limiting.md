# ADR-0002: API keys and per-tenant rate limiting at the ingest edge

Status: accepted · 2026-12-22

## Context
Ingest is the public front door (ADR-0001). Before it accepts real
traffic it must answer two questions per request: who is sending
this, and how much may they send? Without the first, any client can
write events as any tenant and read other tenants' data back through
the count/latest endpoints. Without the second, one misbehaving or
compromised client can crowd out everyone else — telemetry clients
retry aggressively, so "no limit" reliably becomes an outage.

## Decision
- **API keys, one per tenant**, sent as `X-API-Key`. Keys are
  generated with a `pm_live_` prefix and 256 bits of randomness
  (`app.security.generate_api_key`), configured via the
  `PULSEMESH_API_KEYS` environment variable
  (`tenant:key:rate_per_sec:burst`, comma-separated), and stored in
  the process only as SHA-256 hashes. Comparison uses
  `hmac.compare_digest` against every stored hash.
- **The key decides the tenant, not the payload.** An event whose
  `tenant_id` differs from the key's tenant is rejected with 403;
  reads (`count`, `latest`) are scoped to the caller's tenant.
  Idempotency keys are likewise scoped per tenant.
- **Per-tenant token bucket** (`app.ratelimit`): sustained
  `rate_per_sec` with a `burst` allowance, because telemetry
  arrives in bursts (fleet reconnects) that a fixed window would
  either reject or over-admit at window boundaries. Responses carry
  `X-RateLimit-Limit` (the burst capacity) and
  `X-RateLimit-Remaining`; exhaustion returns 429 with
  `Retry-After`.
- **No keys configured = developer mode.** Authentication and
  limiting are off so local runs and tests need no setup, and
  `/healthz` reports `auth_enabled: false` so the state is visible
  rather than silent. `/healthz` itself is always public for load
  balancers.
- Malformed key configuration fails startup with a specific error
  that never echoes the secret. Failing loudly beats running open
  or locking everyone out by accident.

## Alternatives considered
- **OAuth2 / JWT**: right for user-facing APIs with delegated
  access; heavy machinery for machine-to-machine telemetry where
  the client is a service holding a long-lived credential. Revisit
  if third-party developers or per-user scopes appear.
- **mTLS**: strong identity, but certificate issuance/rotation for
  every device fleet is an operational project of its own. Possible
  later for high-value tenants, layered on top of keys.
- **Slow password hashing (bcrypt/argon2) for stored keys**:
  protects low-entropy human passwords. API keys are 256-bit random
  strings; SHA-256 is sufficient and keeps auth off the latency
  budget of the hot path.
- **Fixed-window counters**: simpler, but admit 2x the limit across
  a window boundary and reject legitimate bursts inside one.
- **Shared limiter store (Redis) now**: correct at scale, premature
  for one instance. The `RateLimiter` interface is the seam.

## Consequences
+ Tenant isolation holds at the edge: no cross-tenant writes or
  reads, and one tenant's flood cannot consume another's allowance.
+ Clients can pace themselves from response headers instead of
  discovering limits by failing.
+ Key rotation is a config change (see docs/authentication.md);
  no code or database migration involved.
- In-memory buckets mean each replica enforces the full tenant
  allowance, so the effective limit is replicas x configured until
  the limiter moves to a shared store. Accepted for now, tracked
  for the Week 4 production-engineering pass.
- One key per tenant: no per-device or per-environment keys, and
  rotating means a brief overlap window managed by hand. Fine at
  current scale; the config format can grow a key-id field later.
- Developer mode is a footgun if it ever reaches production; the
  `auth_enabled` health field and fail-loud config parsing are the
  mitigations, plus a startup warning is a candidate for Day 6
  structured logging.
