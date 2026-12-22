# Authentication and rate limiting

Every `/v1` route requires an API key when keys are configured.
`/healthz` is always public. Design rationale: ADR-0002.

## Configuring keys

Keys come from one environment variable — inject it from your
secret store, never commit it:

```bash
export PULSEMESH_API_KEYS="acme:pm_live_<key>:100:200,globex:pm_live_<key>:10:20"
```

Each comma-separated entry is:

| Field | Meaning |
|---|---|
| `tenant` | Tenant id; must match `tenant_id` in the tenant's events (1–64 chars: letters, digits, `.` `_` `-`) |
| `key` | The API key itself (≥16 chars, no whitespace; generate one below) |
| `rate_per_sec` | Sustained requests per second allowed for this tenant |
| `burst` | Requests allowed in a single burst before limiting kicks in |

Malformed configuration (bad numbers, duplicate tenant, duplicate
key, weak key) fails startup with a specific error. The error never
contains the key value.

If `PULSEMESH_API_KEYS` is unset or empty, the service runs in
**developer mode**: no authentication, no rate limiting. That is
for local development and tests only. Check any deployment with:

```bash
curl localhost:8000/healthz
# {"status":"ok","service":"ingest","version":"0.2.0","auth_enabled":true}
```

`auth_enabled: false` in production means the keys never arrived —
treat it as a misconfiguration, not a feature.

## Generating a key

```bash
cd services/ingest
python -c "from app.security import generate_api_key; print(generate_api_key())"
# pm_live_...  (256 bits of randomness; the prefix helps secret scanners)
```

Hand the key to the tenant over a secure channel, put it in the
secret store, restart the service. The service keeps only a SHA-256
hash in memory; the plaintext exists only in your secret store and
the client's config.

## Making requests

```bash
curl -X POST localhost:8000/v1/events \
  -H "X-API-Key: pm_live_<key>" \
  -H "Content-Type: application/json" \
  -d '{"tenant_id":"acme","device_id":"sensor-1","kind":"metric",
       "name":"cpu.load","value":0.42,"ts_ms":1766400000000}'
# 202 {"accepted":true,"duplicate":false}
```

Responses include `X-RateLimit-Limit` (burst capacity) and
`X-RateLimit-Remaining` so clients can pace themselves.

Status codes:

| Code | Meaning |
|---|---|
| 401 | `X-API-Key` missing or not recognised |
| 403 | Event `tenant_id` does not match the key's tenant |
| 429 | Tenant's allowance exhausted; wait `Retry-After` seconds |
| 422 | Event failed validation (schema, future timestamp, …) |

Reads are scoped to the caller: `GET /v1/events/count` and
`GET /v1/events/latest` only ever return the key tenant's events.
Idempotency keys are also per-tenant, so two tenants may reuse the
same `idempotency_key` values without interfering.

## Rotating a key

One key per tenant is supported today, so rotation is a short,
planned overlap:

1. Generate the new key and give it to the tenant.
2. Update `PULSEMESH_API_KEYS` with the new key and restart ingest.
   From this moment the old key returns 401.
3. Confirm the tenant's traffic is flowing (count increasing, no
   401s in their client logs).

Because step 2 invalidates the old key immediately, coordinate the
switch with the tenant, or do it during their deploy. If a key
leaks, rotate first and investigate second — the restart is the
revocation. Multi-key overlap (old + new valid during a grace
window) is a known limitation, noted in ADR-0002.

## Rate-limit behaviour

Each tenant has a token bucket: it refills at `rate_per_sec` up to
`burst` tokens, and every `/v1` request (reads included) spends
one. A tenant that has been idle can spend its full burst at once;
after that it is held to the sustained rate. Rejected requests get
429 with `Retry-After` (whole seconds, rounded up) and
`X-RateLimit-Remaining: 0`. Clients should honour `Retry-After`
and add jitter rather than retrying in lockstep.

Note: buckets are per-process. With N ingest replicas the
effective allowance is N x the configured values until the limiter
moves to a shared store (ADR-0002).
