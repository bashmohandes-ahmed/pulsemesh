# Demo — Week 1 ingest, end to end

Day 7. One command drives the real ingest app through everything
Week 1 shipped and checks every response against the documented
contract. It is a demonstration, not a load test (that is
[load-testing.md](load-testing.md)) and not a substitute for the
test suite — it exists so a new reader can see the whole surface
behave correctly in under a second, and so a misconfigured
deployment fails loudly in nine named steps instead of one stack
trace.

## Run it

```bash
cd services/ingest
python -m pip install -r requirements.txt
python -m tools.demo
```

That builds a fresh app in-process: authentication on (two demo
tenants, keys printed in `tools/demo/runner.py` — they unlock an
in-memory log that dies with the process, and are labelled
not-a-secret on purpose), in-memory event log so the demo never
writes into an operator's durable log, and logging quiet so the
summary is readable. Add `--verbose` to see the Day 6 JSON access
lines instead.

Actual output (request id differs per run):

```
PulseMesh demo — Week 1 ingest, end to end
target: in-process (fresh app, in-memory log) · tenant: demo-fleet · seed: 7
synthetic traffic: 13 events from 6 devices (heartbeat×2, metric×11)

[PASS] health — GET /healthz → 200, auth_enabled=True, event log memory (durable=False), 0 records already stored
[PASS] authentication — no key → 401, wrong key → 401 (both must be 401)
[PASS] tenant scoping — valid key writing as another tenant → 403 (must be 403, nothing stored, no quota spent)
[PASS] single event — POST /v1/events → 202, offset 0, X-Request-ID e2297d9a4c6146e4adc929482c94948f, rate-limit remaining 9999
[PASS] idempotent retry — same idempotency key resent → 202, duplicate=True, offset 0 (original 0, stored once)
[PASS] mixed batch — POST /v1/events/batch (15 items) → 202, summary {'received': 15, 'accepted': 12, 'duplicates': 1, 'rejected': 2, 'errors': 0, 'not_attempted': 0} — a batch is not a transaction; each item answers for itself
[PASS] readback (count/latest/replay) — count grew by 13 (1 single + 12 batch), latest returns this tenant only, replay from offset 0 returns 13 records in order, next_offset 13
[PASS] rate limiting — noisy tenant (burst 3) sent 5 events → [202, 202, 202, 429, 429], Retry-After: 10 on the 429s
[PASS] health counters — /healthz counter deltas: records +16, accepted +16, duplicates +2, rejected +2, batches +1, batch_items +15, saturated +0, storage_errors +0

9 passed, 0 failed, 0 skipped
demo OK: auth, ingest, idempotency, batching, rate limiting and readback all behaved as documented
```

Exit code is `0` when every step passes, `2` when a check fails
(the FAIL lines say what the service did instead), `1` for usage
errors.

## What each step proves

| Step | Contract checked |
|---|---|
| health | `/healthz` is public, reports `auth_enabled` and the log's durability posture honestly (Day 2/3) |
| authentication | missing and wrong API keys are both `401` before any handler logic (Day 2) |
| tenant scoping | a valid key writing as another tenant is `403`; nothing stored, no quota spent (Day 2) |
| single event | `202` with the log offset, `X-Request-ID` / `traceparent` echoed, `X-RateLimit-Remaining` present (Day 3/6) |
| idempotent retry | resending the same idempotency key returns `duplicate: true` and the *original* offset (Day 3) |
| mixed batch | one batch containing valid events, a duplicate, an invalid item and a tenant-mismatch item answers per item: 12 accepted, 1 duplicate, 2 rejected (Day 4) |
| readback | count grew by exactly the stored events; `latest` is tenant-scoped; `replay` returns the records in offset order with a resumable `next_offset` (Day 3) |
| rate limiting | a tenant with burst 3 sending 5 events gets `202,202,202,429,429` with `Retry-After` (Day 2) |
| health counters | `/healthz` deltas match the traffic exactly: records, accepted, duplicates, rejected, batches, saturation and storage errors (Day 4) |

## Synthetic traffic

Events come from `tools/demo/synthetic.py`: a seeded generator
imitating six cell sites reporting CPU, memory, throughput, signal
strength, temperature and heartbeats. Same seed, same events, on
every machine — `--seed 42` changes the values, `--batch-events N`
(1–400) changes the batch size. Every event is tagged
`synthetic: true`; the values are plausible shapes, not
measurements of any real fleet.

## Against a running server

```bash
uvicorn app.main:app --port 8000   # in another terminal, keys configured
python -m tools.demo --base-url http://localhost:8000 \
    --tenant acme --api-key "$KEY" --run-id "$(date +%s)"
```

The runner snapshots `/healthz` and the tenant count first and
checks *deltas*, so it is honest against a server that already
holds data. Two caveats, both consequences of the design rather
than demo bugs:

- **Idempotency keys are seed-derived.** A second run with the
  same seed against a persistent server dedupes against the first
  — which is the Day 3 contract working as intended. `--run-id`
  suffixes the keys when you want fresh storage each run.
- **Rate limiting needs a sacrificial tenant.** Pass
  `--noisy-tenant` / `--noisy-api-key` for a tenant configured
  with burst 3; without them that step is reported as `SKIP`, not
  silently passed. The tenant's allowance is really spent, so do
  not point it at a production tenant.

`--json-out report.json` writes the same report as JSON for
scripts. The demo logic itself is covered by
`tests/test_demo_*.py`, including a run against a developer-mode
app proving the demo fails honestly when auth is off.
