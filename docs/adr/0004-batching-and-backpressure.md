# ADR-0004: Batch ingest with per-item results, bounded admission

Status: accepted · 2026-12-24

## Context
Days 1–3 accept one event per request. Real telemetry senders do
not work that way: devices and services buffer and flush, and a
fleet reconnecting after an outage arrives as a burst, not a
trickle. One-request-per-event makes the sender pay an HTTP round
trip and an fsync-bound ack per event, and — worse — the service
has no explicit bound on concurrent writes. The event log appends
under one lock and fsyncs before acking (ADR-0003), so write
throughput has a ceiling; concurrency past that ceiling buys no
throughput, only in-process queueing, memory held by parked
requests, and client timeouts that retry work about to succeed.

Day 5 publishes load numbers. The limits chosen here are therefore
conservative defaults with config knobs, to be tuned from
measurement rather than guessed bigger now.

## Decision
- **`POST /v1/events/batch`** with envelope `{"events": [...]}`,
  bounded by `PULSEMESH_BATCH_MAX_EVENTS` (default 500) and
  `PULSEMESH_BATCH_MAX_BYTES` (default 4 MiB of raw body, checked
  before JSON parsing so an oversized body costs no parse).
  Envelope violations are 413 (too many/too large) or 422
  (malformed/empty) and store nothing.
- **A batch is not a transaction.** Every item gets a result by
  index: `accepted`/`duplicate` with its offset, `rejected`
  (validation, tenant mismatch, oversized — will never succeed
  unchanged), `error` (storage failed; retry with the same
  idempotency key), or `not_attempted` (skipped after a storage
  failure, rather than hammering a failing log). Overall status:
  202 if anything was stored or deduped, 422 if every item was
  rejected, 503 if storage failed before anything was stored.
  Idempotency keys (Day 3) are what make this safe: retrying a
  whole batch dedupes the accepted prefix.
- **Quota is per event, charged atomically.** A batch costs one
  rate-limit token per item (ADR-0002), all-or-nothing, before
  anything is stored — otherwise batching would multiply a
  tenant's allowance by the batch size. A batch that cannot pay
  stores nothing and gets 429 + `Retry-After`; the client splits
  or waits. Rejected items still cost quota: the validation work
  was requested and done.
- **Bounded admission gate in front of every write** (single and
  batch): at most `PULSEMESH_INGEST_MAX_INFLIGHT` (32) writes
  execute, at most `PULSEMESH_INGEST_MAX_QUEUE` (64) wait, for at
  most `PULSEMESH_INGEST_QUEUE_WAIT_MS` (250 ms). Beyond that:
  immediate 503 + `Retry-After: 1`. 503, not 429 — the tenant is
  within its allowance; *we* are saturated, and the retry contract
  (same idempotency keys) is identical to a storage 503. Reads are
  not gated: they are index-served, hold no fsync, and must stay
  up exactly when writes are shedding load.
- **Order of checks**: auth → envelope limits → admission gate →
  quota → per-item validation/append. Saturation is detected
  before quota is spent, so a turned-away client loses no
  allowance; tenant mismatch inside a batch is a per-item reject,
  while the single-event endpoint keeps its whole-request 403.
- **Observability**: `/healthz` gains an `ingest` block — the
  configured limits, gate occupancy, and lifetime counters
  (accepted/duplicate/rejected, batches/items, saturated, storage
  errors). Counters are in-process and reset on restart; durable
  truth stays in the event-log stats. No per-tenant labels:
  cardinality must not grow with the tenant count.
- **Reference client** (`app/client.py`): chunks to batch size,
  assigns idempotency keys before the first attempt, honours
  `Retry-After` (capped) on 429/503, retries only
  `error`/`not_attempted` items from a partial result, and
  surfaces permanent rejects instead of retrying them forever.

## Alternatives considered
- **All-or-nothing batches**: simpler to describe, hostile to use.
  One malformed event in 500 would force senders to bisect their
  own buffers, and a storage failure mid-batch would either lose
  accepted work or require exactly the per-item bookkeeping this
  ADR specifies anyway.
- **207 Multi-Status for partial success**: semantically cute, but
  many HTTP clients and proxies treat non-2xx/unknown 2xx codes
  inconsistently; 202 + an explicit summary/results body is
  unambiguous and matches the single-event ack.
- **Unbounded queue with a long wait** (let the threadpool absorb
  bursts): converts overload into latency and memory, then into
  client timeouts and retry storms. Failing fast with
  `Retry-After` keeps the queue where it belongs — in the sender's
  buffer, which already exists.
- **Per-tenant admission fairness now**: one tenant's flood can
  occupy the whole gate while staying inside its rate limit if
  its allowance is large. Accepted for one process; per-tenant
  in-flight caps are the Week 3 multi-tenancy hardening item, and
  rate limits already bound each tenant's sustained share.
- **Group-commit fsync** (one fsync per batch instead of per
  event): the obvious throughput win, deliberately deferred.
  Day 5 measures first; changing the durability path and the API
  in the same increment would make the numbers uninterpretable.
  The batch processor's append seam is where it lands.
- **Streaming/NDJSON batch bodies**: better for very large
  batches, but partial-parse failure semantics are much harder to
  make honest. Revisit if a sender needs >4 MiB flushes.

## Consequences
Senders should buffer, batch, and treat 429/503 as "back off and
retry with the same keys" — docs/batching.md is the contract.
Operators watch `saturated_total`: sustained saturation means
scale out or retune limits from Day 5 numbers, not raise them
blind. The gate and counters are per-process (effective bound =
replicas × configured), the same recorded trade-off as the rate
limiter in ADR-0002.
