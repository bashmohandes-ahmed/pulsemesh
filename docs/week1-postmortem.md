# Week 1 postmortem — ingest done right (Days 1–6)

Written on Day 7 (2026-12-28), alongside the
[demo](demo.md) that exercises the whole week in one command.
Blameless and specific: what shipped, what the only measurements
we have actually say, what was wrong or is still weak, and what
Week 2 must not sleepwalk into. Numbers below are only ones
already recorded in [BUILD_LOG.md](../BUILD_LOG.md) and
[loadtest-results/2026-12-25-day5.md](loadtest-results/2026-12-25-day5.md);
nothing was re-measured for this document.

## What shipped

| Day | Date | Increment | Tests | Files in repo |
|---|---|---|---|---|
| 1 | 2026-12-21 | Foundation: schema, strict validation, health, CI, ADR-0001, public SLOs | — | — |
| 2 | 2026-12-22 | API keys (hashed, constant-time compare), tenant scoping, per-tenant token-bucket rate limiting, ADR-0002 | 42 | 20 |
| 3 | 2026-12-23 | Durable append-only event log: CRC-framed, fsync before ack, crash recovery, replay API, retention, operator CLI, ADR-0003 | 134 | 41 |
| 4 | 2026-12-24 | Batch ingest with per-item results, quota charged per event, bounded admission gate (backpressure), reference client, ADR-0004 | 193 | 53 |
| 5 | 2026-12-25 | Closed-loop load-test harness, first published numbers, ADR-0005 | 217 | 73 |
| 6 | 2026-12-27 | Structured JSON logging, request/trace IDs, redaction in the pipeline, ADR-0006 | 333 | 88 |

Two honest notes on the table itself: Day 6 landed on 12-27, not
12-26 — the "one increment per day" cadence slipped a day and the
build log says so by its dates. And file/test counts are process
signals, not quality claims; they are recorded because growth was
a stated goal, not because 333 tests prove correctness.

## The only performance numbers we have

Day 5, single run per scenario, shared VM (4 vCPU visible),
driver and server in one process over ASGI — no socket, no TLS,
no second machine. Full method and caveats:
[load-testing.md](load-testing.md).

| Scenario | Throughput | p50 | p99 | Errors |
|---|---|---|---|---|
| Single events, durable + fsync, concurrency 1 | 978 events/s | 0.87 ms | 1.84 ms | 0 / 500 |
| Single events, durable + fsync, concurrency 16 | 850 events/s | 18.45 ms | 30.44 ms | 0 / 2,000 |
| Single events, in-memory log, concurrency 16 | 934 events/s | 16.41 ms | 46.77 ms | 0 / 2,000 |
| Batch-100, durable + fsync, concurrency 8 | 13,369 events/s | 58.29 ms/req | 80.01 ms/req | 0 / 200 req |

What these do and do not establish:

- **Batching is the lever**: ~15.7× the events/s of single-event
  ingest at concurrency 16, because one request amortises
  validation, quota and HTTP overhead over 100 appends.
- **Concurrency past the single writer buys latency, not
  throughput**: 16 workers were *slower* than 1 for single events
  (850 vs 978/s) while mean latency grew 1.0 → 18.7 ms. The log
  serialises appends; extra workers only queue. This is the
  clearest architectural fact Week 1 produced.
- **fsync was not the bottleneck here** (durable 850/s vs memory
  934/s at concurrency 16) — on this VM's storage, in-process.
  That says nothing about a cloud volume under real network load.
- Against the public SLOs: measured p99s sit under the 200 ms
  ingest target, but in-process on a shared VM is not the
  production path the SLO describes, so the SLO is **not yet
  demonstrated**. Availability (99.9%), event-to-dashboard
  freshness (< 5 s p95 — no dashboard exists yet) and zero
  acknowledged loss (designed for, tested by unit tests, never
  chaos-tested) are all unmeasured. Publishing the caveats next
  to the numbers was deliberate and stays the rule.

## What worked

- **Decisions before code.** SLOs and ADR-0001 on Day 1 meant
  every later increment had to justify itself against a written
  contract. Six ADRs now record not just choices but the rejected
  alternatives (OAuth2/mTLS, SQLite/Kafka, all-or-nothing batches,
  k6/Locust) and the trade-offs accepted.
- **Failure semantics as the design.** The recurring pattern that
  paid off: define what each failure *promises* — a 503 means
  "unknown, retry with the same idempotency key", recovery keeps
  the valid prefix and truncates the torn tail, saturation is an
  immediate 503 + `Retry-After` instead of invisible queueing,
  misconfiguration fails startup loudly or is reported on
  `/healthz` (`auth_enabled`, `durable`) rather than silently
  degrading.
- **Testability seams.** The app factory, injectable clock for
  the token bucket, and pure cores (batch processor, retention
  policy, load-test stats) made deterministic tests possible
  instead of sleeps and mocks of the thing being tested.
- **Security treated as a surface, not a feature.** Keys stored
  only as hashes, tenant taken from the key never the payload,
  error bodies that never echo submitted values, log fields
  chosen against what an attacker could put in them, redaction
  enforced in the formatter rather than at call sites.
- **Outside eyes.** A batch-response framing bug (a stray
  `content-length: 0` header carrier) was found by an external
  contributor, Shivam Gupta, and is recorded in the code where it
  was fixed. The demo and docs exist partly to invite more of
  that.

## Mistakes and limits (still true today)

- **Single-writer ceiling.** One process, one log file, appends
  serialised. Correct and simple for Week 1; it is also the
  throughput wall the Day 5 numbers hit. Group commit and
  partitioning were explicitly deferred (ADR-0003/0004) and remain
  owed before any scale claim.
- **Rate limiting is per-process.** Each replica would enforce
  the full tenant allowance, so the effective limit is
  replicas × configured (ADR-0002). Fine for one instance;
  a shared store is required before scaling out, and until then
  the limit is a fairness mechanism, not a hard cap.
- **One API key per tenant, rotation = restart.** No overlapping
  keys, no expiry, no scopes. Acceptable for now, recorded in
  docs/authentication.md, but it will hurt the first real
  rotation.
- **Backpressure defaults are untested under saturation.** The
  gate (32 in flight, 64 queued, 250 ms) was reasoned, not
  measured: Day 5's highest concurrency was 16, so saturation
  behaviour has unit tests but no load evidence. Tuning waits
  for an open-loop or higher-concurrency run.
- **Load evidence is thin.** One run per scenario, closed-loop
  (coordinated omission makes tail latency a floor), in-process
  driver, shared VM. Good enough to find the batching lever and
  the serialisation wall; not a capacity number.
- **Counters are not metrics.** `/healthz` counters reset on
  restart, carry no labels, and have no exporter; logs have no
  sampling or shipping story yet. Week 4 owns this, but until
  then "observability" means logs and a health endpoint.
- **Replay is a contract, not yet a stream.** Tenant-scoped
  replay advances `next_offset` past other tenants' records so
  consumers cannot livelock, but there is no partitioning,
  consumer-group offset storage, or delivery guarantee beyond
  "read from an offset". Week 2 builds on exactly this seam.
- **Validation echoed input until Day 6.** FastAPI's default
  error body mirrored submitted payloads back to clients (and
  potentially into their logs); batch items never did, single
  events did. Fixed, with the rule now uniform — but it shipped
  for five days.

## Risks Week 2 inherits

Week 2 is stream processing: partitioned stream, consumer groups,
exactly-once aggregation windows, late-event handling, anomaly
detection v1 (EWMA), alert rules. The risks, in order:

1. **"Exactly-once" is a semantics decision, not a feature.**
   Aggregation state and consumer offset must commit atomically
   or the guarantee is marketing. Decide the mechanism (and what
   it costs) in an ADR before code, the way Week 1 decided 503
   semantics before the log.
2. **Ordering vs partitioning.** Partitioning by tenant/device
   preserves per-key order and breaks global order; windows and
   late-event rules must state which they assume.
3. **Late and out-of-order events.** Event time vs ingest time,
   watermark choice, and what a too-late event does (dropped,
   side-output, window revision) will define correctness for
   every aggregate and alert downstream.
4. **Backpressure moves downstream.** Week 1 shed load at the
   edge with idempotent retries; a slow consumer must not turn
   into unbounded in-process buffering — the same bounded-queue
   rule applies inside the stream layer.
5. **State growth.** Window state, dedupe horizons and consumer
   offsets all grow; retention/compaction thinking from Day 3
   has to extend to stream state before it becomes an outage.
6. **Anomaly detection false positives.** EWMA thresholds tuned
   on synthetic data will page on real traffic shapes; ship it
   as a signal with measured behaviour on the demo/load traffic,
   not as an alert anyone trusts yet.

## Verdict

Week 1 delivered what it promised: an ingest path that
authenticates, limits, durably stores, batches, sheds overload
honestly, and explains itself in logs — with the limits above
written down rather than discovered later. It is not yet a
platform: no stream processing, no query, no dashboard, no
deployment story. The demo proves the surface behaves; the
numbers prove batching matters and the single writer is the wall;
Week 2's job is to build on the replay contract without breaking
the failure semantics that made Week 1 trustworthy.
