# ADR-0008: Event-time windows, watermarks and a late-event side output

Date: 2026-12-30 · Status: accepted

## Context

Day 8 shipped the partitioned stream with at-least-once delivery and
named what exactly-once still needs. The next Week 2 item was
aggregation windows with late-event handling. The design pressure is
to claim "exactly-once windows" now that dedupe exists; the honest
sequence, as in ADR-0007, is to pin the window/watermark/lateness
semantics with tests, absorb duplicates within a stated retention
limit, and keep exactly-once on the roadmap until durable partitions
and transactional offset/state coupling actually exist.

Two facts from earlier days constrain the design: event time is
epoch milliseconds (`ts_ms` in the ingest schema), and idempotency
keys are scoped per tenant. Aggregation should reuse both rather
than invent parallel conventions.

## Decision

An `app/aggregation` package, stdlib-only, in-memory for now:

- **Epoch-aligned, half-open windows, integer milliseconds.**
  Tumbling and hopping assigners; an event on a boundary belongs to
  the window starting there. Alignment to the epoch (not to first
  event or process start) makes window identity stable across
  workers, restarts and replays, which is what lets `(key, window)`
  serve as a downstream idempotency key later. `hop > size` is
  rejected — gaps would silently drop events — and hopping fan-out
  is capped so a units typo fails at construction.
- **Keyed by (tenant, source, metric).** Tenant is part of the key,
  never metadata, so tenants cannot share a window by naming
  collision. Aggregates are count/sum/min/max/mean; float64 sums,
  stated as telemetry-grade.
- **Monotonic watermark, caller-driven.** The aggregator never
  guesses event-time progress from the wall clock. Regression is an
  error, not a correction: finalisation is irreversible. Combining
  partition watermarks (minimum minus margin) is the caller's job,
  done before advancing.
- **Allowed lateness as an explicit dial.** A window finalises at
  `end + allowed_lateness`. Before that, late-but-allowed events
  update it; after that, events go to a bounded, counted
  **side output** with the exact missed windows — never merged into
  an emitted aggregate, never silently dropped. Lateness is judged
  per window, so hopping events can be partially late, and `add()`
  reports the split.
- **Dedupe within a watermark-bounded retention.** `(tenant,
  event_id)` ids are retained until the watermark passes
  `event_time + size + lateness`, after which a redelivery is
  late-dropped anyway — expiry changes classification, never
  counts. An optional hard cap can forget ids early and *can*
  double-count on redelivery; it exists for memory bounds, is off
  by default, and every eviction is counted.
- **Deterministic, once-per-process emission.** Finalised windows
  are popped under the lock (whoever pops, emits) and returned
  sorted by (end, start, key), so replays reproduce identical
  output for a future idempotent sink. Empty windows emit nothing;
  zero rows are a presentation choice, not fabricated data.
- **Not exactly-once, stated as such.** In-memory state, no
  transactional coupling to stream offsets, no durable checkpoint.
  The prerequisites list from ADR-0007 stands, with durable
  aggregator state added explicitly.

## Consequences

- The aggregation worker, when it wires stream → aggregator → sink,
  inherits pinned semantics: it advances the watermark from
  partition progress, commits offsets only after recording emission,
  and routes the side output somewhere visible. The remaining
  exactly-once work is storage and transactions, not semantics.
- A stalled watermark grows state unboundedly by design. That is a
  monitoring obligation (`stats()` exposes watermark, open windows,
  late/duplicate/eviction counters), accepted because the
  alternative — wall-clock finalisation — loses data silently.
- One lock, one process: throughput is bounded until
  key-partitioned workers shard aggregators by key, which the
  keyed design already permits (a key's windows never span shards).
- Float64 sums and no percentiles may eventually be wrong for some
  consumer; both are additive changes behind the same window
  identity, so they do not need to be guessed now.
- Allowed lateness defaults to 0 in the library, forcing each
  caller to choose its freshness/correctness point deliberately
  rather than inheriting a magic number.
