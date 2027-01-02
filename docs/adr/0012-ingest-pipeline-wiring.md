# ADR-0012: Wire ingest to the store; replay the log at startup

Date: 2027-01-02 · Status: accepted

## Context

Day 12 shipped a query API and dashboard over a store nothing
fed. The empty state was honest, but a telemetry platform whose
dashboard never shows ingested data is a demo, not a system.
The pieces (Day 9 aggregator, Day 11 store) already had the
contracts; what was missing was the wiring and its failure
semantics.

## Decision

- Feed the aggregator synchronously from the write path, after
  the event log has durably stored the event and only for
  non-duplicates. The log stays the source of truth; the
  pipeline is a downstream consumer that never fails a write
  (malformed/non-metric input is counted as skipped).
- Watermark trails max event time by the allowed lateness, so
  finalisation means "event time moved a full lateness budget
  past the window end". Late events are counted, never merged.
- Replay the durable log from offset 0 at startup to rebuild
  in-memory state, instead of persisting aggregator state.
  Dedupe in both layers makes replay idempotent.

## Why

- Synchronous feeding keeps one process honest and testable;
  a separate worker needs durable partitions first (the
  exactly-once prerequisites from Day 9), and pretending
  otherwise would overclaim.
- Replay-from-log reuses the durability already paid for on
  Day 3. Persisting aggregator snapshots is a second durability
  story to keep consistent; the log already is one.

## Consequences

Restart cost is O(log size) until compaction/snapshotting
lands. Multi-replica aggregation is explicitly not supported
yet. Exactly-once remains unclaimed.
