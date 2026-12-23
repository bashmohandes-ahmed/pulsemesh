# ADR-0003: Durable append-only event log with replay

Status: accepted · 2026-12-23

## Context
Days 1–2 stored accepted events in a process-local list. A restart
lost every acknowledged event and every idempotency key, which
breaks two promises already made in public: the SLO "0 acknowledged
events lost", and idempotent retries (a retry after a deploy would
be stored twice). ADR-0001 chose an event-stream-first architecture;
this ADR is the stream's first durable form, before partitioning
(Week 2) makes it distributed.

## Decision
- **One append-only file** (`app/eventlog`), configured with
  `PULSEMESH_EVENT_LOG`. Unset defaults to
  `data/pulsemesh-events.log` — durable by default.
  `memory`/`off`/`none` selects an in-memory log with identical
  offset/dedupe/replay semantics for tests and local development;
  `/healthz` reports `event_log.durable` either way, the same
  "visible, not silent" rule as `auth_enabled` (ADR-0002). A
  configured path that cannot be opened fails startup; there is no
  silent fallback to memory.
- **Length + CRC32 framing** around a versioned JSON payload
  (offset, tenant, idempotency key, received-at, the event as
  accepted). Length says how many bytes the writer intended; CRC
  says whether they arrived intact. Max payload 1 MiB, enforced at
  encode so a garbage length prefix is rejected by limit during
  recovery instead of triggering a huge allocation.
- **Fsync before ack.** `POST /v1/events` returns 202 with the
  record's offset only after write + fsync
  (`PULSEMESH_EVENT_LOG_FSYNC`, default true). Write/fsync failure
  rolls the partial frame back and returns 503 — never a false ack.
  A 503 means "unknown": the frame may have landed, so the client
  retries with the same idempotency key and dedupe resolves it.
  That is the at-least-once contract, stated rather than implied.
- **Monotonic offsets, never reused.** Consumers replay from an
  offset (`GET /v1/events/replay`, tenant-scoped, `next_offset`
  cursor) and resume exactly after any restart. Compaction writes a
  checkpoint frame carrying the high-water mark, so dropping every
  record still cannot resurrect offset 0.
- **Recovery = valid prefix.** Startup scans frames, rebuilds the
  dedupe/count/position index, and truncates at the first
  incomplete, CRC-failing, malformed, or non-monotonic frame (the
  torn tail a crash leaves). Later bytes are dropped even if they
  look valid: once framing is lost, alignment cannot be trusted.
  What recovery did is reported on `/healthz`
  (`event_log.recovery`) and by the CLI.
- **Compaction is explicit and offline.** Retention policy
  (max records / max bytes, newest record always kept) plans a
  keep-from offset; compaction rewrites checkpoint + surviving
  frames byte-for-byte via temp-file-then-rename. Dedupe memory for
  dropped records is forgotten — the retention window must far
  exceed any client retry horizon (docs/event-log.md).
- **Operator CLI** (`python -m app.eventlog`): `inspect`, `verify`
  (read-only; exit 1 on a torn tail), `replay` (NDJSON), `compact`
  (with `--dry-run`). Read commands never truncate.

## Alternatives considered
- **NDJSON + per-line CRC**: human-readable, but a torn write
  containing a newline is ambiguous, and resynchronising after
  corruption is guesswork. Length+CRC makes the recovery boundary
  mechanical. The CLI's NDJSON replay gives the readability back.
- **SQLite (WAL mode)**: genuinely good durability with less code.
  Rejected because the log *is* the product surface here — offsets,
  replay, retention and torn-tail behaviour are the semantics Week 2
  partitioning builds on, and owning the format keeps them explicit
  and testable. SQLite remains the right answer for the Week 3
  time-series store, where queries matter more than stream shape.
- **Kafka/Redpanda now**: the eventual shape, but operating a broker
  before there is a second consumer teaches nothing about the
  semantics and hides them behind someone else's defaults. The
  `EventLog` interface (append/replay/count) is the seam.
- **fsync batched/group-commit now**: higher throughput, but Day 4
  is batching + backpressure and Day 5 publishes load numbers;
  group commit belongs there, measured, not guessed here.
- **On-disk index files**: the in-memory index grows with stored
  records. Accepted for one process with explicit retention;
  segmented logs with index files are the Week 2/3 evolution.

## Consequences
+ Acknowledged events survive restarts; idempotency and tenant
  counts are rebuilt by replay, so deploys stop being data-loss
  events. The "0 acknowledged lost" SLO is now a mechanism, not a
  hope.
+ Every future consumer (aggregation, anomaly detection, dashboard)
  gets a replayable source with stable offsets from day one.
+ Crash behaviour is deterministic and tested: torn header, torn
  payload, CRC corruption, garbage length, duplicate-in-file and
  non-monotonic offsets all truncate at the same rule.
- fsync-per-append caps ingest throughput at the disk's sync rate
  until Day 4/5 batching; that is the honest price of the ack
  contract, and the load harness will put a number on it.
- Single-writer, single-file: one ingest process owns the log (the
  same assumption ADR-0002's in-memory limiter already makes).
  Running two replicas against one file would corrupt offsets;
  partitioning/replication is Week 2 work.
- The file grows until an operator compacts; retention is a policy
  decision with a dedupe trade-off, not an automatic background job
  yet. The runbook owns that until Week 3 storage lands.
