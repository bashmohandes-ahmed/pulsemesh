# ADR-0007: Partitioned stream and consumer groups, at-least-once first

Date: 2026-12-29 · Status: accepted

## Context

Week 1 built an ingest service that validates, authenticates,
rate-limits and durably appends events, and can replay them from a
single offset. Week 2 needs stream processing on top of that:
aggregation windows, anomaly detection (v1 shipped early, evening
of 2026-12-28) and alert rules, all consuming the same events at
their own pace. A single global offset with one consumer cannot do
that — parallel workers need the stream divided, and each
processing stage needs its own position so one stage's restart does
not rewind another.

The Week 1 postmortem named exactly-once semantics as Week 2's
first risk. The temptation is to design for exactly-once on day one
and claim it. The honest sequence is the opposite: pin down
partitioning, ordering and offset semantics with tests, state
at-least-once plainly, and let exactly-once arrive when its
prerequisites (durable partitions, transactional commit coupling)
actually exist.

## Decision

An `app/stream` package, stdlib-only, in-memory for now:

- **Fixed partition count, deterministic key routing.** Records
  route by SHA-256 over a length-prefixed (tenant, source) encoding
  — never Python's salted `hash()`, which would route the same
  device differently in each process. Length-prefixing makes the
  encoding injective, so key pairs cannot collide by construction.
  Partition count is a creation-time decision: changing it
  re-routes keys and would split a key's history, so growth is a
  new stream plus migration.
- **Ordering per key, not global.** Same key → same partition →
  append order. Cross-partition order is undefined; a stream-wide
  sequence number exists for debugging and is documented as not a
  delivery order. Concurrent same-key appends order by arrival at
  the process, not payload time.
- **Dense per-partition offsets, high watermark = next offset.**
  Fetching at the watermark means caught up; fetching beyond it is
  an error, because silently returning empty would hide
  offset-confusion bugs. Committed offsets mean "next to consume",
  so lag is plain subtraction.
- **Consumer groups with range assignment.** Assignment is a pure
  function of (partition count, member set): sorted members,
  contiguous ranges, sizes within one of each other, join order
  irrelevant. Pure beats clever — members that agree on membership
  cannot disagree on ownership. Extra members are standbys.
- **Forward-only commits, generation fencing.** Membership changes
  rebalance immediately and bump a generation; commits carrying a
  stale generation, or for a partition the member no longer owns,
  or backwards, or past the high watermark, are each rejected with
  a distinct error. Committed offsets survive an empty group so a
  redeployed consumer resumes instead of replaying.
- **At-least-once delivery, stated as such.** Fetch does not
  advance the committed offset; crash before commit means
  redelivery. Producer idempotency keys dedupe retries within the
  process lifetime only. No exactly-once claim anywhere.

## Consequences

- Aggregation/anomaly/alert workers each get a group and an
  independent, resumable position; lag per group and per partition
  is measurable from day one, which is what makes a hot key or a
  falling-behind worker visible.
- Downstream handlers must be idempotent until exactly-once
  prerequisites land. That is a real cost, accepted deliberately:
  designing handlers to tolerate duplicates now is cheaper than
  discovering in Week 4 that they cannot.
- In-memory state means a restart loses the log, the dedupe index
  and group positions. Acceptable for a foundation increment that
  is not wired into ingest yet; wiring it in before durable
  partition storage exists would trade away Day 3's durability
  guarantee, so wiring waits for storage.
- No heartbeat/failure detection: a dead member holds its
  partitions until removed. Recorded as a known limit in
  docs/stream-processing.md, to be closed with the worker runtime.
- Range assignment does not account for partition load skew. If
  hot keys make ranges uneven in practice, load-aware assignment
  can replace the pure function behind the same interface — the
  coordinator does not care how ranges are computed.
