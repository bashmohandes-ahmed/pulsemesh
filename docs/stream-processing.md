# Stream processing: partitioned log + consumer groups

Week 2 foundation, shipped Day 8 (2026-12-29). The code lives in
`services/ingest/app/stream/` and is stdlib-only. It is a library,
not yet wired into the ingest HTTP path: ingest still appends to the
durable event log (Day 3), and wiring the stream between ingest and
the aggregation/anomaly workers is a later Week 2 increment, done
once the semantics below are pinned by tests.

## The model in one paragraph

A stream is a fixed number of partitions. Each record is routed by
its (tenant, source) key to exactly one partition, where it gets a
dense offset (0, 1, 2, …). Consumer groups divide the partitions
between their members; each group tracks one committed offset per
partition — the next record to consume — and members fetch from
there, process, then commit forward. Different groups (aggregation,
anomaly detection, alerting) read the same stream independently.

```python
from app.stream import PartitionedLog, ConsumerGroupCoordinator

log = PartitionedLog(partition_count=16)
receipt = log.append("tenant-a", "cell-site-42", {"rsrp_dbm": -97},
                     idempotency_key="req-123")
# receipt.partition / receipt.offset say where it landed;
# receipt.duplicate is True if that idempotency key was seen before.

coordinator = ConsumerGroupCoordinator(log)
assignment = coordinator.join("aggregation", "worker-1")
for partition in assignment.partitions:
    records = coordinator.fetch_next("aggregation", "worker-1", partition)
    process(records)
    if records:
        coordinator.commit("aggregation", "worker-1", partition,
                           records[-1].offset + 1,
                           generation=assignment.generation)
lag = coordinator.lag("aggregation").total
```

## Routing: why the same key always lands together

Per-key ordering is only possible if every record for a key goes to
the same partition, in every process, after every restart. So
routing is SHA-256 over a length-prefixed encoding of
(tenant_id, source_key), first 8 digest bytes modulo the partition
count. Python's built-in `hash()` is deliberately not used: string
hashing is salted per process, so two workers would disagree and
ordering would break silently on restart. Length-prefixing makes
the encoding injective — ("ab", "c") and ("a", "bc") cannot collide,
and a tenant id containing a separator character cannot impersonate
another tenant's key space.

The partition count is fixed at stream creation. Changing it
re-routes keys (modulo arithmetic), which would split a key's
history across partitions and void the ordering guarantee for
records already written. Growing means a new stream plus a
migration, not a config tweak.

## Ordering guarantee — and its edges

- Records with the same (tenant, source) key are readable in append
  order. That is the guarantee aggregation windows will rely on.
- Records on different partitions have **no** defined relative
  order. Each record also carries a stream-wide `sequence` (arrival
  order at this process) for debugging, but consumers must not
  treat it as a delivery order.
- Concurrent appends of the same key are ordered by lock
  acquisition — arrival at this process, not payload timestamps. A
  producer that must preserve its own send order for a key must not
  pipeline sends for that key. Late/out-of-order event *timestamps*
  are a separate problem, handled by the late-event increment.

## Consumer groups, assignment, rebalancing

- Assignment is a pure function (range assignor): members sorted by
  id, partitions dealt as contiguous ranges, sizes differing by at
  most one, independent of join order. Every partition has exactly
  one owner per group; members beyond the partition count are
  standbys with empty assignments.
- Join/leave rebalances immediately and bumps the group
  **generation**. Commits may carry the generation from the
  member's assignment; a stale generation is rejected, which fences
  off zombie members committing after a rebalance. Fetch/commit for
  a partition the member no longer owns is rejected outright.
- Committed offsets move **forward only**, never past the high
  watermark, and survive the group becoming empty — a redeployed
  consumer resumes where it stopped. Reprocessing history will be
  an explicit operator reset, never a backwards commit.
- There is no heartbeat or session timeout yet: a member that dies
  without leaving keeps its partitions until removed. Failure
  detection belongs with the worker runtime, and until then this
  gap is a known operational limit, not a hidden one.

## Delivery semantics: at-least-once, honestly

`fetch_next` does not advance the committed offset. A consumer that
crashes after processing but before committing will see those
records again. Producer-side, an idempotency key dedupes retries —
but the dedupe index is in-memory, so it does not survive a
restart, and the log itself is in-memory today (durability is the
Day 3 event log's job; this layer will sit on durable storage).

**This is not exactly-once, and nothing here claims it is.**
Exactly-once aggregation windows still need, at minimum:

1. Durable partition storage, so offsets and records survive
   restarts together.
2. Transactional coupling between "window state updated" and
   "offset committed" — either both happen or neither, via a
   transactional store or an idempotent sink keyed by
   (partition, offset) / window id.
3. Idempotent downstream handlers for the redelivery window that
   remains, plus producer dedupe that survives restarts
   (persisted idempotency keys with a retention policy).
4. A defined late-event policy (watermarks, allowed lateness),
   because "exactly once" over a window that late data can still
   change is not a meaningful promise.

Until those land, downstream code must assume duplicates and
design for them.

## Lag

`lag(group)` reports high_watermark − committed per partition and
in total: records appended but not yet committed as consumed. It
does not count records fetched-but-uncommitted — that gap is the
at-least-once window above. Lag is the first number to alert on
when workers fall behind; per-partition lag is also how a hot key
(one partition racing ahead of the others) shows up, since
`partition_sizes()` exposes the same skew on the write side.

## Limits of this increment

- In-memory only: log, dedupe index, group state and committed
  offsets all reset on process restart.
- Single process: no replication, no cross-process coordination,
  no failure detection.
- No retention/compaction, no seek/reset API, no backpressure
  between producers and a full stream (the log grows unboundedly
  in memory — fine for a foundation, not for production).
- Not wired into ingest yet; no HTTP surface.
