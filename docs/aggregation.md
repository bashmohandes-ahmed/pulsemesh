# Aggregation: event-time windows, watermarks, late events

Week 2, shipped Day 9 (2026-12-30). The code lives in
`services/ingest/app/aggregation/` and is stdlib-only. Like the Day 8
stream it is a library, not yet wired into the ingest HTTP path:
ingest still appends to the durable event log, and the worker that
feeds stream records into this aggregator (and commits offsets only
after emission is recorded) arrives with durable partition storage,
so Day 3's durability guarantee is not traded away in the meantime.

## The model in one paragraph

Events carry **event time** (when the observation happened at the
source, epoch milliseconds — the ingest schema's `ts_ms`), not
arrival time. Each event is assigned to epoch-aligned windows for
its (tenant, source, metric) key and folded into count/sum/min/max
state. A **watermark** is the caller's assertion that event time
has progressed to a point: inputs are not expected to produce
events older than it, though they still can. A window finalises
when the watermark reaches `window.end + allowed_lateness`;
finalisation emits the aggregate once (in this process) and
discards the state. Events arriving after their window finalised go
to a **late-event side output** instead of mutating an emitted
result. Duplicate event ids are absorbed while retained, so the
stream's at-least-once redelivery does not double-count.

```python
from app.aggregation import (
    KeyedWindowAggregator, MetricEvent, TumblingWindows,
)

aggregator = KeyedWindowAggregator(
    TumblingWindows(60_000),          # one-minute windows
    allowed_lateness_ms=30_000,       # wait 30s past window end
)
aggregator.add(MetricEvent(
    event_id="req-123", tenant_id="tenant-a", source="cell-site-42",
    metric="rsrp_dbm", value=-97.0, event_time_ms=1_767_000_000_000,
))
# As inputs report progress (e.g. min event time across partitions
# minus a safety margin), advance the watermark; whatever it
# finalises comes back, ready to hand to a sink.
for aggregate in aggregator.advance_watermark(1_767_000_090_000):
    sink.write(aggregate)  # keyed by (key, window) — see below
for late in aggregator.drain_late_events():
    log_late(late)         # visible, never silently dropped
```

## Windows

- **Tumbling** (`TumblingWindows(size_ms)`): fixed, non-overlapping,
  every event in exactly one window. Right for per-minute rollups
  and anything summed again downstream.
- **Hopping** (`HoppingWindows(size_ms, hop_ms)`): windows advance
  by `hop_ms` and overlap when `hop_ms < size_ms`, so one event
  lands in several windows ("last 5 minutes, refreshed every
  minute"). `hop_ms == size_ms` is tumbling. `hop_ms > size_ms` is
  rejected at construction: it leaves gaps where events fall into
  no window at all, and silently dropped data must never be a side
  effect of window arithmetic. The fan-out `ceil(size / hop)` is
  capped (10,000) so a units typo fails at startup instead of
  allocating millions of window states on the first event.
- Windows are half-open `[start, end)` and aligned to the Unix
  epoch: an event exactly on a boundary belongs to the window
  starting there, and every worker, restart and replay assigns the
  same event to the same window. That stability is what makes
  `(key, window)` usable as an idempotency key in a downstream
  sink. Near the epoch, hopping windows can start before 0; that is
  the arithmetic every worker agrees on, not something to clamp.
- No session windows, no per-key window sizes, no percentiles:
  count/sum/min/max/mean only, until a consumer needs more. Sums
  are float64 — telemetry-grade, with summation-order rounding in
  the last bits; compare with tolerance.

## Watermarks and finalisation

- The watermark starts unset; nothing finalises until the first
  advance. It is **monotonic**: advancing to the same value is a
  no-op, moving backwards raises `WatermarkRegressionError`,
  because finalisation is irreversible and a retreating watermark
  would either resurrect emitted windows or swallow events.
  Callers with several inputs (partitions) must combine them —
  typically the minimum, minus a margin for clock skew — *before*
  advancing.
- Finalisation condition: `watermark >= window.end +
  allowed_lateness`. Allowed lateness is the freshness/correctness
  dial: larger waits longer for stragglers and retains more state,
  smaller emits sooner and sends more data to the side output.
  There is no universally right value; it should come from
  measured source lateness, and `stats()` exposes late counts so
  the choice can be tuned against reality.
- Emission order is deterministic — (window end, window start,
  key) — so the same input produces the same output sequence, and
  replaying after a crash re-emits identical aggregates that a
  `(key, window)`-keyed sink can dedupe.
- **Empty windows are never emitted.** A key with no events in a
  window produces no aggregate for it, not a zero row. Gap-filling
  is a presentation choice for dashboards, not data the aggregator
  invents.
- `current_aggregate(key, window)` exposes the partial, still-open
  aggregate for live views. It is explicitly not final.
- To drain at end of input, advance the watermark past the last
  window end plus lateness. Events arriving after that are late,
  which is the honest answer for data after close.

## Late events

An event is late *per window*: with hopping windows it can be on
time for one window and late for another. It is folded into the
open windows, and a `LateEvent` (the event, the exact missed
windows, the watermark at arrival) goes to the side output.
`add()` reports the split: `accepted` / `partially_late` / `late`
with per-window counts. An event for a window that never had state
but whose deadline has passed is still late — emitting a fresh
one-event aggregate after finalisation would break "final means
final" for every downstream consumer.

The side output is a bounded buffer (10,000 by default, oldest
dropped first, drops counted in `late_dropped_total`). Drain it
with `drain_late_events()`; what to do with late data — log it,
route it to a corrections stream, alert when the rate spikes — is
the caller's policy. What the aggregator guarantees is that late
data is *visible and counted*, never merged into an emitted result
and never silently dropped.

## Duplicates and the retention limit

Delivery from the Day 8 stream is at-least-once, so the aggregator
dedupes by `(tenant_id, event_id)` — the same scoping as ingest
idempotency keys. First delivery wins; a redelivery with a
different value does not rewrite history. Dedupe is checked before
lateness, so a redelivery of an already-counted event is reported
as a duplicate even after its window finalised.

Retention is bounded by the watermark: an id is forgotten once the
watermark passes `event_time + window size + allowed lateness`,
because by then every window the event could belong to is
finalised and a redelivery is late-dropped anyway. So expiry can
change a redelivery's *classification* (duplicate → late) but can
never double-count. The optional `max_dedupe_entries` cap is
different: it can forget an id whose windows are still open, and a
redelivery then *can* double-count. That trade is the caller's to
make explicitly, and `dedupe_evicted_total` counts every early
forgetting so it is never silent.

## Delivery semantics: still not exactly-once

**This is not exactly-once aggregation, and nothing here claims it
is.** What exists today: each window is emitted at most once *per
process*, duplicates are absorbed while ids are retained, and late
data cannot mutate emitted results. What exactly-once still needs,
unchanged from Day 8:

1. Durable partition storage, so stream offsets survive restarts.
2. Transactional coupling between "window state updated / aggregate
   emitted" and "offset committed" — either both or neither, via a
   transactional store or an idempotent sink keyed by
   `(key, window)`. Deterministic emission (above) is designed for
   that sink, but the sink does not exist yet.
3. Durable aggregator state (open windows, watermark, dedupe
   index) checkpointed with the offsets, so a restart resumes
   instead of replaying into fresh state and re-emitting.
4. Producer dedupe that survives restarts, with a retention policy
   at least as long as the redelivery horizon.

Until those land, downstream consumers must treat emission as
at-least-once across restarts and dedupe on `(key, window)`.

## Limits of this increment

- In-memory only: open windows, watermark, dedupe index and the
  late buffer all reset on process restart.
- Single process, one lock: correct under concurrent producers and
  watermark advances (tested), but throughput is one core's worth
  of dict operations until key-partitioned workers exist.
- If the watermark stalls, state grows with distinct (key, window)
  pairs — deliberately, since finalising on wall-clock guesses
  loses data silently. Alert on watermark lag and
  `stats().open_windows`.
- Not wired into ingest or the stream yet; no HTTP surface, no
  persistence, no checkpointing.
- Validation mirrors ingest limits (tenant ≤ 64 chars, source/
  metric ≤ 128, event id ≤ 256); non-finite values, blank keys and
  bool/non-int timestamps are rejected at construction.
