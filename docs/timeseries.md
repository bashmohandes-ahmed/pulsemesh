# Time-series storage (Day 11)

Week 3 opens with storage: `app/timeseries/` holds the window
aggregates Day 9 emits, as immutable points, and answers range and
downsample queries over them.

## Contract

- **One point per (key, window).** Key is `(tenant, source,
  metric)`; window identity is `(start_ms, end_ms)`, so hopping
  windows of different sizes starting together coexist.
- **Emitted means immutable.** An identical redelivery is absorbed
  as a duplicate (at-least-once upstream makes this normal); a
  *different* aggregate for the same window is refused with
  `ConflictingPointError` and counted. Overwriting would rewrite
  what alerts already fired on.
- **Validation at the edge.** Count ≥ 1, finite values,
  `minimum ≤ mean ≤ maximum`. An inconsistent aggregate is corrupt
  data, and storing it would poison every downsample containing it.
- **Tenant isolation by construction.** Queries name a tenant
  exactly; there is no cross-tenant query to forget to filter.
- **Range queries are half-open** on window start:
  `[start_ms, end_ms)`, ordered by (key, start, end). Gaps return
  nothing — no zero points are fabricated, because "no data" and
  "measured zero" are different facts.
- **Downsampling is count-weighted.** Buckets are epoch-aligned
  `step_ms` intervals; a point joins the bucket containing its
  window start. Count/total/min/max recombine exactly, so the
  bucket mean is the true mean of the underlying events, never a
  mean of window means. Each bucket reports how many windows fed
  it, so partial buckets at retention edges are visible as partial.
- **Retention is explicit and counted.** `prune(before_ms)` drops
  points whose window *ended* at or before the cutoff;
  `max_points_per_series` evicts oldest-first per series. Both
  report counts in `stats()`; nothing disappears silently.

## Honest limits

In-memory, single-process: a restart loses every point. No
durability, compression, query API or dashboard yet — those are
the rest of Week 3, in that order. The store is not wired into
ingest, for the same durability reason as Days 8–10: wiring waits
until the pipeline's durability story is end-to-end, not
per-component.
