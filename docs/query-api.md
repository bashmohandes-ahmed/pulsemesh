# Query API & live dashboard (Day 12)

Week 3's second increment reads what Day 11 stored:
tenant-scoped series discovery, bounded range/downsample queries
over window aggregates, and a self-contained dashboard page that
charts them. `app/query/` is the service layer; `app/main.py`
exposes it over HTTP.

## Endpoints

All `/v1` routes follow the Day 2 auth contract: with API keys
configured, `X-API-Key` is required and the key decides the
tenant. A `tenant_id` parameter naming a different tenant is a
403, never a widening of access. In developer mode (no keys)
`tenant_id` is required explicitly — a query with no tenant
would be the cross-tenant read the store refuses to have. Reads
spend rate-limit quota like every other `/v1` route.

### `GET /v1/metrics/series`

Series discovery for dashboards: every `(source, metric)` stored
for the caller's tenant, with point counts and stored bounds
(`first_start_ms`, `last_end_ms`), sorted by source then metric.
An unknown or empty tenant returns an empty list, never a 404
that would let a caller probe which tenants exist.

### `GET /v1/metrics/query`

Parameters: `metric` (required), `start_ms`, `end_ms` (required,
half-open `[start_ms, end_ms)` on window start), optional
`source`, optional `step_ms` for downsampling, optional
`tenant_id` (dev mode / must match the key).

- **Gaps are absent, never zero-filled.** "No data" and
  "measured zero" are different facts (Day 11 contract, kept).
- **Downsampling is count-weighted.** `step_ms` buckets are
  epoch-aligned; count/total/min/max recombine exactly, so a
  bucket mean is the true mean of the underlying events, never a
  mean of window means. Each bucket reports `windows`, how many
  stored windows fed it, so partial buckets look partial.
- **Responses are bounded.** At most 5,000 points return
  (`max_points` in the body). When the cap bites, `truncated`
  is true and `total_points` says how many there were — a chart
  that quietly ends early looks like the data ended, so the API
  refuses to be quiet about it. Downsample or narrow the range.
- **Bad queries are 422** with a client-safe message: empty or
  reversed ranges, negative starts, blank metric, non-positive
  step, ranges over a year, steps over a month (store limits).
- Points carry `source`, `start_ms`, `end_ms`, `windows`,
  `count`, `total`, `minimum`, `maximum` and the derived `mean`.

### `GET /dashboard`

One self-contained HTML page: no build step, no external assets,
no JavaScript libraries — it works in the offline deployment
this platform is designed for. The page itself is public and
holds no tenant data; it calls the two endpoints above with the
API key the operator pastes in. The key lives only in the page's
memory (never localStorage, never a URL) and is sent only as an
`X-API-Key` header to this service. The chart draws the mean
line inside a min/max band — a mean-only chart hides the spikes
telemetry exists to show — and breaks the line where windows are
missing. Truncated responses say so on the page. A strict CSP
(`default-src 'none'`, inline style/script only, same-origin
connect) is served with the page.

### `/healthz`

Now also reports the query-store posture: `timeseries.mode`
(`memory`), `durable: false`, series/point counts and the
conflict counter. Counts only — series names are tenant data and
`/healthz` is public. `points: 0` after a restart is expected
and visible, not silent data loss.

## Honest limits

- **Nothing feeds the store from ingest yet.** The aggregation
  worker that will append Day 9 emitted windows is not wired,
  for the same durability reason as Days 8–11: in-memory state
  plus at-least-once delivery cannot claim exactly-once, and a
  chart built on double-counted windows is worse than an empty
  one. A fresh process therefore returns an empty series list
  and the dashboard says so plainly instead of drawing demo
  data. Tests seed the store directly (`create_app(...,
  timeseries_store=...)`).
- **In-memory, single-process** (Day 11): a restart loses every
  point; durability/compression are Week 3 follow-ups.
- **Resolution is the aggregation window.** Sub-window
  drill-down is the durable event log's job (`/v1/events/replay`),
  by design (ADR-0010).
- No alert-state or anomaly overlay on the dashboard yet; the
  chart shows aggregates only.
