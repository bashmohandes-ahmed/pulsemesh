# ADR-0011: Bounded tenant-scoped queries, honest empty dashboard

Date: 2027-01-01 · Status: accepted

## Context

Day 11 stored window aggregates; Week 3 next needs them read
back — a query API and a live dashboard. Two failure shapes
matter more than features here: a query layer that can be made
to return unbounded data (a year of minute windows is ~525k
points), and a dashboard that looks alive while charting
nothing real, or leaks one tenant's series to another.

## Decision

- Queries are tenant-exact and key-resolved: the API key picks
  the tenant, a `tenant_id` parameter can only confirm it (403
  otherwise), and dev mode requires naming the tenant explicitly
  rather than offering a cross-tenant default.
- Responses cap at 5,000 points and report `truncated` +
  `total_points` when the cap bites. Downsampling (`step_ms`)
  is the intended way to see a long range, and it stays
  count-weighted.
- Series discovery returns an empty list for unknown tenants,
  not a 404 that probes existence.
- The dashboard is one self-contained page with no external
  assets; it holds no data, keeps the operator's key in page
  memory only, draws mean inside a min/max band, and breaks the
  line at gaps.
- Until the aggregation worker feeds the store, the dashboard's
  empty state says exactly that. No demo data is drawn.

## Why

- A silently truncated chart is a lie about when data ended;
  an explicit truncation flag turns it into a client choice.
- Tenant isolation that depends on a query parameter is one
  forgotten filter away from a leak; resolving the tenant from
  the credential keeps Day 2's contract intact.
- A dashboard needing a CDN breaks in offline deployments and
  leaks usage to third parties; the chart is ~100 lines of
  canvas, which does not justify either cost.

## Consequences

- Clients must downsample or page by range for long windows;
  that cost is explicit instead of hidden in response size.
- The store is still in-memory and unfed from ingest, so the
  query API's correctness is proven against seeded stores, not
  live traffic. Wiring the worker — with the durability story
  Days 8–11 deferred — remains the Week 3 follow-up, and until
  then "empty" is the honest production answer.
