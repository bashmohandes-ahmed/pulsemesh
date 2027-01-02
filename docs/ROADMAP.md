# Roadmap — 30 days of daily increments

Week 1 · Ingest done right
- Day 1: foundation, schema, validation, tests, CI ✅
- Day 2: API keys + per-tenant rate limiting ✅
- Day 3: durable event log (append-only) + replay ✅
- Day 4: batching + backpressure ✅
- Day 5: load test harness, publish first numbers ✅
- Day 6: structured logging + request tracing IDs ✅
- Day 7: Week 1 postmortem + demo ✅

Week 2 · Stream processing
- Day 8: partitioned stream + consumer groups ✅ (per-key ordering,
  range assignment, forward-only commits, lag; at-least-once —
  exactly-once prerequisites documented, not claimed)
- Day 9: aggregation windows + late-event handling ✅ (tumbling/
  hopping windows, monotonic watermarks, allowed lateness, late
  side output, duplicate absorption within retained state;
  at-least-once — exactly-once still not claimed)
- Exactly-once aggregation (needs durable partitions +
  transactional offset/state coupling + durable aggregator state
  first)
- Anomaly detection v1 (EWMA) ✅ — shipped early, evening of
  2026-12-28; wiring into the stream comes with alert rules
- Day 10: alert rules engine ✅ (threshold rules over window
  aggregates, pending/firing/resolved in event time,
  for-duration + clear-threshold hysteresis + renotify,
  stale-window rejection; in-memory, no no-data alerting
  claimed)

Week 3 · Storage & query
- Day 11: time-series storage ✅ (immutable aggregate points,
  duplicate absorption/conflict refusal, half-open range queries,
  count-weighted downsampling, explicit counted retention;
  in-memory, durable storage not claimed)
- Day 12: query API + dashboard (live charts) ✅ (tenant-scoped
  series discovery, bounded half-open queries with reported
  truncation, count-weighted downsampling over HTTP,
  self-contained dashboard charting mean in a min/max band with
  gaps kept as gaps; store still in-memory and not yet fed from
  ingest, so a fresh process honestly charts nothing)
- Day 13: ingest pipeline ✅ (stored metric events feed the
  aggregator, watermark = max event time − allowed lateness,
  finalised windows land in the query store, startup replays
  the durable log so the dashboard survives restarts;
  in-memory/single-process, exactly-once not claimed)
- Downsampling/retention hardening, auth + multi-tenancy hardening.

Week 4 · Production engineering
- Docker + Kubernetes manifests, Terraform, chaos tests (kill workers mid-stream), SLO dashboards, security review, v1.0 release + write-up.
