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
- Partitioned stream, consumer groups, exactly-once aggregation windows, late-event handling, anomaly detection v1 (EWMA), alert rules engine.

Week 3 · Storage & query
- Time-series storage, downsampling/retention, query API, dashboard (live charts), auth + multi-tenancy hardening.

Week 4 · Production engineering
- Docker + Kubernetes manifests, Terraform, chaos tests (kill workers mid-stream), SLO dashboards, security review, v1.0 release + write-up.
