# PulseMesh

**A production-grade, distributed real-time telemetry & observability platform** — built in public, one shipped increment per day.

PulseMesh ingests high-volume device/service telemetry, processes it as an event stream, detects anomalies in real time, and serves live dashboards with strict latency SLOs. It is designed the way large-scale engineering organisations (Amazon, Apple, Microsoft) design systems: documented architecture decisions, measurable SLOs, automated testing at every layer, infrastructure as code, and a public build log.

> Status: Day 13 — ingest pipeline wired to the dashboard (Week 3). See [BUILD_LOG.md](BUILD_LOG.md) for the daily progress and [docs/ROADMAP.md](docs/ROADMAP.md) for what ships next.

## Why this project

Telecom networks, cloud platforms and fleets of devices all emit continuous telemetry. PulseMesh is a working model of the pipeline behind that: **ingest → validate → stream → aggregate → detect → alert → visualise**, engineered for correctness under load, not just a demo.

## Architecture (target)

```
Devices / services
      │  HTTPS / gRPC
      ▼
┌─────────────┐   ┌──────────────┐   ┌────────────────┐
│ Ingest API  │──▶│ Event stream │──▶│ Stream workers │
│ (stateless, │   │ (partitioned,│   │ (aggregation,  │
│  autoscaled)│   │  replayable) │   │  anomaly det.) │
└─────────────┘   └──────────────┘   └───────┬────────┘
                                             │
                    ┌────────────────────────┼───────────────────┐
                    ▼                        ▼                   ▼
              Time-series store        Alert engine        Query API
                    └────────────────────────┴───────────────────┘
                                             │
                                      Live dashboard
```

Design principles, borrowed from big-tech engineering practice:

- **Amazon**: working backwards from the customer, operational excellence, blameless postmortems, two-pizza services, APIs first.
- **Apple**: privacy by design, on-device/edge processing where possible, ruthless attention to end-to-end latency and polish.
- **Microsoft**: engineering fundamentals — testing pyramids, accessibility, secure-by-default, telemetry-driven decisions.

## SLOs (public, measured)

| Indicator | Target |
|---|---|
| Ingest availability | 99.9% monthly |
| Ingest p99 latency | < 200 ms |
| Event-to-dashboard freshness | < 5 s p95 |
| Data loss | 0 acknowledged events |

## Repository layout

```
services/ingest/   Ingest API (validation, auth, rate limiting, durable event log, batching)
docs/              Architecture decision records (ADRs), roadmap, design docs
infra/             Infrastructure as code (added incrementally)
.github/workflows/ CI: lint, unit tests, coverage gate
BUILD_LOG.md       One entry per day — what shipped, what was learned
```

## Authentication

With `PULSEMESH_API_KEYS` set (`tenant:key:rate_per_sec:burst`,
comma-separated), every `/v1` route requires an `X-API-Key` header,
events must belong to the key's tenant, reads are tenant-scoped,
and each tenant is rate-limited by a token bucket (429 +
`Retry-After` when exhausted). Keys are stored only as SHA-256
hashes. Unset, the service runs in developer mode with auth off —
`/healthz` reports `auth_enabled` either way. Full guide:
[docs/authentication.md](docs/authentication.md); rationale:
[ADR-0002](docs/adr/0002-api-keys-and-rate-limiting.md).

## Durable event log

Accepted events are appended to a length+CRC-framed, append-only log
and fsynced before the `202` ack, which carries the record's
monotonic offset. Idempotency, counts and reads survive restarts —
startup replays the log, truncates any torn tail left by a crash,
and rebuilds its indexes. Consumers replay from an offset via
`GET /v1/events/replay`; operators get an inspect/verify/replay/
compact CLI (`python -m app.eventlog`). Configured with
`PULSEMESH_EVENT_LOG` (durable file by default, `memory` for
tests/dev); `/healthz` reports durability and recovery. Guide:
[docs/event-log.md](docs/event-log.md); rationale:
[ADR-0003](docs/adr/0003-durable-append-only-event-log.md).

## Batching & backpressure

`POST /v1/events/batch` accepts up to 500 events / 4 MiB per
request (configurable) and answers with **per-item results** —
`accepted`/`duplicate` with offsets, `rejected` with a stable
error code, `error`/`not_attempted` when storage fails mid-batch.
A batch is not a transaction; idempotency keys make retrying any
subset safe. Quota is charged one token per event,
all-or-nothing, so batching cannot multiply a tenant's allowance.
Every write passes a bounded admission gate (32 in flight, 64
queued, 250 ms wait by default); beyond that the answer is an
immediate `503` + `Retry-After` instead of unbounded in-process
queueing. `/healthz` reports limits, occupancy and counters; a
reference client (`app/client.py`) implements the sender
contract. Guide: [docs/batching.md](docs/batching.md); rationale:
[ADR-0004](docs/adr/0004-batching-and-backpressure.md).

## Load testing

A closed-loop harness (`services/ingest/tools/loadtest/`) drives the
real app with single and batched events; scenarios are JSON, warmup
is unmeasured, and every published result is a JSON record with its
environment and log mode. First numbers (2026-12-25, single run per
scenario, shared VM, in-process — a baseline, not a capacity claim):
single events 978/s at concurrency 1 and 850/s at concurrency 16
(durable log, fsync before ack, p99 30 ms), batch-100 13,369
events/s — batching is worth ~15.7× here. Method, limits and raw
results: [docs/load-testing.md](docs/load-testing.md);
rationale: [ADR-0005](docs/adr/0005-load-test-harness.md).

## Observability

Every request gets a request id and a W3C trace context
(`X-Request-ID` / `traceparent`, validated and replaced when
malformed, echoed on every response and in error bodies), and one
structured JSON access-log line records route template, status,
duration, outcome and the authenticated tenant — never headers,
query strings, payloads or API keys, with redaction enforced in
the logging pipeline itself. Guide:
[docs/observability.md](docs/observability.md); rationale:
[ADR-0006](docs/adr/0006-structured-logging-and-tracing.md).

## Demo

Week 1 in one command — auth, tenant scoping, single + batch
ingest, idempotent retries, rate limiting, readback and the
`/healthz` counters, checked step by step against the real app
with deterministic synthetic telemetry:

```bash
cd services/ingest
python -m tools.demo
```

Guide, sample output and how to point it at a running server:
[docs/demo.md](docs/demo.md). What Week 1 proved, what it got
wrong, and what Week 2 risks: [docs/week1-postmortem.md](docs/week1-postmortem.md).

## Stream processing (in progress, Week 2)

`app/stream/` is the partitioned-stream foundation the aggregation,
anomaly and alert workers will consume from: deterministic
(tenant, source) key routing (SHA-256, never Python's salted
`hash()`), per-key ordering within a partition, dense offsets, and
consumer groups with range assignment, forward-only committed
offsets, generation fencing and per-partition lag. Delivery is
**at-least-once** — exactly-once is explicitly not claimed until
durable partitions and transactional offset/state coupling exist.
The EWMA anomaly detector (`app/anomaly.py`) shipped early on
2026-12-28. Design and limits: [docs/stream-processing.md](docs/stream-processing.md);
rationale: [ADR-0007](docs/adr/0007-partitioned-stream-and-consumer-groups.md).

## Aggregation windows & late events

`app/aggregation/` aggregates the stream by (tenant, source,
metric) over epoch-aligned event-time windows — tumbling or
hopping — with count/sum/min/max/mean per window. A monotonic
**watermark** drives finalisation: a window emits once (per
process) when the watermark reaches its end plus the configured
**allowed lateness**; events arriving after that go to a bounded,
counted late-event side output instead of mutating an emitted
result, and duplicate event ids are absorbed while retained so
at-least-once redelivery does not double-count. This is still
**not exactly-once** — state is in-memory and offset commits are
not yet transactionally coupled to emission. Contract and limits:
[docs/aggregation.md](docs/aggregation.md); rationale:
[ADR-0008](docs/adr/0008-aggregation-windows-and-late-events.md).

## Alert rules

`app/alerts/` evaluates Day 9 window aggregates against
threshold rules: per-(tenant, rule, source) inactive/pending/
firing state, a for-duration the condition must hold before
firing, clear-threshold hysteresis so hovering values do not
flap, and renotify intervals — all measured in event time
(window ends), so evaluation is deterministic and replayable.
Stale/replayed windows are ignored and counted. The engine
returns transitions; it sends nothing, keeps state in memory,
and does not claim "no data" alerting. Contract and limits:
[docs/alerting.md](docs/alerting.md); rationale:
[ADR-0009](docs/adr/0009-alert-rules-over-aggregates.md).

## Time-series storage

`app/timeseries/` stores Day 9 emitted aggregates as immutable
points, one per (tenant, source, metric, window): identical
redeliveries are absorbed, conflicting re-emissions are refused,
and tenant isolation is by construction. Range queries are
half-open and fabricate no zero points for gaps; downsampling
recombines count/total/min/max, so bucket means are true
count-weighted means, never means of means. Retention is explicit
(`prune`, per-series caps) and counted. In-memory and
single-process — durable storage is not claimed. Contract and
limits: [docs/timeseries.md](docs/timeseries.md); rationale:
[ADR-0010](docs/adr/0010-timeseries-store-over-aggregates.md).

## Query API & live dashboard

`GET /v1/metrics/series` discovers a tenant's stored series and
`GET /v1/metrics/query` returns bounded half-open range points —
or count-weighted downsampled buckets with `step_ms` — with
truncation reported, never silent. The tenant always comes from
the API key; a `tenant_id` parameter can only confirm it.
`GET /dashboard` is a self-contained page (no external assets)
that charts mean inside a min/max band with the operator's key,
breaking the line at gaps instead of zero-filling them. Nothing
feeds the store from ingest yet, so a fresh process honestly
charts nothing and says so. Contract and limits:
[docs/query-api.md](docs/query-api.md); rationale:
[ADR-0011](docs/adr/0011-query-api-and-dashboard.md).

## Run locally

```bash
cd services/ingest
python -m pip install -r requirements.txt
python -m pytest -q          # tests
uvicorn app.main:app --reload  # durable log at data/pulsemesh-events.log
```

## Author

Ahmed Farag — Computer & Telecommunication Engineering, Mansoura National University.
Portfolio: https://bashmohandes-ahmed.github.io/ · LinkedIn: https://www.linkedin.com/in/ahmed-f-208266329/

## Contributing

Issues and pull requests are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md)
for setup and test commands. New here? Start with a
[good first issue](https://github.com/bashmohandes-ahmed/pulsemesh/labels/good%20first%20issue):
small, scoped tasks with acceptance criteria in the issue body. Please comment
on the issue before starting so work is not duplicated.
