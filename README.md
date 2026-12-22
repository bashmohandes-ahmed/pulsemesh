# PulseMesh

**A production-grade, distributed real-time telemetry & observability platform** — built in public, one shipped increment per day.

PulseMesh ingests high-volume device/service telemetry, processes it as an event stream, detects anomalies in real time, and serves live dashboards with strict latency SLOs. It is designed the way large-scale engineering organisations (Amazon, Apple, Microsoft) design systems: documented architecture decisions, measurable SLOs, automated testing at every layer, infrastructure as code, and a public build log.

> Status: Day 2 — API keys + per-tenant rate limiting. See [BUILD_LOG.md](BUILD_LOG.md) for the daily progress and [docs/ROADMAP.md](docs/ROADMAP.md) for what ships next.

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
services/ingest/   Stateless ingest API (validation, auth, rate limiting)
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

## Run locally

```bash
cd services/ingest
python -m pip install -r requirements.txt
python -m pytest -q          # tests
uvicorn app.main:app --reload
```

## Author

Ahmed Farag — Computer & Telecommunication Engineering, Mansoura National University.
Portfolio: https://bashmohandes-ahmed.github.io/ · LinkedIn: https://www.linkedin.com/in/ahmed-f-208266329/
