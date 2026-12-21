# PulseMesh

**A production-grade, distributed real-time telemetry & observability platform** — built in public, one shipped increment per day.

PulseMesh ingests high-volume device/service telemetry, processes it as an event stream, detects anomalies in real time, and serves live dashboards with strict latency SLOs. It is designed the way large-scale engineering organisations (Amazon, Apple, Microsoft) design systems: documented architecture decisions, measurable SLOs, automated testing at every layer, infrastructure as code, and a public build log.

> Status: Day 1 — foundation. See [BUILD_LOG.md](BUILD_LOG.md) for the daily progress and [docs/ROADMAP.md](docs/ROADMAP.md) for what ships next.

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
