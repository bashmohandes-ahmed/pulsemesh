# Load testing

How PulseMesh ingest is measured, what the first numbers are, and —
just as important — what they do not prove. Harness:
`services/ingest/tools/loadtest/` (ADR-0005). Raw results:
[loadtest-results/](loadtest-results/).

## Method

- **Closed loop**: N workers each keep one request in flight. This
  measures sustained throughput and latency at a stated
  concurrency. It does **not** model independent arrivals, and a
  stalled request removes its worker from the offered load
  (coordinated omission), so tail latencies are a floor.
- **In-process**: the driver calls the real FastAPI app through an
  ASGI transport — no socket, no uvicorn, driver and server sharing
  one process and its CPU. `--base-url` drives a running server
  when the network belongs in the measurement.
- **Warmup** requests are sent first and never measured.
  **Idempotency keys are unique per run**, so no request dedupes
  against another and skips the append. **Accepted counts** come
  from the service's responses, not from what was offered.
- Percentiles use linear interpolation between closest ranks,
  computed from raw samples. Every result JSON records scenario,
  log mode, timestamps and environment.

## First numbers — 2026-12-25 (Day 5)

Single run per scenario, shared VM (4 vCPU visible), Python 3.12.
Full record: [2026-12-25-day5.md](loadtest-results/2026-12-25-day5.md).

| Scenario | Log | Throughput | p50 | p99 | Errors |
|---|---|---|---|---|---|
| single, concurrency 1 (500 req) | durable + fsync | 978 events/s | 0.87 ms | 1.84 ms | 0 |
| single, concurrency 16 (2,000 req) | durable + fsync | 850 events/s | 18.45 ms | 30.44 ms | 0 |
| single, concurrency 16 (2,000 req) | memory | 934 events/s | 16.41 ms | 46.77 ms | 0 |
| batch-100, concurrency 8 (200 req) | durable + fsync | 13,369 events/s | 58.29 ms/req | 80.01 ms/req | 0 |

## Reading these honestly

- **Batching is the lever**: batch-100 sustains ~15.7× the
  events/s of single events at lower concurrency, because per-
  request costs (validation setup, gate, quota, HTTP) amortise
  over 100 events. Per-event latency inside a batch is ~0.6 ms
  amortised; per-request latency is what the sender waits for.
- **Concurrency past saturation buys latency, not throughput**:
  single-event throughput at concurrency 16 (850/s) is *below*
  concurrency 1 (978/s) while mean latency grows 1.0 → 18.7 ms.
  The single-writer log and shared-process driver serialise; the
  extra workers mostly queue. This is the Day 4 gate doing its
  job — bounded queueing with honest 503s beyond it — and it says
  scale-out (partitioning, Week 2), not a bigger gate, is next.
- **Durability was cheap here**: fsync-before-ack cost ~9% of
  single-event throughput on this VM's filesystem. That will not
  generalise to slower disks; re-measure before quoting it.
- **Not proven**: production capacity, network behaviour, auth-on
  cost (these runs are developer mode, no API keys), multi-tenant
  fairness under load, behaviour past the gate limits, or any SLO.
  One run per scenario on a shared machine is a baseline for
  regression comparison, nothing more.

## Reproduce

```bash
cd services/ingest
python -m tools.loadtest --scenario tools/loadtest/scenarios/single-events.json
python -m tools.loadtest --scenario tools/loadtest/scenarios/batch-100.json
python -m tools.loadtest --scenario tools/loadtest/scenarios/single-events.json --log-mode memory
```

Add `--json-out`/`--md-out` to save a record, `--max-error-rate`
and `--max-p99-ms` to gate CI (exit 2 when exceeded).
