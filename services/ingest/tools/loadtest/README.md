# Load-test harness

Closed-loop driver for the ingest API (Day 5, ADR-0005): N workers
each keep one request in flight. It answers "what does this process
sustain at concurrency N, and at what latency" — not "what happens
under independent arrivals". Read the limits in
[docs/load-testing.md](../../../../docs/load-testing.md) before
quoting any number it prints.

## Run

From `services/ingest` (dependencies installed):

```bash
# Durable log, fsync before ack — the production posture:
python -m tools.loadtest --scenario tools/loadtest/scenarios/single-events.json
python -m tools.loadtest --scenario tools/loadtest/scenarios/batch-100.json

# In-memory log, to isolate the cost of durability:
python -m tools.loadtest --scenario tools/loadtest/scenarios/single-events.json --log-mode memory

# Against a running server instead of in-process:
python -m tools.loadtest --requests 5000 --concurrency 32 \
    --base-url http://localhost:8000 --api-key "$PULSEMESH_LOADTEST_API_KEY"

# Save a publishable record, and gate on budgets (exit 2 if exceeded):
python -m tools.loadtest --scenario tools/loadtest/scenarios/batch-100.json \
    --json-out result.json --md-out result.md \
    --max-error-rate 0.001 --max-p99-ms 250
```

## Pieces

- `scenario.py` — workload as data; JSON files in `scenarios/`.
  Idempotency keys are unique per run, so traffic never dedupes
  against itself and flatters the append path.
- `runner.py` — warmup (unmeasured), then the measured phase;
  accepted-event counts come from the service's own responses.
- `stats.py` — percentiles by linear interpolation between closest
  ranks, computed from raw samples, plus a fixed-bucket histogram.
- `report.py` — JSON + Markdown from one dict, budget checks.
- `cli.py` — flags, in-process app construction (durable temp log
  by default), exit codes 0 / 2 (budget) / 1 (error).
