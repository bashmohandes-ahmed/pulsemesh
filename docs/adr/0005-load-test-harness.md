# ADR-0005: Closed-loop load harness, in-process first

Date: 2026-12-25 · Status: accepted

## Context

Day 4 shipped batching and a bounded admission gate with limits
(32 in flight, 64 queued, 250 ms wait) chosen by reasoning, not
measurement. Before Week 2 builds on this ingest path, we need
numbers: what does one process sustain, what does durability cost,
and what does batching actually buy?

## Decision

A small harness in `services/ingest/tools/loadtest/`:

- **Closed-loop driver**: N workers, each sends the next request
  when its previous one returns. Scenarios are JSON data files;
  warmup requests are sent but never measured; accepted-event
  counts come from the service's own responses; idempotency keys
  are unique per run so traffic never dedupes against itself.
- **In-process by default** (httpx ASGI transport against the real
  FastAPI app, durable temp log with fsync), with `--base-url` to
  drive a running server when the network should be included.
- **Raw samples kept, percentiles by linear interpolation** between
  closest ranks; every published result is a JSON file the Markdown
  table is generated from, with environment and log mode recorded.
- **Budgets as exit codes** (`--max-error-rate`, `--max-p99-ms`) so
  CI can gate on regressions later.

## Alternatives considered

- **k6 / Locust / wrk**: better arrival models and reporting, but a
  new runtime and dependency for a Python service whose first
  question is comparative (durable vs memory, single vs batch).
  The scenario files keep the workload portable if we adopt one.
- **Open-loop (fixed arrival rate)**: the right model for
  production capacity and SLO verification, and the known weakness
  of closed-loop: a stalled request removes its worker from the
  offered load (coordinated omission), so tail latency is
  understated exactly when it matters. We accept that for Day 5
  because the question is saturation behaviour of this process,
  and we state the limit wherever numbers are published. Open-loop
  mode is the first upgrade when SLOs are verified in Week 4.
- **Benchmarking only the event log** (micro-benchmark): faster to
  write, but would miss validation, auth, quota and gate costs —
  the path clients actually pay for.

## Consequences

- Numbers are comparable across days on the same machine, which is
  what regression detection needs; they are not a capacity claim
  for any deployment, and docs/load-testing.md says so.
- Driver and server share one process in the default mode, so CPU
  contention is part of the measurement (a floor, not a ceiling).
- The gate limits from Day 4 can now be revisited against data:
  at concurrency 16 single-event latency is queueing-dominated
  (mean 18.7 ms vs 1.0 ms unloaded), while batch-100 sustains
  ~15.7× the events/s of single events — batching, not a bigger
  gate, is the lever. Group-commit remains unbuilt; durability
  cost measured here was small on this filesystem (850 vs
  934 events/s), which will not hold on slower disks.
