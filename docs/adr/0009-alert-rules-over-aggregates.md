# ADR-0009: Alert rules evaluate window aggregates in event time

Date: 2026-12-31 · Status: accepted · Day 10

## Context

Day 9 shipped windowed aggregation with watermarks. The roadmap's
next Week 2 item is the alert rules engine: the thing that decides
a human should look at something. The design questions were what
rules read (raw events vs aggregates), what clock durations use
(wall vs event time), and how flapping is prevented.

## Decision

1. **Rules read `WindowAggregate` fields** (`mean`/`total`/
   `minimum`/`maximum`/`count`), chosen explicitly per rule.
   Alerting on raw samples pages for noise; the aggregate is the
   smoothed fact. It also keeps one evaluation path: whatever the
   aggregator emits is what alerting judges, so the two can never
   disagree about the underlying numbers.
2. **Durations are event-time** (window end times): for-duration,
   renotify intervals and incident start are all measured between
   window ends. Evaluation is deterministic and replayable — a
   post-incident replay reproduces the exact transitions.
3. **Anti-flapping is three explicit rule fields**, not heuristics:
   `for_duration_ms` (must hold continuously before firing),
   `clear_threshold` hysteresis (must cross a separate line to
   resolve), `renotify_ms` (repeat notifications rate-limited).
4. **State is per (tenant, rule, source)** and tenant is part of
   rule identity. Wildcard-source rules track each source
   independently; metrics are never wildcarded.
5. **Stale windows are ignored and counted**, never re-evaluated.
   Per state, window ends must strictly increase.
6. **The engine returns transitions; it sends nothing.**
   Notification delivery, silences and grouping are caller
   concerns. Unregistering a rule resolves its firing alerts
   through the same transition channel.

## Consequences

- If windows stop arriving, nothing fires or resolves: there is no
  "no data" alerting until a clock-driven sweep exists. This is
  documented in `docs/alerting.md`, not papered over.
- State is in-memory (Days 8–9 limit): after a restart a still-true
  condition re-fires once its for-duration elapses again. Durable
  alert state waits for durable stream storage.
- Replay determinism makes alert behaviour testable with plain
  aggregate sequences — no fake clocks, no sleeps — which is how
  the Day 10 tests pin the state machine.
