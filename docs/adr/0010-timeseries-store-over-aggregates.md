# ADR-0010: Store window aggregates, not raw events, as the queryable series

Date: 2026-12-31 · Status: accepted

## Context

Week 3 needs storage and query. The pipeline already emits final
window aggregates (Day 9) and keeps a durable raw event log
(Day 3). The question is which of those the query layer reads.

## Decision

The time-series store holds emitted aggregates — count, total,
minimum, maximum per (tenant, source, metric, window) — and
downsamples by recombining those four numbers. Raw events stay in
the event log for replay and audit; they are not the chart source.

## Why

- Aggregates are the unit alerts already fired on (Day 10), so a
  chart and an alert can never disagree about what a window said.
- Count/total/min/max recombine exactly at any coarser step; a
  stored mean alone would force mean-of-means errors.
- Storage grows with windows × series, not with event volume,
  which is the only scaling shape a dashboard backend survives.

## Consequences

- Resolution is bounded by the aggregation window size; sub-window
  drill-down needs the event log, by design.
- Points are immutable; corrections arrive as new windows or not
  at all, matching the late-event contract of ADR-0008.
- In-memory for now; durability is a Week 3 follow-up and is not
  claimed until it exists.
