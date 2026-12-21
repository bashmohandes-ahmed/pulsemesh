# ADR-0001: Event-stream-first architecture

Status: accepted · 2026-12-21

## Context
Telemetry arrives continuously, in bursts, sometimes late or duplicated. Consumers (aggregation, alerting, dashboards) evolve independently.

## Decision
Ingest only validates, authenticates and appends events to a partitioned, replayable event stream. All processing happens in downstream workers that can be scaled, restarted and replayed independently.

## Consequences
+ Ingest stays stateless and cheap to autoscale; no acknowledged event is lost.
+ New consumers can replay history without touching producers.
- Eventual consistency: dashboards must show freshness, and SLOs must state it.
- Requires idempotent consumers and deduplication keys from day one.
