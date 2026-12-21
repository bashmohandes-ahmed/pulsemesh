# Build Log

One shipped increment per day. Each entry: what shipped, why, and what was learned.

## Day 1 — 2026-12-21 · Foundation

- Repository, README with target architecture and public SLOs.
- ADR-0001: event-stream-first architecture.
- Ingest service skeleton: health endpoint, telemetry event schema with strict validation, in-memory sink, unit tests, CI workflow.
- Roadmap for the next 30 days.

Learned: writing the SLOs and ADRs *before* the code forces every later decision to justify itself.
