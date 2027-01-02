# Pipeline: ingest → aggregation → query store (Day 13)

Days 9–12 built aggregation, storage and the query/dashboard
layer, and left them unwired — the dashboard honestly charted
nothing. Day 13 wires them (`app/pipeline.py`):

- Every **stored** metric event (`kind="metric"`, finite numeric
  `value`) folds into the Day 9 aggregator under
  `(tenant_id, device_id as source, name as metric)`, deduped by
  its idempotency key. Duplicates the event log absorbed never
  reach the pipeline; batch items feed once each, in order.
- **Watermark** = newest event time seen − `allowed_lateness`
  (default 30s). A tumbling window (default 60s) finalises into
  the Day 11 store once event time moves a full lateness budget
  past its end; the Day 12 query API and dashboard then read it.
  Events arriving after finalisation are counted as `late` and
  kept out of history — never merged into an emitted point.
- **Startup replay**: the pipeline replays the durable event log
  from offset 0 before serving, rebuilding aggregator and store
  from acknowledged events. A restart no longer means an empty
  dashboard. Replay is dedupe-safe in both layers.
- `/healthz` reports a `pipeline` section (window, lateness,
  watermark, fed/late/emitted/replayed counts — counts only,
  series names stay tenant data).

Configuration: `PULSEMESH_AGGREGATION_WINDOW_MS` (default
60000), `PULSEMESH_ALLOWED_LATENESS_MS` (default 30000), both
range-validated at startup like every other limit.

## Honest limits

Aggregator and store state are in-memory and single-process:
two replicas would each aggregate the full stream, and there is
no durable aggregator state or transactional offset coupling, so
exactly-once is **not** claimed (at-least-once + dedupe is).
Replay cost grows with log size; compaction/snapshotting of
aggregated state is future work. Non-metric events are stored
and replayable but not aggregated.
