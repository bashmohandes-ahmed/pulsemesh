# Event log — operations guide

The durable append-only log behind ingest (Day 3, ADR-0003). Every
accepted event is appended here and fsynced before the client is
acknowledged; counts, latest and replay all read from it.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `PULSEMESH_EVENT_LOG` | `data/pulsemesh-events.log` | Log file path, or `memory`/`off`/`none` for the in-memory log (tests/local dev only) |
| `PULSEMESH_EVENT_LOG_FSYNC` | `true` | Fsync before acknowledging each append. `false` is for load testing; it voids the no-acknowledged-loss guarantee |

In production set an absolute path on a persistent volume, e.g.
`PULSEMESH_EVENT_LOG=/var/lib/pulsemesh/events.log`. The file is
created mode `0600` (tenant data). If the path cannot be opened the
service fails to start — it never silently falls back to memory.

Check the posture any time via `/healthz`:

```json
"event_log": {
  "mode": "file", "durable": true, "fsync": true,
  "records": 128, "next_offset": 128, "size_bytes": 49152,
  "recovery": {"records_recovered": 128, "truncated_bytes": 0,
               "reason": null}
}
```

Alert on `durable: false` outside development, and on
`recovery.truncated_bytes > 0` after a restart — it means the
previous process died mid-write (the torn tail was truncated; no
acknowledged event was lost, but find out why it died).

## API surface

- `POST /v1/events` → `202 {"accepted": true, "duplicate": false,
  "offset": N}`. A retry with the same idempotency key (per tenant)
  returns `"duplicate": true` with the **original** offset, including
  after restarts. `503` means "not acknowledged — retry with the
  same idempotency key"; `413` means the event exceeds the 1 MiB
  stored-size limit.
- `GET /v1/events/count`, `GET /v1/events/latest?limit=` — as
  before, now served from the log index.
- `GET /v1/events/replay?from_offset=N&limit=M` (M ≤ 1000) →
  `{"records": [{"offset", "received_at_ms", "event"}], "next_offset"}`.
  Tenant-scoped. Consumer loop: process a page, persist
  `next_offset`, resume from it after any restart. A short page
  means you are caught up; `next_offset` is then the log tail, so
  polling it picks up new appends.

## CLI

Run from `services/ingest`:

```bash
python -m app.eventlog inspect --path data/pulsemesh-events.log
python -m app.eventlog verify  --path data/pulsemesh-events.log
python -m app.eventlog replay  --path data/pulsemesh-events.log \
    --from-offset 100 --limit 50 --tenant acme
python -m app.eventlog compact --path data/pulsemesh-events.log \
    --max-records 100000 --dry-run
python -m app.eventlog compact --path data/pulsemesh-events.log \
    --max-records 100000
```

`inspect`/`verify`/`replay` are read-only and safe against a live
service (a frame being written concurrently may show as a torn
tail — `verify` reports it, exit code 1, and changes nothing).
`compact` rewrites the file and **must run while the service is
stopped**: the log is single-writer.

## Retention & compaction

The log grows until compacted. Policy options: `--max-records`,
`--max-bytes`, or `--keep-from-offset`. Compaction drops a prefix,
preserves surviving offsets byte-for-byte, and records the
high-water mark in a checkpoint frame so offsets are never reused.

⚠️ **Dedupe horizon:** compaction forgets the idempotency keys of
dropped records. A client retrying an event older than the
retention window will store it again under a new offset. Keep the
window far longer than any client's retry horizon (days, not
minutes), and treat compaction as a deliberate operator action
until Week 3 storage automates retention.

## Recovery behaviour

On startup the service scans the file, rebuilds its indexes, and
truncates the first incomplete/corrupt frame and everything after
it (a crash mid-write leaves exactly that torn tail). Acknowledged
(fsynced) records are never in the truncated region. If `verify`
reports a problem on a stopped service, starting the service — or
running `compact` — performs the truncation; take a file copy first
if you want to forensically inspect the tail.

## Backup

The log is one file: stop the service (or snapshot the volume) and
copy it. Restoring is placing the file at `PULSEMESH_EVENT_LOG` and
starting; recovery validates it frame by frame. Copying a live file
can capture a torn final frame, which recovery truncates — the copy
is still a valid log up to the last complete frame.

## Limits (Day 3, honestly)

- Single writer: one ingest process per log file. Two replicas
  sharing a file will corrupt offsets; partitioning is Week 2.
- The in-memory index grows with stored records; retention bounds
  it. Segmented logs with on-disk indexes come with Week 2/3.
- Fsync-per-append bounds throughput by disk sync latency until
  Day 4 batching / group commit, measured on Day 5.
- Max stored event size 1 MiB (frame payload).
