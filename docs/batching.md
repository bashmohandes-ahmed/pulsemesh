# Batching & backpressure — sender and operator guide

Batch ingest and bounded admission (Day 4, ADR-0004). If you send
telemetry to PulseMesh, this page is the contract; if you operate
it, the last section is what to watch.

## Sending a batch

```http
POST /v1/events/batch
X-API-Key: pm_live_...
Content-Type: application/json

{"events": [ { ...event... }, { ...event... } ]}
```

Each event is exactly the single-event schema (`tenant_id`,
`device_id`, `kind`, `name`, `ts_ms`, optional `value`, `tags`,
`idempotency_key`). **Always set `idempotency_key` yourself**,
before the first attempt, and reuse it on every retry — that is
what makes retries safe. Limits: 500 events and 4 MiB of raw body
by default (server-configured; see below).

### Try an authenticated batch locally

From the repository root, start a fresh ingest process with an in-memory log
and a demo-only key. The demo tenant's bucket holds two tokens and refills
at one token every four seconds.

```bash
cd services/ingest
python -m pip install -r requirements.txt
PULSEMESH_EVENT_LOG=memory \
  PULSEMESH_API_KEYS='demo:local-demo-key-only:0.25:2' \
  python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

Paste this block into a second terminal. Each request contains two events,
so it uses the entire demo burst. The timestamps and idempotency keys are
kept in the same payload for both requests.

```bash
batch='{
  "events": [
    {"tenant_id":"demo","device_id":"sensor-1","kind":"metric","name":"cpu.load",
     "ts_ms":1766400000000,"value":0.42,"idempotency_key":"demo-cpu-1"},
    {"tenant_id":"demo","device_id":"sensor-1","kind":"metric","name":"cpu.load",
     "ts_ms":1766400001000,"value":0.48,"idempotency_key":"demo-cpu-2"}
  ]
}'

send_batch() {
  curl -sS -i "$@" \
    -H 'X-API-Key: local-demo-key-only' \
    -H 'Content-Type: application/json' \
    --data "$batch" http://127.0.0.1:8000/v1/events/batch
  printf '\n'
}

send_batch
send_batch --retry 1 --retry-max-time 12
```

The first request returns HTTP 202. The summary shows two accepted events
and the results include an offset for each item:

```json
{
  "summary": {"received": 2, "accepted": 2, "duplicates": 0,
              "rejected": 0, "errors": 0, "not_attempted": 0},
  "results": [
    {"index": 0, "status": "accepted", "offset": 0},
    {"index": 1, "status": "accepted", "offset": 1}
  ]
}
```

The immediate second request returns HTTP 429 with a `Retry-After` header
(about eight seconds) and `{"detail":"rate limit exceeded for tenant"}`.
Curl waits for the indicated delay and retries once. The retry returns
HTTP 202 with two `duplicate` results and the original offsets. Restart
the in-memory process to repeat from an empty log.

For a sender handling HTTP 429 or admission HTTP 503, honor `Retry-After`
before resending with the same keys. Add jitter and bound the number of
attempts so multiple senders do not retry in lockstep.

### Response: per-item results, not all-or-nothing

```json
{
  "summary": {"received": 3, "accepted": 1, "duplicates": 1,
              "rejected": 1, "errors": 0, "not_attempted": 0},
  "results": [
    {"index": 0, "status": "accepted",  "offset": 128},
    {"index": 1, "status": "duplicate", "offset": 97},
    {"index": 2, "status": "rejected", "error_code": "validation",
     "error": "kind: Input should be 'metric', 'log', 'trace' or 'heartbeat'"}
  ]
}
```

| Item status | Meaning | Sender action |
|---|---|---|
| `accepted` | Stored; `offset` is new | Drop from buffer |
| `duplicate` | Already stored earlier; `offset` is the original | Drop from buffer |
| `rejected` | Will never be accepted unchanged (`validation`, `tenant_mismatch`, `too_large`) | Drop; log/dead-letter. Do **not** retry unchanged |
| `error` | Storage failed on this item; unknown whether it landed | Retry with the **same** idempotency key |
| `not_attempted` | Skipped because an earlier item hit a storage failure | Retry as-is |

Overall HTTP status:

| Status | Meaning |
|---|---|
| `202` | At least one item stored/deduped. Read `results` for the rest — a 202 can still contain `rejected`/`error` items |
| `422` | Malformed envelope, empty batch, or every item rejected |
| `413` | More than the event-count limit, or body over the byte limit. Split the batch |
| `401` | Missing/invalid API key |
| `429` | Tenant quota: a batch costs **one token per item**, charged all-or-nothing before anything is stored. Honour `Retry-After`, or split |
| `503` + `Retry-After` | Ingest saturated (admission gate full) or storage failed before anything was stored. Back off, retry unchanged with the same keys |

Quota note: because charging is all-or-nothing per batch, a batch
larger than your tenant's burst can never pass — keep batches at
or below your burst, or ask for a higher burst. Rejected items
still consume quota (the validation work was done).

### Reference client

`services/ingest/app/client.py` implements this contract: chunking,
stable idempotency keys, capped `Retry-After` waits, retrying only
`error`/`not_attempted` items, and surfacing permanent rejects.

```python
from app.client import PulseMeshClient

client = PulseMeshClient("https://ingest.example.com",
                         api_key="pm_live_...", batch_size=500)
report = client.send_events(events)   # raises IngestError with
                                      # .pending if undeliverable
print(report.accepted, report.duplicates, len(report.rejected))
```

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `PULSEMESH_BATCH_MAX_EVENTS` | `500` | Max items per batch (1–10000) |
| `PULSEMESH_BATCH_MAX_BYTES` | `4194304` | Max raw request body (1 KiB–64 MiB) |
| `PULSEMESH_INGEST_MAX_INFLIGHT` | `32` | Writes executing concurrently (1–1024) |
| `PULSEMESH_INGEST_MAX_QUEUE` | `64` | Writes allowed to wait for a slot (0–100000) |
| `PULSEMESH_INGEST_QUEUE_WAIT_MS` | `250` | Max wait for a slot before 503 (0–60000) |

Invalid values fail startup, naming the variable. The gate covers
single-event writes too; reads (`count`/`latest`/`replay`) are
never gated. Bounds are per process: with N replicas the
effective bound is N × configured.

## Operating: what to watch

`/healthz` reports the posture under `ingest`: configured limits,
`inflight`/`queued` occupancy, and lifetime counters
(`events_accepted_total`, `events_duplicate_total`,
`events_rejected_total`, `batches_total`, `batch_items_total`,
`saturated_total`, `storage_errors_total`). Counters reset on
restart — alert on rates, not totals.

- **`saturated_total` rising**: senders are being turned away with
  503. That is the gate doing its job, but sustained saturation
  means scale out or retune limits from load-test numbers
  (Day 5) — do not just raise them; a bigger gate on the same
  fsync-bound log converts explicit 503s into invisible latency.
- **`events_rejected_total` rising**: a sender is shipping bad
  data. The per-item `error_code` in its responses says why.
- **`storage_errors_total` > 0**: the event log failed an append.
  See docs/event-log.md; clients retry safely, but find the cause.
- **Duplicates spiking**: senders are retrying a lot — check for
  timeouts or saturation upstream of them.
