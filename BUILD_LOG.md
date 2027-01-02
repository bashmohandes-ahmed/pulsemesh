# Build Log

One shipped increment per day. Each entry: what shipped, why, and what was learned.

## Day 1 — 2026-12-21 · Foundation

- Repository, README with target architecture and public SLOs.
- ADR-0001: event-stream-first architecture.
- Ingest service skeleton: health endpoint, telemetry event schema with strict validation, in-memory sink, unit tests, CI workflow.
- Roadmap for the next 30 days.

Learned: writing the SLOs and ADRs *before* the code forces every later decision to justify itself.

## Day 2 — 2026-12-22 · API keys + per-tenant rate limiting

- `PULSEMESH_API_KEYS` config (`tenant:key:rate_per_sec:burst`), parsed
  and validated at startup; malformed config fails loudly without ever
  echoing a secret. Unset means developer mode (auth off), reported by
  `/healthz` as `auth_enabled: false` instead of failing silently.
- API-key auth on every `/v1` route: keys generated with a `pm_live_`
  prefix, stored only as SHA-256 hashes, compared in constant time.
  The key decides the tenant — writing as another tenant is a 403,
  reads are scoped to the caller, and idempotency keys are now
  per-tenant so tenants cannot swallow each other's events.
- Per-tenant token-bucket rate limiting with `X-RateLimit-*` headers
  and 429 + `Retry-After`; injectable clock so refill behaviour is
  tested deterministically, plus a concurrency test proving the
  bucket never overspends.
- App factory (`create_app(settings)`) so tests build isolated
  instances instead of sharing module globals.
- ADR-0002 (keys vs OAuth2/mTLS, token bucket vs fixed window,
  in-memory limiter trade-off), docs/authentication.md with rotation
  procedure, `.env.example`.

files: 20 in repo (19 + CI workflow), 42 tests passing

Learned: the interesting decisions were the failure modes, not the
happy path — what a misconfigured deployment should do (fail loud,
report `auth_enabled`), what a 403 should cost (no quota), and what
timing a rejected key reveals (nothing, if you compare properly).

## Day 3 — 2026-12-23 · Durable append-only event log + replay

- `app/eventlog` package replaces the in-memory sink: length+CRC32
  framed, versioned JSON records in one append-only file, fsynced
  before the 202 ack (which now carries the record's monotonic
  offset). Write/fsync failure rolls back and returns 503 — a 503
  means "unknown, retry with the same idempotency key", and dedupe
  resolves it; never a false ack.
- Crash recovery is mechanical: startup scans frames, rebuilds the
  dedupe/count/position index (idempotency and reads survive
  restarts), and truncates the first torn/corrupt frame and
  everything after it. `/healthz` reports mode, durability, record
  count and exactly what recovery truncated.
- Replay API (`GET /v1/events/replay?from_offset=&limit=`,
  tenant-scoped, `next_offset` cursor) — the consumer contract Week
  2 stream processing builds on. Count/latest now read from the log.
- Config: `PULSEMESH_EVENT_LOG` (durable file by default,
  `memory`/`off` for tests/dev with `durable: false` on /healthz,
  empty value fails startup), `PULSEMESH_EVENT_LOG_FSYNC`.
  Importing `app.main` no longer opens the log (lazy module app).
- Retention/compaction: pure policy (max records/bytes, newest
  always kept) + atomic rewrite with a checkpoint frame so offsets
  are never reused; dedupe-horizon warning in the runbook.
  Operator CLI `python -m app.eventlog` (inspect/verify/replay/
  compact, read commands never truncate).
- ADR-0003 (framing vs NDJSON, why not SQLite/Kafka yet,
  single-writer and fsync-throughput trade-offs stated),
  docs/event-log.md runbook, `.gitignore` for runtime data.

files: 41 in repo (40 + CI workflow), 134 tests passing

Learned: durability is mostly deciding what failure *means* — what
a 503 promises (unknown, retry safely), what recovery may keep
(the valid prefix, never "skip and resync"), and what a default
must never do silently (fall back to memory). The framing code is
the easy part; those three contracts are the design.

## Day 4 — 2026-12-24 · Batching + backpressure

- `POST /v1/events/batch`: envelope `{"events": [...]}` bounded by
  `PULSEMESH_BATCH_MAX_EVENTS` (500) and `PULSEMESH_BATCH_MAX_BYTES`
  (4 MiB raw body, checked before parsing). A batch is not a
  transaction — per-item results by index (`accepted`/`duplicate`
  with offset, `rejected` with stable error code, `error` /
  `not_attempted` when storage fails mid-batch and processing
  stops instead of hammering a failing log). Overall 202 if
  anything stored/deduped, 422 if every item rejected, 503 if
  storage failed before anything was stored. Validation errors
  name the field and rule, never echo submitted values.
- Quota charged per event, atomically: the token bucket learned
  `acquire(cost=...)`, so a batch pays one token per item
  all-or-nothing before anything is stored — batching cannot
  multiply a tenant's allowance, and a batch bigger than the
  burst gets an honest 429 + `Retry-After` saying "split".
- Bounded admission gate (`app/backpressure.py`) in front of every
  write, single or batch: 32 in flight, 64 queued, 250 ms wait
  (all configurable, validated at startup). Beyond that, immediate
  503 + `Retry-After` — saturation is detected before quota is
  spent, and reads stay ungated so operators can still see the
  service while writes shed load.
- `/healthz` gains an `ingest` block: configured limits, gate
  occupancy, lifetime counters (accepted/duplicate/rejected,
  batches/items, saturated, storage errors). No per-tenant labels;
  cardinality must not grow with tenant count.
- Reference client (`app/client.py`): chunking, idempotency keys
  assigned before the first attempt, capped `Retry-After` waits,
  retries only `error`/`not_attempted` items, surfaces permanent
  rejects instead of retrying them forever.
- ADR-0004 (why not all-or-nothing, 207, unbounded queues, or
  group-commit yet), docs/batching.md sender/operator guide.

files: 53 in repo (52 + CI workflow), 193 tests passing

Learned: backpressure is a contract about *where the queue
lives*. The sender already has a buffer; accepting unbounded
in-process queueing just moves that queue somewhere with worse
visibility and turns overload into timeouts and retry storms.
Failing fast with `Retry-After` is not refusing work — it is
telling the truth about capacity while idempotency keys make the
retry free.

## Day 5 — 2026-12-25 · Load-test harness + first numbers

- `tools/loadtest/` package: scenarios as JSON data (single-events,
  batch-100), closed-loop runner driving the real FastAPI app
  in-process (ASGI) or a running server via `--base-url`, warmup
  sent but never measured, idempotency keys unique per run so
  traffic never dedupes against itself, accepted counts taken from
  the service's own responses. Stats module (percentiles by linear
  interpolation from raw samples, fixed-bucket histogram), report
  module (JSON + Markdown from one dict, error-rate/p99 budgets as
  CI exit codes), CLI with durable/memory log modes.
- First measured numbers, single run per scenario on a shared VM
  (4 vCPU), in-process — a baseline, not a capacity claim
  (docs/loadtest-results/2026-12-25-day5.{md,json}): single events
  durable+fsync 978/s at concurrency 1 (p50 0.87 ms), 850/s at
  concurrency 16 (p99 30.44 ms), 934/s in-memory at concurrency 16;
  batch-100 durable 13,369 events/s (p99 80.01 ms/request). Zero
  errors in all four runs.
- ADR-0005 (closed vs open loop, coordinated omission stated,
  why not k6/Locust yet), docs/load-testing.md with method, the
  numbers, and what they do not prove.

files: 73 in repo (72 + CI workflow), 217 tests passing

Learned: concurrency past saturation buys latency, not throughput —
16 workers were *slower* than 1 for single events (850 vs 978/s)
while mean latency grew 1.0 → 18.7 ms, because the single-writer
log serialises and the extra workers only queue. Batching is the
real lever (~15.7× events/s). Publishing the caveats next to the
numbers (shared VM, in-process driver, one run) is part of the
measurement, not modesty.

## Day 6 — 2026-12-27 · Structured logging + request tracing IDs

- `app/observability` package (stdlib only): request context with
  strict validation — inbound `X-Request-ID` (8–128 chars,
  log-safe alphabet) and W3C `traceparent` are honoured when
  well-formed and *replaced*, never echoed, when malformed, because
  both are attacker-controlled strings that land in log files.
  Valid traces continue under a fresh child span; the sampled flag
  propagates.
- Pure-ASGI middleware (outermost): binds the context, stamps
  `X-Request-ID` + `traceparent` on every response, emits exactly
  one JSON access-log line per request (method, route template —
  never raw path — status, `duration_ms`, outcome, authenticated
  tenant only), and turns unhandled exceptions into a logged 500
  with a generic body. Error bodies keep the existing
  `{"detail": ...}` shape and gain a sibling `request_id`;
  validation errors no longer echo submitted input.
- JSON log formatter (text format for local terminals) with a
  documented field contract, and redaction enforced in the
  pipeline: secret-named fields recursively, `pm_live_...` /
  `Bearer ...` shapes in free text and exception messages. API
  keys, headers, query strings and event payloads are never
  logged — by construction, and by test.
- Config: `PULSEMESH_LOG_LEVEL` / `PULSEMESH_LOG_FORMAT` /
  `PULSEMESH_SERVICE_NAME`, validated fail-loud at startup like
  every other setting; one `service_started` line states the
  posture. Reference client propagates ids (fresh request id and
  child span per attempt, one trace per `send_events`, server ids
  collected on the report) and rejects malformed caller ids at
  construction.
- ADR-0006 (why JSON, request id vs trace id, no sampling yet,
  what is never logged), docs/observability.md field contract
  with a real captured access line.

files: 88 in repo (excluding .venv, caches and the runtime event
log), 333 tests passing

Learned: the access log is a security surface, not just a
diagnostic one. Every field decision — route template not raw
path, tenant from the key not the payload, redaction in the
formatter not at call sites — was about what an attacker or a
careless future call site could put into a file that gets shipped
to a log platform and pasted into tickets. Correlation is the
feature; not leaking is the design.

## Day 7 — 2026-12-28 · Week 1 postmortem + demo

- `tools/demo/` package: one command (`python -m tools.demo`)
  drives the real ingest app end to end — health, authentication
  (missing/wrong key → 401), tenant scoping (403), single event
  with offset + tracing/rate-limit headers, idempotent retry
  returning the original offset, a mixed batch (valid + duplicate
  + invalid + tenant-mismatch, per-item summary checked exactly),
  readback (count/latest/replay), rate limiting (burst-3 tenant:
  202,202,202,429,429 with `Retry-After`), and `/healthz` counter
  deltas matching the traffic. Steps record pass/fail/skip
  instead of asserting, so a misconfigured target reports every
  mismatch; exit 0/2/1 for pass/check-failure/usage. In-process
  by default (auth on, in-memory log, demo keys labelled
  not-a-secret, logs quiet unless `--verbose`); `--base-url`
  drives a running server, checking deltas against a snapshot so
  pre-existing data does not break it, with `--run-id` to avoid
  deduping against a previous run and the rate-limit step
  honestly skipped without a sacrificial noisy tenant.
- Deterministic synthetic telemetry (`tools/demo/synthetic.py`):
  seeded per event index, so slicing is consistent and the same
  seed produces byte-identical traffic anywhere; six synthetic
  cell sites, metrics + heartbeats, every event tagged
  `synthetic: true`. No synthetic value is ever presented as a
  measurement.
- docs/demo.md (what each step proves, real captured output,
  live-server caveats), docs/week1-postmortem.md: Days 1–6
  reviewed against only the recorded numbers — Day 5 load results
  cited with their caveats, SLOs stated as not yet demonstrated,
  the Day 6 date slip, single-writer ceiling, per-process rate
  limiting, untested saturation defaults, thin load evidence,
  and Week 2 risks (exactly-once semantics first). README gains
  a Demo section; roadmap Week 1 complete.

files: 101 in repo (excluding .venv, caches and the runtime event
log), 357 tests passing

Learned: a demo is a contract test wearing a friendly face. The
first run failed its own rate-limit step — synthetic events at
index 10000 carried timestamps 2.8 hours in the future and the
service correctly rejected them — which is the demo doing its
job before a reader had to. Writing the postmortem also forced
the honest sentence the numbers had been avoiding: p99 under the
SLO target in-process is not the SLO demonstrated, and saying so
in the repo is worth more than the number.

## Day 8 — 2026-12-29 · Partitioned stream + consumer groups

Week 2 opens with the stream foundation the aggregation, anomaly
and alert workers will consume from. (Anomaly detection v1, the
EWMA detector, shipped early on the evening of 2026-12-28 and is
not part of today's count beyond its tests already being in the
suite: 371 passing before today.)

- `app/stream/` package, stdlib-only: deterministic (tenant,
  source) key routing via SHA-256 over a length-prefixed encoding
  — never Python's salted `hash()`, which would route the same
  device differently in each process — with key/config validation
  (empty/blank/oversized keys and bool/non-int partition counts
  rejected, not routed).
- Partitioned log: per-partition dense offsets, high watermark,
  fetch with limit, per-key ordering preserved among other keys'
  traffic, producer idempotency-key dedupe returning the original
  record, mapping payloads copied on append, one lock so
  concurrent appends keep offsets dense and per-producer order.
  Fetching past the high watermark is an error, not an empty
  result; fetching at it means caught up.
- Consumer groups: join/leave with immediate rebalance, range
  assignment as a pure function (sorted members, contiguous
  ranges, sizes within one, join order irrelevant, standbys past
  the partition count), committed offsets that move forward only
  and survive an empty group, generation fencing against zombie
  members, fetch-next that redelivers until commit, and
  per-partition/total lag.
- Delivery is at-least-once and says so everywhere it matters:
  docs/stream-processing.md lists what exactly-once still needs
  (durable partitions, transactional offset/state coupling,
  restart-proof producer dedupe, a late-event policy) instead of
  claiming it. ADR-0007 records the decisions; roadmap Week 2
  broken into days with Day 8 and anomaly v1 ticked; README
  status and a stream-processing section added.
- Honest limits: in-memory only (log, dedupe index, group state
  reset on restart), single process, no heartbeat/failure
  detection, no retention, not wired into ingest yet — wiring
  waits for durable partition storage so Day 3's durability
  guarantee is not traded away.

files: 117 in repo (excluding .venv, caches and the runtime event
log), 448 tests passing (77 new stream tests)

Learned: the ordering guarantee is a routing property before it is
a storage property. Everything downstream — windows, anomaly
baselines, alert dedup — quietly assumes a key's records arrive in
order, and that assumption is only as strong as the hash function:
one salted `hash()` and it breaks on the first restart, silently,
in a way no downstream test would catch. Pinning the routing
scheme with a test that recomputes the digest makes changing it a
deliberate, migration-carrying decision instead of an accident.

## Day 9 — 2026-12-30 · Aggregation windows + late-event handling

- `app/aggregation/` package, stdlib-only: epoch-aligned, half-open
  event-time windows in integer milliseconds (the ingest schema's
  `ts_ms`, so no conversion on the way in) — tumbling and hopping
  assigners, with `hop > size` rejected because gaps would silently
  drop events, and hopping fan-out capped so a units typo fails at
  construction instead of allocating millions of window states.
- Keyed aggregator over (tenant, source, metric): count/sum/min/
  max/mean per window, tenant inside the key so naming collisions
  cannot merge tenants, validation mirroring ingest limits
  (non-finite values, blank/oversized keys, bool timestamps all
  rejected at construction). Empty windows emit nothing — zero rows
  are a presentation choice, not fabricated data.
- Monotonic watermark, caller-driven, never guessed from the wall
  clock; regression raises instead of un-finalising emitted
  windows. A window finalises at `end + allowed_lateness`, emits
  exactly once per process in deterministic (end, start, key)
  order, and late-but-allowed events update it until then. Events
  after finalisation go to a bounded, counted late-event side
  output with the exact missed windows — per-window judgement, so
  hopping events can be partially late and `add()` reports the
  split. Emitted aggregates are never mutated retroactively.
- Duplicate absorption for at-least-once redelivery: `(tenant,
  event_id)` dedupe, first delivery wins, checked before lateness.
  Retention is watermark-bounded (ids forgotten once every window
  the event could belong to is finalised), so expiry changes a
  redelivery's classification from duplicate to late but can never
  double-count. The optional hard cap that *can* double-count is
  off by default and counts every early eviction.
- Still not exactly-once, and says so: state is in-memory, stream
  offsets are not transactionally coupled to emission, and no
  durable checkpoint exists yet. docs/aggregation.md keeps the
  prerequisites list current; ADR-0008 records the decisions;
  roadmap Day 9 ticked with exactly-once left open; README status
  and an aggregation section added. Not wired into ingest yet, for
  the same durability reason as Day 8.

files: 126 in repo (excluding .venv, caches and the runtime event
log), 544 tests passing (96 new aggregation tests)

Learned: late data is where aggregation semantics stop being
arithmetic and start being a contract. Every choice — finalise at
end + lateness, judge lateness per window, side-output instead of
retroactive merge, dedupe before lateness, retention tied to the
watermark — is really a promise about what an emitted number means
and what happens to data that disagrees with it. The code for each
is a few lines; deciding that "final means final, and everything
else stays visible and counted" is the design, and it is also
exactly the groundwork exactly-once will stand on when durable
state arrives.

## Day 10 — 2026-12-31 · Alert rules engine

- `app/alerts/` package, stdlib-only: threshold rules over Day 9
  window aggregates (mean/total/min/max/count chosen explicitly
  per rule), validated at construction — finite thresholds only,
  tenant inside rule identity, source exact or `*`, metric never
  wildcarded, clear-threshold hysteresis required to sit on the
  healthy side.
- Per-(tenant, rule, source) inactive/pending/firing state
  machine in event time (window ends): for-duration before
  firing, pending resets silently, firing resolves only across
  the clear line, renotify intervals rate-limit repeats, and
  transitions carry value/threshold/window/severity plus
  `since_ms` (incident start, not fire time). Stale or replayed
  windows are ignored and counted, never re-evaluated.
  Unregistering a rule resolves its firing alerts through the
  same transition channel instead of dangling incidents.
- Honest limits: in-memory single-process state (re-fires after
  restart), no "no data" alerting (event-time evaluation cannot
  notice silence), no notification delivery/silences/grouping,
  anomaly scores not yet an alert input, not wired into ingest
  yet for the Days 8–9 durability reason. docs/alerting.md +
  ADR-0009 record the contract; roadmap Day 10 ticked; README
  status and an alert-rules section added.

files: 134 in repo (excluding .venv, caches and the runtime event
log), 626 tests passing (82 new alert tests)

Learned: alerting quality is mostly anti-flapping design. The
threshold comparison is one line; for-duration, hysteresis and
renotify are what decide whether anyone still reads the alerts in
month two — and making them explicit rule fields, measured in
event time, keeps every firing explainable by replay.

## Day 11 — 2026-12-31 · Time-series storage

- `app/timeseries/` package, stdlib-only: stores Day 9 emitted
  aggregates as immutable points, one per (tenant, source,
  metric, window). Identical redelivery is absorbed as a
  duplicate; a different aggregate for the same window is refused
  and counted, because overwriting would rewrite what alerts
  already fired on. Validation at the edge (count ≥ 1, finite,
  min ≤ mean ≤ max) keeps corrupt aggregates out of every future
  downsample.
- Half-open range queries on window start, tenant exact by
  construction (no cross-tenant query exists), gaps absent rather
  than zero-filled. Downsampling into epoch-aligned buckets
  recombines count/total/min/max, so bucket means are true
  count-weighted means — pinned by a test where mean-of-means
  would say 60 and the truth is ~11. Buckets report how many
  windows fed them, so partial buckets look partial.
- Retention is explicit and counted: `prune` by window end,
  optional per-series cap evicting oldest-first, both in
  `stats()`. Out-of-order appends stay sorted; concurrent appends
  lose nothing.
- Honest limits: in-memory single-process (restart loses every
  point), no durability/compression/query API/dashboard yet, not
  wired into ingest for the Days 8–10 durability reason.
  docs/timeseries.md + ADR-0010 record the contract; roadmap
  Day 11 ticked; README status and a storage section added.

files: 140 in repo (134 at Day 10 + 6 new, same counting
convention as previous days), 662 tests passing (36 new
time-series tests)

Learned: the four numbers an aggregate carries — count, total,
min, max — are a storage format, not just a summary. Because they
recombine exactly, downsampling needs no approximation and no
mean-of-means error, and the chart can never disagree with the
alert that fired on the same window. Choosing what to store was
really choosing which questions stay answerable later.

## Day 12 — 2027-01-01 · Query API + live dashboard

- `app/query/` service layer over the Day 11 store: tenant-scoped
  series discovery (source/metric, point counts, stored bounds;
  unknown tenants get an empty list, not an existence-probing
  404), half-open range queries with gaps absent, and
  count-weighted downsampling — the Day 11 contract, now
  reachable. Responses cap at 5,000 points and report
  `truncated` + `total_points` when the cap bites; a chart that
  quietly ends early looks like the data ended. Store gained
  `series_summaries(tenant)` for discovery.
- HTTP: `GET /v1/metrics/series` and `GET /v1/metrics/query`
  behind the Day 2 auth contract — the API key picks the tenant,
  a `tenant_id` parameter naming anyone else is 403, dev mode
  requires naming the tenant explicitly, reads spend quota, bad
  queries are 422. `/healthz` reports the timeseries posture
  (memory, not durable, counts only — series names are tenant
  data). Service version 0.6.0.
- `GET /dashboard`: one self-contained page, no external assets,
  warm dark palette. It holds no tenant data; the operator's key
  stays in page memory and is sent only as `X-API-Key` to this
  service. The chart draws the mean inside a min/max band and
  breaks the line at gaps; truncation and empty states say so
  on the page. Strict CSP served with it.
- Honest limits: nothing feeds the store from ingest yet — the
  aggregation worker is not wired, for the Days 8–11 durability
  reason — so a fresh process returns an empty series list and
  the dashboard says that plainly instead of drawing demo data.
  In-memory single-process, resolution bounded by the
  aggregation window, no alert/anomaly overlay yet.
  docs/query-api.md + ADR-0011 record the contract; roadmap
  Day 12 ticked; README status and a query section added.

files: 147 in repo (140 at Day 11 + 7 new: app/query ×3,
2 test files, docs/query-api.md, ADR-0011; same counting
convention as previous days), 683 tests passing (21 new
query/dashboard tests)

Learned: a query API's hardest contract is what it refuses to
imply. Truncation must be announced, absence must not become
zero, an unknown tenant must not become a 404 oracle, and an
empty dashboard must say "nothing feeds this yet" instead of
charting demo data. The endpoints were the easy part; keeping
every shortcut from turning into a quiet lie was the design.

## Day 13 — 2027-01-02 · Ingest pipeline: the dashboard charts real data

- `app/pipeline.py` wires the pieces Days 9-12 left unconnected:
  every stored metric event folds into the keyed aggregator
  (tenant, device as source, name as metric, deduped by
  idempotency key; duplicates absorbed by the log never reach
  it, batch items feed once each). Watermark = newest event
  time minus allowed lateness (60s windows / 30s lateness by
  default, env-configurable, range-validated); finalised
  windows land in the Day 11 store, so the Day 12 query API
  and dashboard chart ingested data instead of an honest empty
  state. Late events are counted, never merged into history.
- Startup replays the durable event log from offset 0,
  rebuilding aggregator + store from acknowledged events — a
  restart no longer means an empty dashboard. Dedupe in both
  layers makes replay idempotent. `/healthz` gains a counts-only
  `pipeline` section (watermark, fed/late/emitted/replayed).
  Service version 0.7.0.
- Honest limits: aggregator/store in-memory and single-process
  (two replicas would double-aggregate), replay cost is
  O(log size), exactly-once still not claimed — at-least-once
  plus dedupe. docs/pipeline.md + ADR-0012 record the contract.
- Tests: 5 new pipeline tests (finalisation timing, duplicate/
  late/non-metric counting, replay rebuild + idempotent
  re-replay, end-to-end ingest -> query API, batch feeding).
  Full suite 688 passing (683 at Day 12).

Learned: the empty dashboard was the honest state, but honesty
is not the product. The interesting decision was where the
lateness budget lives — in the watermark lag, not the
aggregator — so finalisation has exactly one meaning: event
time moved a full budget past the window end.
