# Alerting — rules over window aggregates (Day 10)

`app/alerts/` turns Day 9 window aggregates into alert transitions.
It evaluates; it does not notify. Sending (webhook, email, pager) is
the caller's job, fed by the transitions the engine returns — the
same separation as the aggregator emitting aggregates without
deciding who consumes them.

## Rules

An `AlertRule` is a frozen, validated value:

| Field | Meaning |
|---|---|
| `rule_id`, `tenant_id` | Identity is the pair. A rule only ever sees its own tenant's aggregates. |
| `source` | Exact source id, or `"*"` for every source in the tenant. |
| `metric` | Always exact — no wildcard metrics. |
| `field` | Which aggregate number is read: `mean` (default), `total`, `minimum`, `maximum`, `count`. |
| `comparator`, `threshold` | `gt`/`gte`/`lt`/`lte` against a finite threshold. NaN/infinite thresholds are rejected at construction. |
| `for_duration_ms` | Condition must hold continuously this long (window-end event time) before firing. `0` = fire on first breaching window. |
| `clear_threshold` | Optional hysteresis line on the healthy side of `threshold`. Firing alerts resolve only when the value crosses it. |
| `renotify_ms` | While firing, re-emit at most this often. `0` = notify once. |
| `severity` | `info` / `warning` / `critical`, carried on every transition. |
| `enabled` | Disabled rules are registered but never evaluated. |

Rules evaluate aggregates, not raw events: a window mean/max/count
is already the smoothed fact an operator would look at, and alerting
on single samples pages people for noise.

## State machine

State is per `(tenant, rule, source)` — a wildcard rule over fifty
sources has fifty independent states, so one source recovering never
resolves another's incident.

```
INACTIVE ──breach──▶ PENDING ──held ≥ for_duration──▶ FIRING
   ▲                    │                                │
   └──── no breach ─────┘                                │
   └────────────────── value crosses clear line ─────────┘
```

- **PENDING** emits nothing. A non-breaching window resets it
  silently — nobody was notified, so nobody needs an all-clear.
- **FIRING** emits one `FIRING` transition, then optional
  `RENOTIFY` transitions, then exactly one `RESOLVED`.
- Transitions carry the observed value, threshold, clear line, the
  causing window, severity, and `since_ms` — when the condition
  first started holding, i.e. the incident start, not the moment
  the for-duration elapsed.

## Time and ordering

Durations are measured in **event time** (window end times), not
wall clock. Evaluation is therefore deterministic and replayable:
the same aggregates in the same order produce the same transitions,
which is what lets a post-incident replay explain why an alert
fired when it did.

Aggregates for one state must arrive with strictly increasing
window end times. A stale or repeated window is ignored and counted
in `stats().stale_total`, never re-evaluated — re-evaluating an old
window could resurrect a resolved alert. (Upstream, the aggregator
already emits each window exactly once per process; the engine
defends itself anyway because delivery is at-least-once.)

## Registry behaviour

- Registering a duplicate `(tenant, rule_id)` raises
  `DuplicateRuleError`. Quietly replacing a rule under a live id
  would orphan its firing state or change what a firing alert
  means; unregister first.
- `unregister` returns `RESOLVED` transitions for alerts that were
  firing, so callers can send the all-clear instead of leaving a
  dangling incident. Pending alerts are dropped silently.
- `active_alerts()` lists pending + firing; `stats()` exposes
  evaluated/unmatched/stale and transition counters.

## Honest limits

- **In-memory, single process.** State resets on restart: a firing
  alert whose condition still holds re-fires after restart once its
  for-duration elapses again. Durable alert state belongs with the
  durable stream (same limit as Days 8–9); it is not claimed here.
- **No "no data" alerting.** If windows stop arriving, no transition
  happens — event-time evaluation cannot notice silence. That needs
  a clock-driven sweep and is future work, stated rather than faked.
- **Not wired into ingest yet**, for the same durability reason as
  Days 8–9. The engine consumes `WindowAggregate` values; wiring it
  to the aggregator's emission in the ingest process waits for
  durable partition storage.
- **No notification delivery, silences, or grouping.** Transitions
  are returned to the caller. Alertmanager-style inhibition/silence
  rules are out of scope for this increment.
- Anomaly detection (EWMA, shipped 2026-12-28) is not yet an alert
  input; rules read aggregate fields only. Wiring anomaly scores in
  as a field is a candidate follow-up, not done here.
