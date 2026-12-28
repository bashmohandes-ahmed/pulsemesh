"""Deterministic synthetic telemetry for the demo (Day 7).

The demo must produce the same traffic on every machine, so events
are derived from a seed rather than sampled from the clock or a
global RNG. Each event index gets its own ``random.Random`` seeded
from ``(seed, index)``: generating events 10..19 therefore yields
exactly the tail of generating 0..19, which keeps the single-event
step and the batch step consistent no matter how they are sliced.

The shapes imitate a small telecom fleet (cell sites reporting CPU,
memory, throughput, signal strength and temperature, with periodic
heartbeats) because that is the traffic PulseMesh is built for —
but every value is synthetic and labelled as such in the tags.
"""
from __future__ import annotations

import random

# (metric name, low, high, decimals). Ranges are plausible for the
# quantity, not measured from any real fleet.
_METRICS = (
    ("cpu.load", 0.05, 0.95, 3),
    ("mem.used_ratio", 0.20, 0.90, 3),
    ("net.throughput_mbps", 12.0, 940.0, 1),
    ("rf.rsrp_dbm", -118.0, -72.0, 1),
    ("temp.celsius", 18.0, 61.0, 1),
)
_SITES = ("mansoura-north", "cairo-east", "giza-west", "alexandria-port")
_FIRMWARE = ("4.2.1", "4.2.3", "4.3.0")
_DEVICES = 6
# One heartbeat per this many events, like a real agent's keepalive
# mixed into its metric stream.
_HEARTBEAT_EVERY = 5


def generate_events(
    *,
    seed: int,
    tenant_id: str,
    count: int,
    base_ts_ms: int,
    start_index: int = 0,
    run_id: str | None = None,
) -> list[dict]:
    """Return ``count`` synthetic events starting at ``start_index``.

    ``base_ts_ms`` anchors event time (event *i* is stamped
    ``base + i`` seconds); callers pass "a minute ago" so the
    service's future-skew guard never fires, while tests pass a
    fixed anchor and get byte-identical events. ``run_id`` is
    appended to idempotency keys when a demo runs twice against a
    persistent server and must not dedupe against its first run;
    the default (None) keeps keys purely seed-derived.
    """
    if count < 0:
        raise ValueError(f"count must be >= 0, got {count}")
    if start_index < 0:
        raise ValueError(f"start_index must be >= 0, got {start_index}")
    if base_ts_ms <= 0:
        raise ValueError(f"base_ts_ms must be > 0, got {base_ts_ms}")
    return [
        _event(seed, tenant_id, index, base_ts_ms, run_id)
        for index in range(start_index, start_index + count)
    ]


def _event(
    seed: int,
    tenant_id: str,
    index: int,
    base_ts_ms: int,
    run_id: str | None,
) -> dict:
    rng = random.Random(f"pulsemesh-demo:{seed}:{index}")
    device = f"cell-site-{index % _DEVICES + 1:02d}"
    key = f"demo-seed{seed}-{index:05d}"
    if run_id:
        key = f"{key}-{run_id}"
    event = {
        "tenant_id": tenant_id,
        "device_id": device,
        "ts_ms": base_ts_ms + index * 1000,
        "tags": {
            "site": rng.choice(_SITES),
            "firmware": rng.choice(_FIRMWARE),
            "synthetic": "true",
        },
        "idempotency_key": key,
    }
    if index % _HEARTBEAT_EVERY == _HEARTBEAT_EVERY - 1:
        event.update(kind="heartbeat", name="agent.heartbeat", value=1.0)
    else:
        name, low, high, decimals = _METRICS[index % len(_METRICS)]
        event.update(
            kind="metric",
            name=name,
            value=round(rng.uniform(low, high), decimals),
        )
    return event


def summarise(events: list[dict]) -> dict:
    """Small factual summary of a generated set, for the report.

    Counts only — the demo never presents synthetic values as if
    they were measurements of anything.
    """
    kinds: dict[str, int] = {}
    devices: set[str] = set()
    for event in events:
        kinds[event["kind"]] = kinds.get(event["kind"], 0) + 1
        devices.add(event["device_id"])
    return {
        "events": len(events),
        "devices": len(devices),
        "kinds": dict(sorted(kinds.items())),
    }
