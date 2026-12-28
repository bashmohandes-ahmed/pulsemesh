"""End-to-end demo scenario against the real ingest app (Day 7).

One scripted pass over everything Week 1 shipped, in the order a
new reader meets it: health, authentication, tenant scoping, a
single event, an idempotent retry, a mixed batch, readback
(count / latest / replay), per-tenant rate limiting, and the
/healthz counters proving the totals. Every step checks the
service's own response — status, offsets, summaries, headers —
never assumes success from having sent a request.

The runner talks to anything with httpx-style ``get``/``post``
(FastAPI's TestClient in-process, or an httpx.Client against a
running server), and it snapshots /healthz and the tenant count
first, checking *deltas*: the same scenario is honest against a
fresh in-process app and against a server that already holds data.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable

from tools.demo.report import DemoReport, StepResult
from tools.demo.synthetic import generate_events, summarise

# Demo-only credentials for the in-process app. They are printed in
# docs/demo.md on purpose: the app they unlock exists for one
# process run with an in-memory log, and pretending they are secret
# would teach exactly the wrong habit.
DEMO_TENANT = "demo-fleet"
DEMO_API_KEY = "pm_live_demo_fleet_key_not_a_secret"
NOISY_TENANT = "demo-noisy"
NOISY_API_KEY = "pm_live_demo_noisy_key_not_a_secret"
# The noisy tenant's allowance: burst 3, refill slow enough that a
# demo run never sees a token come back. Five sends therefore give
# a deterministic 3 accepted / 2 × 429.
NOISY_BURST = 3
NOISY_ATTEMPTS = 5


@dataclass(frozen=True)
class DemoConfig:
    seed: int = 7
    batch_events: int = 12
    tenant_id: str = DEMO_TENANT
    api_key: str = DEMO_API_KEY
    # None disables the rate-limit step (recorded as skipped):
    # against a real server there may be no sacrificial tenant.
    noisy_tenant_id: str | None = NOISY_TENANT
    noisy_api_key: str | None = NOISY_API_KEY
    run_id: str | None = None
    # Anchors synthetic event time; None means "a minute ago".
    base_ts_ms: int | None = None

    def __post_init__(self) -> None:
        if not 1 <= self.batch_events <= 400:
            raise ValueError(
                f"batch_events must be 1..400, got {self.batch_events}"
            )
        if bool(self.noisy_tenant_id) != bool(self.noisy_api_key):
            raise ValueError(
                "noisy_tenant_id and noisy_api_key must be set together"
            )


def build_demo_settings(*, verbose: bool = False):
    """Settings for the in-process demo app.

    Auth on (the demo exists to show it), in-memory log (a demo
    must not write into the operator's durable log), and logging
    quiet by default so the summary is readable — ``--verbose``
    restores the Day 6 JSON access lines.
    """
    from app.config import Settings, TenantKeyEntry
    from app.tenants import Tenant

    return Settings(
        entries=(
            TenantKeyEntry(
                tenant=Tenant(
                    id=DEMO_TENANT, rate_per_sec=1000.0, burst=10_000
                ),
                key=DEMO_API_KEY,
            ),
            TenantKeyEntry(
                tenant=Tenant(
                    id=NOISY_TENANT, rate_per_sec=0.1, burst=NOISY_BURST
                ),
                key=NOISY_API_KEY,
            ),
        ),
        auth_enabled=True,
        event_log_path=None,
        log_level="INFO" if verbose else "CRITICAL",
    )


class _Scenario:
    """Mutable state shared by the steps of one run."""

    def __init__(self, client: Any, config: DemoConfig) -> None:
        self.client = client
        self.config = config
        base_ts = config.base_ts_ms or int(time.time() * 1000) - 60_000
        # Index 0 is the single event; the batch continues the same
        # deterministic stream, so the whole run is one traffic set.
        self.events = generate_events(
            seed=config.seed,
            tenant_id=config.tenant_id,
            count=1 + config.batch_events,
            base_ts_ms=base_ts,
            run_id=config.run_id,
        )
        self.steps: list[StepResult] = []
        self.health_before: dict = {}
        self.count_before = 0
        self.single_offset: int | None = None

    # -- plumbing -------------------------------------------------
    def record(self, name: str, ok: bool, detail: str) -> bool:
        self.steps.append(
            StepResult(name, "pass" if ok else "fail", detail)
        )
        return ok

    def step(self, name: str, fn: Callable[[], tuple[bool, str]]) -> None:
        """Run one check; an exception is a failed step with the
        error named, not a crashed demo."""
        try:
            ok, detail = fn()
        except Exception as exc:  # noqa: BLE001 - reported, not hidden
            ok, detail = False, f"raised {type(exc).__name__}: {exc}"
        self.record(name, ok, detail)

    def auth(self, key: str | None = None) -> dict:
        return {"X-API-Key": key or self.config.api_key}

    # -- steps ----------------------------------------------------
    def health_first(self) -> tuple[bool, str]:
        r = self.client.get("/healthz")
        self.health_before = r.json()
        ok = (
            r.status_code == 200
            and self.health_before.get("status") == "ok"
            and self.health_before.get("auth_enabled") is True
        )
        log = self.health_before.get("event_log", {})
        return ok, (
            f"GET /healthz → {r.status_code}, auth_enabled="
            f"{self.health_before.get('auth_enabled')}, event log "
            f"{log.get('mode')} (durable={log.get('durable')}), "
            f"{log.get('records')} records already stored"
        )

    def auth_rejected(self) -> tuple[bool, str]:
        event = self.events[0]
        missing = self.client.post("/v1/events", json=event)
        wrong = self.client.post(
            "/v1/events",
            json=event,
            headers={"X-API-Key": "pm_live_not_the_demo_key_0000"},
        )
        ok = missing.status_code == 401 and wrong.status_code == 401
        return ok, (
            f"no key → {missing.status_code}, wrong key → "
            f"{wrong.status_code} (both must be 401)"
        )

    def cross_tenant_rejected(self) -> tuple[bool, str]:
        forged = {**self.events[0], "tenant_id": "someone-else"}
        r = self.client.post(
            "/v1/events", json=forged, headers=self.auth()
        )
        return r.status_code == 403, (
            f"valid key writing as another tenant → {r.status_code} "
            "(must be 403, nothing stored, no quota spent)"
        )

    def single_event(self) -> tuple[bool, str]:
        # Snapshot the tenant count first so readback checks are
        # deltas, honest against a non-empty server too.
        before = self.client.get(
            "/v1/events/count", headers=self.auth()
        )
        self.count_before = before.json().get("stored", 0)
        r = self.client.post(
            "/v1/events", json=self.events[0], headers=self.auth()
        )
        body = r.json()
        self.single_offset = body.get("offset")
        ok = (
            r.status_code == 202
            and body.get("accepted") is True
            and body.get("duplicate") is False
            and isinstance(self.single_offset, int)
            and bool(r.headers.get("x-request-id"))
            and bool(r.headers.get("traceparent"))
            and bool(r.headers.get("x-ratelimit-remaining"))
        )
        return ok, (
            f"POST /v1/events → {r.status_code}, offset "
            f"{self.single_offset}, X-Request-ID "
            f"{r.headers.get('x-request-id')}, rate-limit remaining "
            f"{r.headers.get('x-ratelimit-remaining')}"
        )

    def duplicate_retry(self) -> tuple[bool, str]:
        r = self.client.post(
            "/v1/events", json=self.events[0], headers=self.auth()
        )
        body = r.json()
        ok = (
            r.status_code == 202
            and body.get("duplicate") is True
            and body.get("offset") == self.single_offset
        )
        return ok, (
            f"same idempotency key resent → {r.status_code}, "
            f"duplicate={body.get('duplicate')}, offset "
            f"{body.get('offset')} (original {self.single_offset}, "
            "stored once)"
        )

    def mixed_batch(self) -> tuple[bool, str]:
        n = self.config.batch_events
        invalid = {
            **self.events[1],
            "kind": "banana",
            "idempotency_key": f"demo-invalid-{self.config.seed}",
        }
        wrong_tenant = {
            **self.events[1],
            "tenant_id": "someone-else",
            "idempotency_key": f"demo-forged-{self.config.seed}",
        }
        items = [
            *self.events[1:],
            self.events[0],      # duplicate of the single event
            invalid,             # rejected: validation
            wrong_tenant,        # rejected: tenant mismatch
        ]
        r = self.client.post(
            "/v1/events/batch",
            json={"events": items},
            headers=self.auth(),
        )
        summary = r.json().get("summary", {})
        expected = {
            "received": n + 3,
            "accepted": n,
            "duplicates": 1,
            "rejected": 2,
            "errors": 0,
            "not_attempted": 0,
        }
        ok = r.status_code == 202 and summary == expected
        return ok, (
            f"POST /v1/events/batch ({n + 3} items) → "
            f"{r.status_code}, summary {summary} — a batch is not "
            "a transaction; each item answers for itself"
        )

    def readback(self) -> tuple[bool, str]:
        n = self.config.batch_events
        count = self.client.get(
            "/v1/events/count", headers=self.auth()
        ).json()
        stored_delta = count.get("stored", 0) - self.count_before
        latest = self.client.get(
            "/v1/events/latest?limit=5", headers=self.auth()
        ).json()
        from_offset = self.health_before["event_log"]["next_offset"]
        replay = self.client.get(
            f"/v1/events/replay?from_offset={from_offset}&limit=1000",
            headers=self.auth(),
        ).json()
        offsets = [rec["offset"] for rec in replay.get("records", [])]
        ok = (
            stored_delta == 1 + n
            and len(latest) == min(5, self.count_before + 1 + n)
            and all(e["tenant_id"] == self.config.tenant_id
                    for e in latest)
            and len(offsets) == 1 + n
            and offsets == sorted(offsets)
            and replay.get("next_offset", 0) > (offsets[-1] if offsets else -1)
        )
        return ok, (
            f"count grew by {stored_delta} (1 single + {n} batch), "
            f"latest returns this tenant only, replay from offset "
            f"{from_offset} returns {len(offsets)} records in order, "
            f"next_offset {replay.get('next_offset')}"
        )

    def rate_limited(self) -> tuple[bool, str]:
        cfg = self.config
        events = generate_events(
            seed=cfg.seed,
            tenant_id=cfg.noisy_tenant_id,
            count=NOISY_ATTEMPTS,
            # start_index offsets event time by index seconds, so
            # anchor it back: these events are "now", not +2.8 h.
            base_ts_ms=self.events[0]["ts_ms"] - 10_000 * 1000,
            start_index=10_000,
            run_id=cfg.run_id,
        )
        statuses, retry_after = [], None
        for event in events:
            r = self.client.post(
                "/v1/events", json=event,
                headers=self.auth(cfg.noisy_api_key),
            )
            statuses.append(r.status_code)
            retry_after = r.headers.get("retry-after", retry_after)
        expected = [202] * NOISY_BURST + [429] * (
            NOISY_ATTEMPTS - NOISY_BURST
        )
        ok = statuses == expected and retry_after is not None
        return ok, (
            f"noisy tenant (burst {NOISY_BURST}) sent "
            f"{NOISY_ATTEMPTS} events → {statuses}, "
            f"Retry-After: {retry_after} on the 429s"
        )

    def health_totals(self) -> tuple[bool, str]:
        n = self.config.batch_events
        noisy_stored = NOISY_BURST if self.config.noisy_api_key else 0
        after = self.client.get("/healthz").json()
        before_log = self.health_before["event_log"]
        before_ingest = self.health_before["ingest"]

        def delta(section: str, key: str) -> int:
            return after[section][key] - (
                before_log if section == "event_log" else before_ingest
            )[key]

        checks = {
            "records": (delta("event_log", "records"),
                        1 + n + noisy_stored),
            "accepted": (delta("ingest", "events_accepted_total"),
                         1 + n + noisy_stored),
            # Single-event retry + the duplicate inside the batch.
            "duplicates": (delta("ingest", "events_duplicate_total"), 2),
            "rejected": (delta("ingest", "events_rejected_total"), 2),
            "batches": (delta("ingest", "batches_total"), 1),
            "batch_items": (delta("ingest", "batch_items_total"), n + 3),
            "saturated": (delta("ingest", "saturated_total"), 0),
            "storage_errors": (
                delta("ingest", "storage_errors_total"), 0),
        }
        ok = all(actual == want for actual, want in checks.values())
        detail = ", ".join(
            f"{name} +{actual}" for name, (actual, _) in checks.items()
        )
        return ok, f"/healthz counter deltas: {detail}"


def run_demo(
    client: Any, config: DemoConfig, *, target: str
) -> DemoReport:
    """Run the full scenario and return its report (never raises
    for a service mismatch; transport errors become failed steps)."""
    scenario = _Scenario(client, config)
    report = DemoReport(
        seed=config.seed,
        tenant_id=config.tenant_id,
        target=target,
        synthetic=summarise(scenario.events),
        steps=scenario.steps,
    )
    scenario.step("health", scenario.health_first)
    scenario.step("authentication", scenario.auth_rejected)
    scenario.step("tenant scoping", scenario.cross_tenant_rejected)
    scenario.step("single event", scenario.single_event)
    scenario.step("idempotent retry", scenario.duplicate_retry)
    scenario.step("mixed batch", scenario.mixed_batch)
    scenario.step("readback (count/latest/replay)", scenario.readback)
    if config.noisy_api_key:
        scenario.step("rate limiting", scenario.rate_limited)
    else:
        scenario.steps.append(StepResult(
            "rate limiting", "skip",
            "no noisy tenant configured for this target",
        ))
    scenario.step("health counters", scenario.health_totals)
    return report
