"""PulseMesh ingest service.

Authenticate, rate-limit, validate, append to the durable event
log (Day 3, ADR-0003). The process itself stays stateless in the
ADR-0001 sense — all state that matters lives in the append-only
log, and a restart rebuilds every index by replaying it.

Authentication and per-tenant rate limiting landed on Day 2
(ADR-0002): when API keys are configured, every /v1 route requires
an ``X-API-Key`` header belonging to the tenant named in the event.
With no keys configured the service runs in developer mode — no
auth, no limiting — and /healthz says so out loud. It likewise
reports whether the event log is durable or in-memory.
"""
from __future__ import annotations

import math
import time
import uuid
from contextlib import asynccontextmanager
from enum import Enum

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, Field, field_validator

from app.config import Settings, load_settings
from app.eventlog import (
    AnyEventLog,
    AppendFailedError,
    LogClosedError,
    RecordTooLargeError,
    open_event_log,
)
from app.ratelimit import RateDecision, RateLimiter
from app.security import ApiKeyStore
from app.tenants import Tenant

VERSION = "0.3.0"


class EventKind(str, Enum):
    metric = "metric"
    log = "log"
    trace = "trace"
    heartbeat = "heartbeat"


class TelemetryEvent(BaseModel):
    """One telemetry event. Strict on purpose: bad data rejected at the
    edge is cheaper than bad data cleaned downstream."""

    tenant_id: str = Field(min_length=1, max_length=64)
    device_id: str = Field(min_length=1, max_length=128)
    kind: EventKind
    name: str = Field(min_length=1, max_length=128)
    value: float | None = None
    ts_ms: int = Field(gt=0, description="Event time, epoch milliseconds")
    tags: dict[str, str] = Field(default_factory=dict)
    idempotency_key: str = Field(default_factory=lambda: uuid.uuid4().hex)

    @field_validator("ts_ms")
    @classmethod
    def reject_far_future(cls, v: int) -> int:
        # Clock-skew guard: accept up to 5 minutes of future skew.
        if v > int(time.time() * 1000) + 5 * 60 * 1000:
            raise ValueError("event timestamp too far in the future")
        return v


def create_app(
    settings: Settings | None = None,
    event_log: AnyEventLog | None = None,
) -> FastAPI:
    """Build the ingest app. Tests pass explicit settings (and may
    inject a log to simulate restarts/failures); the module-level
    ``app`` below reads settings from the environment.

    Opening the log runs crash recovery: any torn tail is truncated
    and the dedupe/count indexes are rebuilt before the first
    request is served, so idempotency holds across restarts.
    """
    if settings is None:
        settings = load_settings()

    key_store = ApiKeyStore(settings.entries)
    limiter = RateLimiter()
    log = event_log if event_log is not None else open_event_log(settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        log.close()

    app = FastAPI(
        title="PulseMesh Ingest", version=VERSION, lifespan=lifespan
    )
    # Exposed for tests and operational tooling; handlers close over
    # ``log`` directly.
    app.state.event_log = log

    def require_tenant(request: Request) -> Tenant | None:
        """Resolve the caller from X-API-Key.

        Returns None only in developer mode (no keys configured);
        with auth enabled a missing or unknown key is a 401 before
        any handler logic — or quota accounting — runs.
        """
        if not settings.auth_enabled:
            return None
        header = request.headers.get("x-api-key")
        if not header:
            raise HTTPException(401, "missing API key")
        tenant = key_store.authenticate(header)
        if tenant is None:
            raise HTTPException(401, "invalid API key")
        return tenant

    def spend_quota(tenant: Tenant | None, response: Response) -> None:
        """Charge one request against the tenant's token bucket.

        Sets X-RateLimit-* on the response either way so clients can
        pace themselves before they hit the wall; on exhaustion,
        raises 429 with Retry-After.
        """
        if tenant is None:  # developer mode: no limiting
            return
        decision: RateDecision = limiter.acquire(tenant)
        headers = {
            "X-RateLimit-Limit": str(decision.limit),
            "X-RateLimit-Remaining": str(decision.remaining),
        }
        if not decision.allowed:
            headers["Retry-After"] = str(max(1, math.ceil(decision.retry_after)))
            raise HTTPException(
                429, "rate limit exceeded for tenant", headers=headers
            )
        response.headers.update(headers)

    @app.get("/healthz")
    def healthz() -> dict:
        # Public on purpose: load balancers and uptime checks do not
        # hold tenant keys. auth_enabled is reported so a deployment
        # that forgot its keys is obvious, not silently open.
        stats = log.stats()
        return {
            "status": "ok",
            "service": "ingest",
            "version": VERSION,
            "auth_enabled": settings.auth_enabled,
            # Durability posture, out loud like auth_enabled: a
            # deployment running on the in-memory log, or one that
            # truncated a torn tail at startup, must be visible to
            # monitoring instead of silently lossy. The file path
            # itself is not reported — /healthz is public and the
            # path is deployment detail (the CLI shows it locally).
            "event_log": {
                "mode": stats.mode,
                "durable": stats.durable,
                "fsync": stats.fsync,
                "records": stats.records,
                "next_offset": stats.next_offset,
                "size_bytes": stats.size_bytes,
                "recovery": {
                    "records_recovered":
                        stats.recovery.records_recovered,
                    "truncated_bytes":
                        stats.recovery.truncated_bytes,
                    "reason": stats.recovery.reason,
                },
            },
        }

    @app.post("/v1/events", status_code=202)
    def ingest(
        event: TelemetryEvent,
        response: Response,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> dict:
        """Accept one event and return its log offset.

        Idempotent: a retried event with the same idempotency_key is
        acknowledged with the *original* offset and stored once —
        including after a restart, because the dedupe index is
        rebuilt from the log. The 202 is sent only after the record
        is durable (fsynced, unless explicitly disabled)."""
        if tenant is not None and event.tenant_id != tenant.id:
            # A valid key writing as another tenant is either a
            # misconfigured client or an attack; either way it is
            # not charged quota and nothing is stored.
            raise HTTPException(
                403, "event tenant_id does not match API key tenant"
            )
        spend_quota(tenant, response)
        try:
            result = log.append(event.model_dump(mode="json"))
        except RecordTooLargeError:
            raise HTTPException(
                413, "event exceeds maximum stored size"
            ) from None
        except (AppendFailedError, LogClosedError):
            # Not stored, not acknowledged: 503 tells the client to
            # retry with the same idempotency key, which is safe
            # whether or not a partial write reached disk (recovery
            # truncates torn tails; dedupe covers the rest).
            raise HTTPException(
                503, "event log unavailable; retry"
            ) from None
        return {
            "accepted": True,
            "duplicate": result.duplicate,
            "offset": result.offset,
        }

    @app.get("/v1/events/count")
    def count(
        response: Response,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> dict:
        spend_quota(tenant, response)
        return {
            "stored": log.count(
                tenant.id if tenant is not None else None
            )
        }

    @app.get("/v1/events/latest")
    def latest(
        response: Response,
        limit: int = 10,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> list[TelemetryEvent]:
        if limit < 1 or limit > 100:
            raise HTTPException(422, "limit must be 1..100")
        spend_quota(tenant, response)
        records = log.latest(
            limit=limit,
            tenant_id=tenant.id if tenant is not None else None,
        )
        return [TelemetryEvent(**r.event) for r in records]

    @app.get("/v1/events/replay")
    def replay(
        response: Response,
        from_offset: int = 0,
        limit: int = 100,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> dict:
        """Replay stored events from an offset, ascending.

        The consumer contract: process records, remember the last
        offset, resume from ``next_offset`` after any restart.
        Tenant-scoped like every other read — a caller only ever
        replays its own events, and ``next_offset`` still advances
        past other tenants' records so resuming cannot livelock.
        """
        if from_offset < 0:
            raise HTTPException(422, "from_offset must be >= 0")
        if limit < 1 or limit > 1000:
            raise HTTPException(422, "limit must be 1..1000")
        spend_quota(tenant, response)
        records = log.replay(
            from_offset=from_offset,
            limit=limit,
            tenant_id=tenant.id if tenant is not None else None,
        )
        stats = log.stats()
        if records:
            # If a full page came back there may be more; resume
            # right after the last record returned. A short page
            # means we reached the tail: resume at the log's
            # next_offset so polling picks up future appends.
            next_offset = (
                records[-1].offset + 1
                if len(records) == limit
                else stats.next_offset
            )
        else:
            # Nothing (matching) at or after from_offset: resume at
            # the tail, but never rewind a client that is ahead.
            next_offset = max(from_offset, stats.next_offset)
        return {
            "records": [
                {
                    "offset": r.offset,
                    "received_at_ms": r.received_at_ms,
                    "event": r.event,
                }
                for r in records
            ],
            "next_offset": next_offset,
        }

    return app


def __getattr__(name: str):
    # Lazy module-level app (PEP 562): `uvicorn app.main:app` builds
    # it on first access, but merely importing this module must not
    # open the durable log — tests, the CLI and tooling import it in
    # environments where creating data/ would be a side effect (or
    # fail outright on a read-only filesystem).
    if name == "app":
        instance = create_app()
        globals()["app"] = instance
        return instance
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
