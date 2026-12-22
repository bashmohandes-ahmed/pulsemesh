"""PulseMesh ingest service.

Stateless by design (ADR-0001): authenticate, rate-limit, validate,
append to the event stream. The in-memory sink is a placeholder for
the durable partitioned log arriving on Day 3.

Authentication and per-tenant rate limiting landed on Day 2
(ADR-0002): when API keys are configured, every /v1 route requires
an ``X-API-Key`` header belonging to the tenant named in the event.
With no keys configured the service runs in developer mode — no
auth, no limiting — and /healthz says so out loud.
"""
from __future__ import annotations

import math
import time
import uuid
from enum import Enum

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel, Field, field_validator

from app.config import Settings, load_settings
from app.ratelimit import RateDecision, RateLimiter
from app.security import ApiKeyStore
from app.tenants import Tenant

VERSION = "0.2.0"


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


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the ingest app. Tests pass explicit settings; the
    module-level ``app`` below reads them from the environment."""
    if settings is None:
        settings = load_settings()

    key_store = ApiKeyStore(settings.entries)
    limiter = RateLimiter()

    # Placeholder sink, replaced by the durable event log on Day 3.
    # State lives inside the factory so each app instance (and each
    # test) starts clean instead of sharing module globals.
    sink: list[TelemetryEvent] = []
    # Idempotency keys are scoped per tenant: two tenants picking
    # the same key ("boot-1") must not swallow each other's events.
    seen_keys: set[tuple[str, str]] = set()

    app = FastAPI(title="PulseMesh Ingest", version=VERSION)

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
        return {
            "status": "ok",
            "service": "ingest",
            "version": VERSION,
            "auth_enabled": settings.auth_enabled,
        }

    @app.post("/v1/events", status_code=202)
    def ingest(
        event: TelemetryEvent,
        response: Response,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> dict:
        """Accept one event. Idempotent: a retried event with the same
        idempotency_key is acknowledged but stored once."""
        if tenant is not None and event.tenant_id != tenant.id:
            # A valid key writing as another tenant is either a
            # misconfigured client or an attack; either way it is
            # not charged quota and nothing is stored.
            raise HTTPException(
                403, "event tenant_id does not match API key tenant"
            )
        spend_quota(tenant, response)
        dedupe_key = (event.tenant_id, event.idempotency_key)
        if dedupe_key in seen_keys:
            return {"accepted": True, "duplicate": True}
        seen_keys.add(dedupe_key)
        sink.append(event)
        return {"accepted": True, "duplicate": False}

    @app.get("/v1/events/count")
    def count(
        response: Response,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> dict:
        spend_quota(tenant, response)
        if tenant is None:
            return {"stored": len(sink)}
        return {
            "stored": sum(1 for e in sink if e.tenant_id == tenant.id)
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
        events = (
            sink
            if tenant is None
            else [e for e in sink if e.tenant_id == tenant.id]
        )
        return events[-limit:]

    return app


app = create_app()
