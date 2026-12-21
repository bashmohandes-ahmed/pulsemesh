"""PulseMesh ingest service.

Stateless by design (ADR-0001): validate, authenticate (Day 2),
append to the event stream. The in-memory sink is a Day-1 placeholder
for the durable partitioned log arriving on Day 3.
"""
from __future__ import annotations

import time
import uuid
from enum import Enum

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, field_validator

app = FastAPI(title="PulseMesh Ingest", version="0.1.0")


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


# Day-1 sink. Replaced by the durable event log on Day 3.
_SINK: list[TelemetryEvent] = []
_SEEN_KEYS: set[str] = set()


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok", "service": "ingest", "version": "0.1.0"}


@app.post("/v1/events", status_code=202)
def ingest(event: TelemetryEvent) -> dict:
    """Accept one event. Idempotent: a retried event with the same
    idempotency_key is acknowledged but stored once."""
    if event.idempotency_key in _SEEN_KEYS:
        return {"accepted": True, "duplicate": True}
    _SEEN_KEYS.add(event.idempotency_key)
    _SINK.append(event)
    return {"accepted": True, "duplicate": False}


@app.get("/v1/events/count")
def count() -> dict:
    return {"stored": len(_SINK)}


@app.get("/v1/events/latest")
def latest(limit: int = 10) -> list[TelemetryEvent]:
    if limit < 1 or limit > 100:
        raise HTTPException(422, "limit must be 1..100")
    return _SINK[-limit:]
