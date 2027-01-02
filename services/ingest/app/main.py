"""PulseMesh ingest service.

Authenticate, rate-limit, validate, append to the durable event
log (Day 3, ADR-0003). The process itself stays stateless in the
ADR-0001 sense — all state that matters lives in the append-only
log, and a restart rebuilds every index by replaying it.

Batching and backpressure landed on Day 4 (ADR-0004):
``POST /v1/events/batch`` accepts up to a configured number/bytes
of events with per-item results and partial-failure semantics, and
every write (single or batch) passes a bounded admission gate —
when the process is saturated the answer is an immediate
503 + ``Retry-After``, never unbounded in-process queueing.

Authentication and per-tenant rate limiting landed on Day 2
(ADR-0002): when API keys are configured, every /v1 route requires
an ``X-API-Key`` header belonging to the tenant named in the event.
With no keys configured the service runs in developer mode — no
auth, no limiting — and /healthz says so out loud. It likewise
reports whether the event log is durable or in-memory.

Structured logging and request tracing landed on Day 6
(ADR-0006): every request gets a request id and a W3C trace
context, every response echoes them, error bodies carry the
request id, and one JSON access-log line per request records
route template, status and duration — never headers, query
strings, payloads or keys. See docs/observability.md.

The query API and live dashboard landed on Day 12 (ADR-0011):
tenant-scoped series discovery and bounded range/downsample
queries over the Day 11 time-series store, plus a self-contained
dashboard page that calls them with the operator's key.

The pipeline landed on Day 13 (ADR-0012): every stored metric
event is folded into the Day 9 aggregator, finalised windows land
in the Day 11 store the dashboard reads, and startup replays the
durable log so a restart rebuilds the store from acknowledged
events. Aggregator/store state is still in-memory and
exactly-once is still not claimed. See docs/pipeline.md.
"""
from __future__ import annotations

import json
import math
import time
import uuid
from contextlib import asynccontextmanager
from enum import Enum

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException
from pydantic import BaseModel, Field, field_validator

from app.backpressure import AdmissionGate
from app.batching import BatchProcessor, ItemRejected, http_status_for
from app.config import Settings, load_settings
from app.eventlog import (
    AnyEventLog,
    AppendFailedError,
    LogClosedError,
    RecordTooLargeError,
    open_event_log,
)
from app.metrics import IngestMetrics
from app.pipeline import Pipeline
from app.observability import (
    RequestContextMiddleware,
    access_logger,
    bind_tenant,
    configure_logging,
    current_context,
)
from app.query import QueryService
from app.query.dashboard import DASHBOARD_HTML
from app.ratelimit import RateDecision, RateLimiter
from app.security import ApiKeyStore
from app.tenants import Tenant
from app.timeseries import InvalidQueryError, TimeSeriesStore

VERSION = "0.7.0"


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
    timeseries_store: TimeSeriesStore | None = None,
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

    logger = configure_logging(settings)
    key_store = ApiKeyStore(settings.entries)
    limiter = RateLimiter()
    log = event_log if event_log is not None else open_event_log(settings)
    gate = AdmissionGate(
        max_inflight=settings.ingest_max_inflight,
        max_queue=settings.ingest_max_queue,
        queue_wait_seconds=settings.ingest_queue_wait_ms / 1000.0,
    )
    metrics = IngestMetrics()
    # Day 12: the query layer reads the Day 11 store. Tests may
    # inject a pre-seeded store. Day 13: the pipeline feeds that
    # store from ingest and replays the durable log at startup,
    # so the dashboard charts acknowledged events, including
    # after a restart (see docs/pipeline.md).
    ts_store = (
        timeseries_store
        if timeseries_store is not None
        else TimeSeriesStore()
    )
    query_service = QueryService(ts_store)
    pipeline = Pipeline(
        ts_store,
        window_ms=settings.aggregation_window_ms,
        allowed_lateness_ms=settings.allowed_lateness_ms,
    )
    pipeline.replay(log)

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
    app.state.admission_gate = gate
    app.state.metrics = metrics
    app.state.timeseries_store = ts_store
    app.state.query_service = query_service
    app.state.pipeline = pipeline

    # Outermost layer: correlation ids must exist before anything
    # can fail, and the access log must see the final status —
    # including errors raised by routing itself (404s).
    app.add_middleware(
        RequestContextMiddleware, logger=access_logger()
    )

    def _request_id() -> str | None:
        context = current_context()
        return context.request_id if context is not None else None

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(
        _request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        # Same body shape clients already parse ({"detail": ...}),
        # plus request_id as a sibling: a client quoting it in a
        # bug report lands us on the exact log lines. Adding a
        # field is backwards compatible; renaming detail would not
        # be, so detail stays exactly as FastAPI shaped it.
        return JSONResponse(
            {"detail": exc.detail, "request_id": _request_id()},
            status_code=exc.status_code,
            headers=getattr(exc, "headers", None),
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        # FastAPI's default body echoes the submitted input back in
        # each error. Event payloads are tenant data — a tag value
        # can be a secret someone pasted by mistake — so report
        # field and rule only, the same rule batch item errors
        # already follow (Day 4). "detail" stays a list of
        # {loc, msg, type} so existing parsers keep working.
        detail = [
            {
                "loc": list(err["loc"]),
                "msg": err["msg"],
                "type": err["type"],
            }
            for err in exc.errors()
        ]
        return JSONResponse(
            {"detail": detail, "request_id": _request_id()},
            status_code=422,
        )

    # One startup line stating the posture out loud, like
    # /healthz: auth on/off, durable or memory, log format. The
    # first thing to check in a fresh deployment's logs.
    logger.info(
        "service_started",
        extra={
            "event": "service_started",
            "version": VERSION,
            "auth_enabled": settings.auth_enabled,
            "event_log_mode": log.stats().mode,
            "event_log_durable": log.stats().durable,
            "log_level": settings.log_level,
            "log_format": settings.log_format,
        },
    )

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
        # From here on, log lines for this request carry the
        # authenticated tenant — never a tenant_id from a payload,
        # which is caller-controlled (see observability.context).
        bind_tenant(tenant.id)
        return tenant

    def spend_quota(
        tenant: Tenant | None, response: Response, cost: int = 1
    ) -> None:
        """Charge ``cost`` tokens against the tenant's token bucket.

        Single events cost 1; a batch costs one token per item,
        charged atomically before anything is stored (Day 4), so
        batching cannot be used to multiply a tenant's allowance.

        Sets X-RateLimit-* on the response either way so clients can
        pace themselves before they hit the wall; on exhaustion,
        raises 429 with Retry-After.
        """
        if tenant is None:  # developer mode: no limiting
            return
        decision: RateDecision = limiter.acquire(tenant, cost=cost)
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

    def acquire_gate():
        """Take a write slot or fail fast with backpressure.

        503 (not 429): the tenant is within its allowance, *we* are
        saturated — the same status family as a storage failure,
        and retrying with the same idempotency keys is safe either
        way. Retry-After is a floor for client backoff, not a
        promise the slot will be free by then.
        """
        lease = gate.acquire()
        if lease is None:
            metrics.record_saturated()
            raise HTTPException(
                503,
                "ingest saturated; retry with backoff",
                headers={"Retry-After": "1"},
            )
        return lease

    @app.get("/healthz")
    def healthz() -> dict:
        # Public on purpose: load balancers and uptime checks do not
        # hold tenant keys. auth_enabled is reported so a deployment
        # that forgot its keys is obvious, not silently open.
        stats = log.stats()
        gate_stats = gate.stats()
        counters = metrics.snapshot()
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
            # Backpressure posture, out loud like the rest: the
            # configured bounds, current occupancy, and whether
            # saturation/storage errors have actually fired. A
            # rising saturated_total is the signal to scale out or
            # revisit limits with Day 5 load numbers — not before.
            "ingest": {
                "batch_max_events": settings.batch_max_events,
                "batch_max_bytes": settings.batch_max_bytes,
                "max_inflight": gate_stats.max_inflight,
                "max_queue": gate_stats.max_queue,
                "inflight": gate_stats.inflight,
                "queued": gate_stats.queued,
                "admitted_total": gate_stats.admitted_total,
                "saturated_total": counters.saturated_total,
                "events_accepted_total":
                    counters.events_accepted_total,
                "events_duplicate_total":
                    counters.events_duplicate_total,
                "events_rejected_total":
                    counters.events_rejected_total,
                "batches_total": counters.batches_total,
                "batch_items_total": counters.batch_items_total,
                "storage_errors_total":
                    counters.storage_errors_total,
            },
            # Query-store posture, out loud like the rest: the
            # store is in-memory (Day 11) and starts empty, so
            # points: 0 after a restart is expected, not data
            # loss nobody mentioned. Counts only — series names
            # are tenant data and /healthz is public.
            "timeseries": {
                "mode": "memory",
                "durable": False,
                "series": ts_store.stats().series,
                "points": ts_store.stats().points,
                "conflicts_total": ts_store.stats().conflicts,
            },
            # Pipeline posture (Day 13): counts only, like the
            # store above — a stalled watermark or a rising late
            # count is the operator signal, series names are not.
            "pipeline": {
                "window_ms": pipeline.stats().window_ms,
                "allowed_lateness_ms":
                    pipeline.stats().allowed_lateness_ms,
                "watermark_ms": pipeline.stats().watermark_ms,
                "fed_total": pipeline.stats().fed_total,
                "late_total": pipeline.stats().late_total,
                "emitted_total": pipeline.stats().emitted_total,
                "replayed_total": pipeline.stats().replayed_total,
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
        with acquire_gate():
            spend_quota(tenant, response)
            try:
                result = log.append(event.model_dump(mode="json"))
            except RecordTooLargeError:
                metrics.record_rejected()
                raise HTTPException(
                    413, "event exceeds maximum stored size"
                ) from None
            except (AppendFailedError, LogClosedError):
                metrics.record_storage_error()
                # Not stored, not acknowledged: 503 tells the
                # client to retry with the same idempotency key,
                # which is safe whether or not a partial write
                # reached disk (recovery truncates torn tails;
                # dedupe covers the rest).
                raise HTTPException(
                    503, "event log unavailable; retry"
                ) from None
        if not result.duplicate:
            pipeline.feed(event.model_dump(mode="json"))
        metrics.record_accepted(duplicate=result.duplicate)
        return {
            "accepted": True,
            "duplicate": result.duplicate,
            "offset": result.offset,
        }


    def validate_batch_item(raw, tenant: Tenant | None) -> dict:
        """Validate one batch item exactly as the single-event
        endpoint would, converting failures to per-item rejects.

        Error messages name the field and rule but never echo the
        submitted value: batch payloads are tenant data, and a
        result list that mirrors them back into client logs is a
        leak waiting for a tag value that turns out to be a secret.
        """
        if not isinstance(raw, dict):
            raise ItemRejected(
                "validation", "event must be a JSON object"
            )
        try:
            event = TelemetryEvent(**raw)
        except ValidationError as exc:
            problems = "; ".join(
                f"{'.'.join(str(part) for part in err['loc'])}: "
                f"{err['msg']}"
                for err in exc.errors()
            )
            raise ItemRejected("validation", problems) from None
        if tenant is not None and event.tenant_id != tenant.id:
            raise ItemRejected(
                "tenant_mismatch",
                "event tenant_id does not match API key tenant",
            )
        return event.model_dump(mode="json")

    def process_batch(items: list, tenant: Tenant | None):
        """Gate, charge quota, then append item by item.

        Runs in a worker thread (the gate may wait, appends fsync),
        never on the event loop. Returns (status, body, headers);
        saturation and quota failures raise HTTPException, which
        propagates through the threadpool unchanged.
        """
        with acquire_gate():
            quota_response = Response()
            # One token per item, all-or-nothing, before storing
            # anything: batching must not multiply a tenant's
            # allowance, and a batch the limiter rejects stores
            # nothing, so the client can split and retry cleanly.
            # Charged for rejected items too — the work of
            # validating them was requested and done.
            spend_quota(tenant, quota_response, cost=len(items))
            metrics.record_batch(len(items))
            def append_and_feed(event_dict):
                result = log.append(event_dict)
                if not result.duplicate:
                    pipeline.feed(event_dict)
                return result

            outcome = BatchProcessor(
                validate=lambda raw: validate_batch_item(raw, tenant),
                append=append_and_feed,
            ).process(items)
        for _ in range(outcome.accepted):
            metrics.record_accepted(duplicate=False)
        for _ in range(outcome.duplicates):
            metrics.record_accepted(duplicate=True)
        if outcome.rejected:
            metrics.record_rejected(outcome.rejected)
        if outcome.errors:
            metrics.record_storage_error()
        status = http_status_for(outcome)
        # quota_response is an empty Response used only as a header
        # carrier; it carries content-length: 0, which must not leak
        # into the JSON response or real HTTP framing truncates the
        # summary body (found by Shivam Gupta, issue #2).
        headers = {
            name: value
            for name, value in quota_response.headers.items()
            if name.lower() not in ("content-length", "content-type")
        }
        if status == 503:
            headers["Retry-After"] = "1"
        body = {
            "summary": outcome.summary(),
            "results": [r.as_dict() for r in outcome.results],
        }
        return status, body, headers

    @app.post("/v1/events/batch")
    async def ingest_batch(
        request: Request,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> JSONResponse:
        """Accept a batch of events with per-item results.

        Envelope: ``{"events": [...]}``, at most
        ``batch_max_events`` items and ``batch_max_bytes`` of raw
        body (413 beyond either; 422 for a malformed envelope or
        an empty batch). The batch is not a transaction — see
        app.batching / ADR-0004: 202 when anything was stored or
        deduped, 422 when every item was rejected, 503 when
        storage failed before anything was stored, 429 when the
        tenant cannot pay one quota token per item, and 503 +
        Retry-After when the admission gate is saturated.
        """
        raw_body = await request.body()
        if len(raw_body) > settings.batch_max_bytes:
            raise HTTPException(
                413,
                f"batch body exceeds {settings.batch_max_bytes} bytes",
            )
        try:
            payload = json.loads(raw_body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise HTTPException(
                422, "batch body must be a JSON object"
            ) from None
        if not isinstance(payload, dict) or set(payload) != {"events"}:
            raise HTTPException(
                422, 'batch body must be {"events": [...]}'
            )
        items = payload["events"]
        if not isinstance(items, list):
            raise HTTPException(422, '"events" must be a list')
        if not items:
            raise HTTPException(422, "batch must contain at least one event")
        if len(items) > settings.batch_max_events:
            raise HTTPException(
                413,
                f"batch exceeds {settings.batch_max_events} events; "
                "split it",
            )
        status, body, headers = await run_in_threadpool(
            process_batch, items, tenant
        )
        return JSONResponse(body, status_code=status, headers=headers)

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


    def resolve_query_tenant(
        tenant: Tenant | None, tenant_id: str | None
    ) -> str:
        """Whose series may this caller read?

        With auth on, the API key decides and a ``tenant_id``
        parameter naming anyone else is a 403 — the same rule as
        writing as another tenant. In developer mode (no keys)
        the parameter is required, because a query with no tenant
        would be the cross-tenant read the store refuses to have.
        """
        if tenant is not None:
            if tenant_id is not None and tenant_id != tenant.id:
                raise HTTPException(
                    403,
                    "tenant_id does not match API key tenant",
                )
            return tenant.id
        if not tenant_id:
            raise HTTPException(
                422,
                "tenant_id is required in developer mode "
                "(no API keys configured)",
            )
        return tenant_id

    @app.get("/v1/metrics/series")
    def metrics_series(
        response: Response,
        tenant_id: str | None = None,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> dict:
        """Series discovery for dashboards: what this tenant
        actually has stored, with bounds. Unknown/empty tenants
        get an empty list, never a 404 that probes existence."""
        resolved = resolve_query_tenant(tenant, tenant_id)
        spend_quota(tenant, response)
        try:
            series = query_service.list_series(resolved)
        except InvalidQueryError as exc:
            raise HTTPException(422, str(exc)) from None
        return {
            "tenant_id": resolved,
            "series": [
                {
                    "source": s.source,
                    "metric": s.metric,
                    "points": s.points,
                    "first_start_ms": s.first_start_ms,
                    "last_end_ms": s.last_end_ms,
                }
                for s in series
            ],
        }

    @app.get("/v1/metrics/query")
    def metrics_query(
        response: Response,
        metric: str,
        start_ms: int,
        end_ms: int,
        source: str | None = None,
        step_ms: int | None = None,
        tenant_id: str | None = None,
        tenant: Tenant | None = Depends(require_tenant),
    ) -> dict:
        """Bounded range query over window aggregates.

        Half-open ``[start_ms, end_ms)`` on window start; gaps
        absent, never zero-filled. ``step_ms`` downsamples into
        epoch-aligned buckets with count-weighted means. At most
        ``max_points`` points return; ``truncated`` and
        ``total_points`` say when the cap bit, so a short chart
        never masquerades as ended data.
        """
        resolved = resolve_query_tenant(tenant, tenant_id)
        spend_quota(tenant, response)
        try:
            result = query_service.query(
                resolved, metric, start_ms, end_ms,
                source=source, step_ms=step_ms,
            )
        except InvalidQueryError as exc:
            raise HTTPException(422, str(exc)) from None
        return {
            "tenant_id": result.tenant_id,
            "metric": result.metric,
            "start_ms": result.start_ms,
            "end_ms": result.end_ms,
            "step_ms": result.step_ms,
            "points": [
                {
                    "source": p.source,
                    "start_ms": p.start_ms,
                    "end_ms": p.end_ms,
                    "windows": p.windows,
                    "count": p.count,
                    "total": p.total,
                    "minimum": p.minimum,
                    "maximum": p.maximum,
                    "mean": p.mean,
                }
                for p in result.points
            ],
            "total_points": result.total_points,
            "truncated": result.truncated,
            "max_points": query_service.max_points,
        }

    @app.get("/dashboard", response_class=HTMLResponse)
    def dashboard() -> HTMLResponse:
        """The live dashboard page. Public HTML, private data:
        the page itself holds nothing and every series/query
        call it makes needs the operator's tenant key (or dev
        mode). No external assets, so it works offline."""
        return HTMLResponse(
            DASHBOARD_HTML,
            headers={
                "Content-Security-Policy": (
                    "default-src 'none'; style-src 'unsafe-inline'; "
                    "script-src 'unsafe-inline'; connect-src 'self'; "
                    "base-uri 'none'; frame-ancestors 'none'"
                ),
                "X-Content-Type-Options": "nosniff",
                "Referrer-Policy": "no-referrer",
                "Cache-Control": "no-store",
            },
        )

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
