"""Ingest -> aggregation -> time-series pipeline (Day 13).

Days 9/11/12 built the pieces and left them unwired: the query API
and dashboard read a store nothing fed, so a fresh process honestly
charted nothing. This module is the wiring, with the contract
stated plainly:

- Every *stored* metric event (kind="metric" with a finite numeric
  value) is folded into the Day 9 keyed aggregator under
  (tenant, device as source, event name as metric), keyed by the
  event's idempotency key — a redelivery the event log deduped
  never reaches here, and one that does is absorbed by the
  aggregator's own dedupe.
- The watermark trails the newest event time seen by the allowed
  lateness: ``watermark = max_ts_seen - allowed_lateness``. A
  window finalises (and lands in the Day 11 store, where the
  Day 12 query API and dashboard read it) once event time has
  moved a full lateness budget past its end. Events arriving
  after their window finalised go to the aggregator's late side
  output and are counted here, never silently merged.
- On startup the pipeline replays the durable event log from
  offset 0, so a restart rebuilds the store from acknowledged
  events instead of charting an empty dashboard until new data
  arrives. Replay is at-least-once safe: idempotency keys dedupe
  in the aggregator and (key, window) identity dedupes in the
  store.

Honest limits, unchanged from Days 9-12: aggregator and store
state are in-memory. A restart loses open (unfinalised) windows
until replay rebuilds them — replay does rebuild them, because
the log is the source of truth — but there is still no durable
aggregator state, no transactional offset coupling, and therefore
no exactly-once claim. One process: two replicas would each
aggregate the full stream. See docs/pipeline.md and ADR-0012.
"""
from __future__ import annotations

import math
import threading
from dataclasses import dataclass

from app.aggregation import (
    KeyedWindowAggregator,
    MetricEvent,
    TumblingWindows,
)
from app.timeseries import ConflictingPointError, TimeSeriesStore


@dataclass(frozen=True)
class PipelineStats:
    fed_total: int          # metric events offered
    accepted_total: int     # folded into at least one window
    duplicate_total: int    # absorbed by idempotency-key dedupe
    late_total: int         # arrived after their window finalised
    skipped_total: int      # non-metric / valueless events
    emitted_total: int      # windows finalised into the store
    conflict_total: int     # store refused a conflicting point
    replayed_total: int     # events fed from the log at startup
    watermark_ms: int | None
    window_ms: int
    allowed_lateness_ms: int


class Pipeline:
    """Thread-safe wiring from stored events to the query store."""

    def __init__(
        self,
        store: TimeSeriesStore,
        *,
        window_ms: int = 60_000,
        allowed_lateness_ms: int = 30_000,
    ) -> None:
        if isinstance(window_ms, bool) or not isinstance(window_ms, int) \
                or window_ms <= 0:
            raise ValueError(
                f"window_ms must be a positive int, got {window_ms!r}")
        if isinstance(allowed_lateness_ms, bool) \
                or not isinstance(allowed_lateness_ms, int) \
                or allowed_lateness_ms < 0:
            raise ValueError(
                "allowed_lateness_ms must be a non-negative int, "
                f"got {allowed_lateness_ms!r}")
        self._store = store
        self._window_ms = window_ms
        self._allowed_lateness_ms = allowed_lateness_ms
        self._aggregator = KeyedWindowAggregator(
            TumblingWindows(window_ms),
            allowed_lateness_ms=0,
        )
        # The lateness budget lives in the watermark lag (below),
        # not in the aggregator, so finalisation is exactly
        # "event time moved lateness past the window end".
        self._lock = threading.Lock()
        self._max_ts_seen: int | None = None
        self._fed = self._accepted = self._duplicates = 0
        self._late = self._skipped = self._emitted = 0
        self._conflicts = self._replayed = 0

    @property
    def store(self) -> TimeSeriesStore:
        return self._store

    def feed(self, event: dict) -> None:
        """Fold one stored event dict into the pipeline.

        Never raises for tenant data: a malformed or non-metric
        event is counted as skipped. The event was already
        validated and durably stored by ingest; the pipeline is a
        downstream consumer and must not fail the write path.
        """
        metric = self._to_metric_event(event)
        with self._lock:
            if metric is None:
                self._skipped += 1
                return
            self._fed += 1
            result = self._aggregator.add(metric)
            outcome = result.outcome.value
            if outcome == "duplicate":
                self._duplicates += 1
            elif outcome in ("late", "partially_late"):
                self._late += 1
                if result.windows_accepted:
                    self._accepted += 1
            else:
                self._accepted += 1
            if self._max_ts_seen is None \
                    or metric.event_time_ms > self._max_ts_seen:
                self._max_ts_seen = metric.event_time_ms
                self._advance_locked()

    def replay(self, event_log, *, page_size: int = 1000) -> int:
        """Rebuild from the durable log; returns events fed.

        Pages through ``event_log.replay`` from offset 0. Safe to
        run over a store that already has points (identity dedupe
        in the store, key dedupe in the aggregator).
        """
        offset = 0
        fed = 0
        while True:
            records = event_log.replay(from_offset=offset,
                                       limit=page_size)
            if not records:
                break
            for record in records:
                self.feed(record.event)
                fed += 1
            offset = records[-1].offset + 1
            if len(records) < page_size:
                break
        with self._lock:
            self._replayed += fed
        return fed

    def stats(self) -> PipelineStats:
        with self._lock:
            return PipelineStats(
                fed_total=self._fed,
                accepted_total=self._accepted,
                duplicate_total=self._duplicates,
                late_total=self._late,
                skipped_total=self._skipped,
                emitted_total=self._emitted,
                conflict_total=self._conflicts,
                replayed_total=self._replayed,
                watermark_ms=self._aggregator.watermark_ms,
                window_ms=self._window_ms,
                allowed_lateness_ms=self._allowed_lateness_ms,
            )

    # -- internals -----------------------------------------------------

    def _advance_locked(self) -> None:
        assert self._max_ts_seen is not None
        watermark = self._max_ts_seen - self._allowed_lateness_ms
        if watermark < 0:
            return
        current = self._aggregator.watermark_ms
        if current is not None and watermark <= current:
            return
        for aggregate in self._aggregator.advance_watermark(watermark):
            try:
                self._store.append(aggregate)
                self._emitted += 1
            except ConflictingPointError:
                # Same (key, window) with different values: only
                # possible if the store was seeded externally.
                # Count it; never overwrite what alerts read.
                self._conflicts += 1

    @staticmethod
    def _to_metric_event(event: dict) -> MetricEvent | None:
        if not isinstance(event, dict) or event.get("kind") != "metric":
            return None
        value = event.get("value")
        if isinstance(value, bool) or not isinstance(value, (int, float)) \
                or not math.isfinite(value):
            return None
        try:
            return MetricEvent(
                event_id=str(event["idempotency_key"]),
                tenant_id=str(event["tenant_id"]),
                source=str(event["device_id"]),
                metric=str(event["name"]),
                value=float(value),
                event_time_ms=int(event["ts_ms"]),
            )
        except (KeyError, TypeError, ValueError):
            return None
