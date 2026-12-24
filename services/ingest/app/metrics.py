"""In-process ingest counters, exposed on /healthz (Day 4).

Deliberately small: a fixed set of monotonically increasing
counters behind one lock, snapshotted for /healthz. This is not a
metrics system — Day 6 brings structured logging/tracing and Week 4
SLO dashboards; when a real exporter (Prometheus/OTLP) lands, these
counter names are the ones to keep so dashboards do not churn.

Counters reset on restart. That is fine for what they are for here:
telling, at a glance, whether backpressure is firing, whether
batches are partially failing, and whether storage errors are
happening — rates over a scrape interval, not billing totals.
Durable truth (how many events are stored) lives in the event log
stats, not here.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass


@dataclass(frozen=True)
class IngestMetricsSnapshot:
    events_accepted_total: int  # stored, first time (not duplicates)
    events_duplicate_total: int  # idempotent retries acknowledged
    events_rejected_total: int  # per-item validation/tenant/size rejects
    batches_total: int  # batch requests that reached processing
    batch_items_total: int  # items across those batches
    saturated_total: int  # writes turned away by the admission gate
    storage_errors_total: int  # append failures (503 semantics)


class IngestMetrics:
    """Thread-safe counters. One lock, no labels: per-tenant labels
    would make cardinality a function of the tenant count, which is
    exactly the trap Day 6 instrumentation must avoid by design."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events_accepted = 0
        self._events_duplicate = 0
        self._events_rejected = 0
        self._batches = 0
        self._batch_items = 0
        self._saturated = 0
        self._storage_errors = 0

    def record_accepted(self, *, duplicate: bool) -> None:
        with self._lock:
            if duplicate:
                self._events_duplicate += 1
            else:
                self._events_accepted += 1

    def record_rejected(self, count: int = 1) -> None:
        with self._lock:
            self._events_rejected += count

    def record_batch(self, items: int) -> None:
        with self._lock:
            self._batches += 1
            self._batch_items += items

    def record_saturated(self) -> None:
        with self._lock:
            self._saturated += 1

    def record_storage_error(self) -> None:
        with self._lock:
            self._storage_errors += 1

    def snapshot(self) -> IngestMetricsSnapshot:
        with self._lock:
            return IngestMetricsSnapshot(
                events_accepted_total=self._events_accepted,
                events_duplicate_total=self._events_duplicate,
                events_rejected_total=self._events_rejected,
                batches_total=self._batches,
                batch_items_total=self._batch_items,
                saturated_total=self._saturated,
                storage_errors_total=self._storage_errors,
            )
