"""Keyed window aggregation with watermarks and allowed lateness.

The model, in one paragraph: events carry event time; each event is
assigned to one or more epoch-aligned windows for its
(tenant, source, metric) key and folded into count/sum/min/max
state. A *watermark* is the caller's assertion that event time has
progressed to a point — inputs are not expected to produce events
older than it, though they still can. A window finalises when the
watermark reaches ``window.end + allowed_lateness``; finalisation
emits the aggregate exactly once (in this process) and discards the
state. Events arriving for a finalised window go to a late-event
side output instead of mutating an emitted result. Duplicate event
ids are absorbed while retained, so at-least-once redelivery from
the Day 8 stream does not double-count.

What this is *not*: exactly-once. State is in-memory, so a restart
loses open windows, the watermark and the dedupe index together;
offset commits in the stream are not transactionally coupled to
window state; and an emitted aggregate handed to a downstream sink
can still be delivered twice if the caller crashes after emission
but before recording it. docs/aggregation.md lists the prerequisites
honestly instead of claiming the stronger guarantee early.
"""
from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from .errors import (
    InvalidEventError,
    InvalidWindowConfigError,
    WatermarkRegressionError,
)
from .types import (
    AddOutcome,
    AddResult,
    AggregationKey,
    AggregatorStats,
    LateEvent,
    MetricEvent,
    WindowAggregate,
)
from .windows import Window


@runtime_checkable
class WindowAssigner(Protocol):
    """What the aggregator needs from a window assigner.

    ``size_ms`` is the maximum span of any assigned window; the
    aggregator uses it to bound dedupe retention (an event at time
    ``t`` can only belong to windows ending by ``t + size_ms``).
    """

    @property
    def size_ms(self) -> int: ...

    def assign(self, event_time_ms: int) -> tuple[Window, ...]: ...


@dataclass
class _WindowState:
    """Mutable accumulation for one open (key, window) pair."""

    count: int = 0
    total: float = 0.0
    minimum: float = float("inf")
    maximum: float = float("-inf")

    def add(self, value: float) -> None:
        self.count += 1
        self.total += value
        if value < self.minimum:
            self.minimum = value
        if value > self.maximum:
            self.maximum = value

    def to_aggregate(self, key: AggregationKey, window: Window) -> WindowAggregate:
        return WindowAggregate(
            key=key,
            window=window,
            count=self.count,
            total=self.total,
            minimum=self.minimum,
            maximum=self.maximum,
        )


def _require_non_negative_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidWindowConfigError(
            f"{name} must be a non-negative int (milliseconds), got {value!r}"
        )
    return value


def _require_optional_positive_int(name: str, value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise InvalidWindowConfigError(
            f"{name} must be a positive int or None, got {value!r}"
        )
    return value


class KeyedWindowAggregator:
    """Thread-safe event-time aggregator over keyed windows.

    ``allowed_lateness_ms`` is how long a window stays open past its
    end, waiting for stragglers, before the watermark finalises it.
    It is a freshness/correctness dial: larger means later, more
    complete aggregates and more retained state.

    ``max_dedupe_entries`` bounds the duplicate-id index (``None`` =
    bounded only by watermark-driven purging). When the cap forces
    an id out early, a redelivery of that event can double-count;
    ``dedupe_evicted_total`` in the stats makes that visible rather
    than silent. ``max_late_events`` bounds the side-output buffer
    the same way, dropping the oldest entries and counting them in
    ``late_dropped_total``; drain it with ``drain_late_events``.

    State growth is the caller's responsibility in one specific way:
    if the watermark never advances, windows never finalise and
    state grows with distinct (key, window) pairs. That is the
    correct behaviour — finalising on wall-clock guesses is how
    aggregates silently lose data — but operators must alert on a
    stalled watermark, which ``stats()`` exposes.
    """

    def __init__(
        self,
        assigner: WindowAssigner,
        *,
        allowed_lateness_ms: int = 0,
        max_dedupe_entries: int | None = None,
        max_late_events: int | None = 10_000,
    ) -> None:
        if not isinstance(assigner, WindowAssigner) or not callable(
            getattr(assigner, "assign", None)
        ):
            raise InvalidWindowConfigError(
                f"assigner must provide size_ms and assign(), got {assigner!r}"
            )
        size_ms = assigner.size_ms
        if isinstance(size_ms, bool) or not isinstance(size_ms, int) or size_ms <= 0:
            raise InvalidWindowConfigError(
                f"assigner.size_ms must be a positive int, got {size_ms!r}"
            )
        self._assigner = assigner
        self._allowed_lateness_ms = _require_non_negative_int(
            "allowed_lateness_ms", allowed_lateness_ms
        )
        self._max_dedupe_entries = _require_optional_positive_int(
            "max_dedupe_entries", max_dedupe_entries
        )
        self._max_late_events = _require_optional_positive_int(
            "max_late_events", max_late_events
        )

        # One lock for everything: add/advance/stats must observe a
        # consistent cut, and emission-exactly-once is just "pop the
        # state under the lock, whoever pops it emits it".
        self._lock = threading.Lock()
        self._windows: dict[tuple[AggregationKey, Window], _WindowState] = {}
        # (tenant_id, event_id) -> event_time_ms, insertion-ordered so
        # cap eviction forgets the oldest ids first.
        self._seen_ids: dict[tuple[str, str], int] = {}
        self._late: deque[LateEvent] = deque()
        self._watermark_ms: int | None = None
        self._accepted_total = 0
        self._duplicate_total = 0
        self._late_total = 0
        self._late_windows_total = 0
        self._emitted_total = 0
        self._dedupe_evicted_total = 0
        self._late_dropped_total = 0

    # -- introspection -------------------------------------------------

    @property
    def watermark_ms(self) -> int | None:
        with self._lock:
            return self._watermark_ms

    @property
    def allowed_lateness_ms(self) -> int:
        return self._allowed_lateness_ms

    def stats(self) -> AggregatorStats:
        with self._lock:
            return AggregatorStats(
                watermark_ms=self._watermark_ms,
                open_windows=len(self._windows),
                accepted_total=self._accepted_total,
                duplicate_total=self._duplicate_total,
                late_total=self._late_total,
                late_windows_total=self._late_windows_total,
                emitted_total=self._emitted_total,
                dedupe_entries=len(self._seen_ids),
                dedupe_evicted_total=self._dedupe_evicted_total,
                late_buffered=len(self._late),
                late_dropped_total=self._late_dropped_total,
            )

    def current_aggregate(
        self, key: AggregationKey, window: Window
    ) -> WindowAggregate | None:
        """The partial aggregate for an open window, or ``None``.

        For live dashboards that want "so far" numbers. This is not
        a final result: more events (including late-but-allowed
        ones) can still change it until finalisation emits it.
        """
        with self._lock:
            state = self._windows.get((key, window))
            if state is None:
                return None
            return state.to_aggregate(key, window)

    # -- ingestion -----------------------------------------------------

    def add(self, event: MetricEvent) -> AddResult:
        """Fold one event into its windows, or explain why not.

        Order of checks is deliberate. Dedupe first: a redelivery of
        an already-counted event is a duplicate even if its window
        has since finalised, because "we already counted this" is
        the more useful truth. Lateness second, per window: with
        hopping windows an event can be on time for one window and
        late for another, and it is folded into the open ones while
        the missed ones are reported on the side output.
        """
        if not isinstance(event, MetricEvent):
            raise InvalidEventError(
                f"event must be a MetricEvent, got {type(event).__name__}"
            )
        with self._lock:
            dedupe_key = (event.tenant_id, event.event_id)
            if dedupe_key in self._seen_ids:
                self._duplicate_total += 1
                return AddResult(AddOutcome.DUPLICATE)

            key = event.key
            windows = self._assigner.assign(event.event_time_ms)
            accepted = 0
            missed: list[Window] = []
            for window in windows:
                if self._is_finalised(window):
                    missed.append(window)
                    continue
                state = self._windows.get((key, window))
                if state is None:
                    state = _WindowState()
                    self._windows[(key, window)] = state
                state.add(event.value)
                accepted += 1

            # Remember the id even if the event was fully late: a
            # redelivery is then a duplicate, not a second late
            # entry, until retention expires.
            self._remember_id(dedupe_key, event.event_time_ms)

            if missed:
                self._late_total += 1
                self._late_windows_total += len(missed)
                self._buffer_late(
                    LateEvent(
                        event=event,
                        missed_windows=tuple(missed),
                        # _is_finalised is only true once a watermark
                        # exists, so this is never None here.
                        watermark_ms=self._watermark_ms,  # type: ignore[arg-type]
                    )
                )
            if accepted:
                self._accepted_total += 1

            if accepted and missed:
                outcome = AddOutcome.PARTIALLY_LATE
            elif missed:
                outcome = AddOutcome.LATE
            else:
                outcome = AddOutcome.ACCEPTED
            return AddResult(outcome, windows_accepted=accepted,
                             windows_late=len(missed))

    # -- watermark / finalisation --------------------------------------

    def advance_watermark(self, watermark_ms: int) -> tuple[WindowAggregate, ...]:
        """Advance event time and emit every window it finalises.

        A window finalises when ``watermark >= window.end +
        allowed_lateness``. Emission order is deterministic —
        (window end, window start, key) — so two runs over the same
        input produce byte-identical output sequences, and a
        downstream sink keyed by (key, window) can dedupe safely.

        Advancing to the current watermark is a no-op returning
        ``()``; moving backwards raises ``WatermarkRegressionError``.
        To drain at end of input, advance to a value past the last
        window end plus lateness; later events are then late, which
        is the honest answer for data arriving after close.
        """
        if isinstance(watermark_ms, bool) or not isinstance(watermark_ms, int) \
                or watermark_ms < 0:
            raise InvalidWindowConfigError(
                f"watermark_ms must be a non-negative int (epoch ms), "
                f"got {watermark_ms!r}"
            )
        with self._lock:
            if self._watermark_ms is not None:
                if watermark_ms < self._watermark_ms:
                    raise WatermarkRegressionError(
                        self._watermark_ms, watermark_ms
                    )
                if watermark_ms == self._watermark_ms:
                    return ()
            self._watermark_ms = watermark_ms

            ready = [
                (key, window)
                for (key, window) in self._windows
                if window.end_ms + self._allowed_lateness_ms <= watermark_ms
            ]
            ready.sort(key=lambda item: (item[1].end_ms, item[1].start_ms, item[0]))
            emitted: list[WindowAggregate] = []
            for key, window in ready:
                # Pop before emitting: whoever holds the state emits
                # it, and no second advance can find it again. That
                # is the whole exactly-once-per-window mechanism,
                # and it only holds inside this process.
                state = self._windows.pop((key, window))
                emitted.append(state.to_aggregate(key, window))
            self._emitted_total += len(emitted)
            self._purge_dedupe_ids(watermark_ms)
            return tuple(emitted)

    def drain_late_events(self) -> tuple[LateEvent, ...]:
        """Return and clear the late-event side output, oldest first."""
        with self._lock:
            drained = tuple(self._late)
            self._late.clear()
            return drained

    # -- internals (lock held by caller) --------------------------------

    def _is_finalised(self, window: Window) -> bool:
        # Finalisation is purely a function of the monotonic
        # watermark, so no set of emitted windows needs retaining:
        # if the watermark has passed a window's deadline, that
        # window either was emitted or never had events, and either
        # way new data for it is late.
        return (
            self._watermark_ms is not None
            and window.end_ms + self._allowed_lateness_ms <= self._watermark_ms
        )

    def _remember_id(self, dedupe_key: tuple[str, str], event_time_ms: int) -> None:
        self._seen_ids[dedupe_key] = event_time_ms
        if self._max_dedupe_entries is not None:
            while len(self._seen_ids) > self._max_dedupe_entries:
                oldest = next(iter(self._seen_ids))
                del self._seen_ids[oldest]
                self._dedupe_evicted_total += 1

    def _purge_dedupe_ids(self, watermark_ms: int) -> None:
        # An id can be forgotten once every window its event could
        # belong to is finalised: the latest such window ends by
        # event_time + size, so past event_time + size + lateness a
        # redelivery is late-dropped anyway and cannot double-count.
        # The observable change is classification (duplicate -> late),
        # never the aggregates. That bound is the retention limit.
        horizon = self._assigner.size_ms + self._allowed_lateness_ms
        expired = [
            key for key, ts in self._seen_ids.items()
            if ts + horizon <= watermark_ms
        ]
        for key in expired:
            del self._seen_ids[key]

    def _buffer_late(self, late: LateEvent) -> None:
        self._late.append(late)
        if self._max_late_events is not None:
            while len(self._late) > self._max_late_events:
                self._late.popleft()
                self._late_dropped_total += 1
