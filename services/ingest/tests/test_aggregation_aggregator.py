"""Keyed window aggregator: watermarks, lateness, dedupe, honesty."""
import math
import threading

import pytest

from app.aggregation import (
    AddOutcome,
    AggregationKey,
    HoppingWindows,
    KeyedWindowAggregator,
    MetricEvent,
    TumblingWindows,
    Window,
)
from app.aggregation.errors import (
    InvalidEventError,
    InvalidWindowConfigError,
    WatermarkRegressionError,
)

KEY = AggregationKey("tenant-a", "cell-site-42", "rsrp_dbm")


def ev(event_id, ts, value=1.0, tenant="tenant-a", source="cell-site-42",
       metric="rsrp_dbm"):
    return MetricEvent(
        event_id=event_id, tenant_id=tenant, source=source,
        metric=metric, value=value, event_time_ms=ts,
    )


def minute_aggregator(**kwargs):
    return KeyedWindowAggregator(TumblingWindows(60_000), **kwargs)


# -- basic aggregation ---------------------------------------------------


def test_aggregates_count_sum_min_max_mean():
    agg = minute_aggregator()
    for i, value in enumerate([10.0, 20.0, -5.0, 20.0]):
        result = agg.add(ev(f"e{i}", 1_000 * i, value))
        assert result.outcome is AddOutcome.ACCEPTED
        assert result.windows_accepted == 1
    (emitted,) = agg.advance_watermark(60_000)
    assert emitted.key == KEY
    assert emitted.window == Window(0, 60_000)
    assert emitted.count == 4
    assert emitted.total == 45.0
    assert emitted.minimum == -5.0
    assert emitted.maximum == 20.0
    assert emitted.mean == 11.25


def test_keys_are_isolated_by_tenant_source_and_metric():
    agg = minute_aggregator()
    agg.add(ev("a", 0, 1.0))
    agg.add(ev("b", 0, 2.0, tenant="tenant-b"))
    agg.add(ev("c", 0, 4.0, source="cell-site-43"))
    agg.add(ev("d", 0, 8.0, metric="sinr_db"))
    emitted = agg.advance_watermark(60_000)
    assert len(emitted) == 4
    assert sorted(e.total for e in emitted) == [1.0, 2.0, 4.0, 8.0]
    assert all(e.count == 1 for e in emitted)


def test_out_of_order_events_within_open_window_are_fine():
    agg = minute_aggregator()
    agg.add(ev("late-ish", 50_000, 3.0))
    agg.add(ev("early", 5_000, 1.0))
    agg.add(ev("middle", 30_000, 2.0))
    (emitted,) = agg.advance_watermark(60_000)
    assert (emitted.count, emitted.total) == (3, 6.0)


def test_empty_windows_are_never_emitted():
    # No events in [60s, 120s) means no aggregate for it — the
    # aggregator does not invent zero rows. Downstream gap-filling
    # is a presentation choice, not fabricated data.
    agg = minute_aggregator()
    agg.add(ev("a", 0, 1.0))
    agg.add(ev("b", 180_000, 2.0))
    emitted = agg.advance_watermark(1_000_000)
    assert [e.window for e in emitted] == [Window(0, 60_000), Window(180_000, 240_000)]


def test_current_aggregate_is_partial_until_finalised():
    agg = minute_aggregator()
    assert agg.current_aggregate(KEY, Window(0, 60_000)) is None
    agg.add(ev("a", 0, 2.0))
    partial = agg.current_aggregate(KEY, Window(0, 60_000))
    assert partial is not None and partial.count == 1
    agg.add(ev("b", 1_000, 4.0))
    assert agg.current_aggregate(KEY, Window(0, 60_000)).count == 2
    agg.advance_watermark(60_000)
    assert agg.current_aggregate(KEY, Window(0, 60_000)) is None


def test_hopping_windows_fan_out_and_finalise_independently():
    agg = KeyedWindowAggregator(HoppingWindows(120_000, 60_000))
    result = agg.add(ev("a", 90_000, 5.0))
    assert result.windows_accepted == 2  # [0,120s) and [60s,180s)
    first = agg.advance_watermark(120_000)
    assert [e.window for e in first] == [Window(0, 120_000)]
    second = agg.advance_watermark(180_000)
    assert [e.window for e in second] == [Window(60_000, 180_000)]
    assert first[0].total == second[0].total == 5.0


# -- watermark semantics ---------------------------------------------------


def test_watermark_starts_unset_and_nothing_finalises():
    agg = minute_aggregator()
    agg.add(ev("a", 0, 1.0))
    assert agg.watermark_ms is None
    assert agg.stats().open_windows == 1
    assert agg.stats().emitted_total == 0


def test_window_finalises_exactly_at_end_plus_lateness():
    agg = minute_aggregator(allowed_lateness_ms=10_000)
    agg.add(ev("a", 0, 1.0))
    assert agg.advance_watermark(69_999) == ()
    assert len(agg.advance_watermark(70_000)) == 1


def test_watermark_regression_is_rejected():
    agg = minute_aggregator()
    agg.advance_watermark(120_000)
    with pytest.raises(WatermarkRegressionError) as excinfo:
        agg.advance_watermark(119_999)
    assert excinfo.value.current_ms == 120_000
    assert excinfo.value.attempted_ms == 119_999
    assert agg.watermark_ms == 120_000  # unchanged by the attempt


def test_advancing_to_same_watermark_is_a_no_op():
    agg = minute_aggregator()
    agg.add(ev("a", 0, 1.0))
    assert len(agg.advance_watermark(60_000)) == 1
    assert agg.advance_watermark(60_000) == ()


@pytest.mark.parametrize("bad", [-1, True, 1.5, "60000", None])
def test_advance_watermark_rejects_bad_values(bad):
    with pytest.raises(InvalidWindowConfigError):
        minute_aggregator().advance_watermark(bad)


def test_emission_happens_exactly_once_per_window():
    agg = minute_aggregator()
    agg.add(ev("a", 0, 1.0))
    assert len(agg.advance_watermark(60_000)) == 1
    assert agg.advance_watermark(120_000) == ()
    assert agg.advance_watermark(10_000_000) == ()
    assert agg.stats().emitted_total == 1


def test_emission_order_is_deterministic():
    agg = minute_aggregator()
    # Insert in scrambled key/window order; emission must sort by
    # (window end, window start, key) regardless.
    agg.add(ev("1", 60_000, 1.0, source="z-source"))
    agg.add(ev("2", 0, 1.0, source="z-source"))
    agg.add(ev("3", 0, 1.0, source="a-source"))
    agg.add(ev("4", 60_000, 1.0, source="a-source"))
    emitted = agg.advance_watermark(120_000)
    assert [(e.window.start_ms, e.key.source) for e in emitted] == [
        (0, "a-source"), (0, "z-source"),
        (60_000, "a-source"), (60_000, "z-source"),
    ]


# -- allowed lateness and the late side output ------------------------------


def test_late_but_allowed_event_updates_the_window():
    agg = minute_aggregator(allowed_lateness_ms=30_000)
    agg.add(ev("a", 10_000, 1.0))
    agg.advance_watermark(75_000)  # past window end, within lateness
    result = agg.add(ev("b", 20_000, 2.0))  # event time in [0, 60s)
    assert result.outcome is AddOutcome.ACCEPTED
    (emitted,) = agg.advance_watermark(90_000)
    assert (emitted.count, emitted.total) == (2, 3.0)
    assert agg.drain_late_events() == ()


def test_event_after_finalisation_goes_to_side_output_not_the_aggregate():
    agg = minute_aggregator(allowed_lateness_ms=10_000)
    agg.add(ev("a", 10_000, 1.0))
    (emitted,) = agg.advance_watermark(70_000)
    result = agg.add(ev("b", 20_000, 100.0))
    assert result.outcome is AddOutcome.LATE
    assert result.windows_accepted == 0
    assert result.windows_late == 1
    # The emitted aggregate is immutable history.
    assert emitted.count == 1 and emitted.total == 1.0
    (late,) = agg.drain_late_events()
    assert late.event.event_id == "b"
    assert late.missed_windows == (Window(0, 60_000),)
    assert late.watermark_ms == 70_000
    assert agg.drain_late_events() == ()  # drained means drained


def test_event_for_never_seen_window_past_deadline_is_late():
    # No state ever existed for [0, 60s), but the watermark is past
    # its deadline: emitting a one-event aggregate now would break
    # the "final means final" contract downstream.
    agg = minute_aggregator()
    agg.advance_watermark(600_000)
    result = agg.add(ev("old", 5_000, 1.0))
    assert result.outcome is AddOutcome.LATE
    assert agg.stats().open_windows == 0


def test_partially_late_hopping_event_folds_into_open_windows_only():
    agg = KeyedWindowAggregator(
        HoppingWindows(120_000, 60_000), allowed_lateness_ms=0
    )
    agg.advance_watermark(120_000)  # finalises [0,120s) deadline
    result = agg.add(ev("a", 90_000, 5.0))  # in [0,120s) and [60s,180s)
    assert result.outcome is AddOutcome.PARTIALLY_LATE
    assert (result.windows_accepted, result.windows_late) == (1, 1)
    (late,) = agg.drain_late_events()
    assert late.missed_windows == (Window(0, 120_000),)
    (emitted,) = agg.advance_watermark(180_000)
    assert emitted.window == Window(60_000, 180_000)
    assert emitted.total == 5.0


def test_late_buffer_is_bounded_and_drops_are_counted():
    agg = minute_aggregator(max_late_events=2)
    agg.advance_watermark(600_000)
    for i in range(4):
        agg.add(ev(f"late-{i}", 1_000, 1.0))
    stats = agg.stats()
    assert stats.late_total == 4
    assert stats.late_buffered == 2
    assert stats.late_dropped_total == 2
    # Oldest dropped first; the most recent stay for diagnosis.
    assert [l.event.event_id for l in agg.drain_late_events()] == ["late-2", "late-3"]


# -- duplicate handling -----------------------------------------------------


def test_duplicate_event_id_does_not_double_count():
    agg = minute_aggregator()
    assert agg.add(ev("a", 0, 3.0)).outcome is AddOutcome.ACCEPTED
    duplicate = agg.add(ev("a", 0, 3.0))  # at-least-once redelivery
    assert duplicate.outcome is AddOutcome.DUPLICATE
    (emitted,) = agg.advance_watermark(60_000)
    assert (emitted.count, emitted.total) == (1, 3.0)
    assert agg.stats().duplicate_total == 1


def test_duplicate_id_with_different_value_first_wins():
    # Idempotency semantics, same as ingest: the id identifies the
    # event; a conflicting redelivery does not rewrite history.
    agg = minute_aggregator()
    agg.add(ev("a", 0, 3.0))
    assert agg.add(ev("a", 0, 999.0)).outcome is AddOutcome.DUPLICATE
    (emitted,) = agg.advance_watermark(60_000)
    assert emitted.total == 3.0


def test_duplicate_ids_are_scoped_per_tenant():
    agg = minute_aggregator()
    agg.add(ev("shared-id", 0, 1.0, tenant="tenant-a"))
    result = agg.add(ev("shared-id", 0, 2.0, tenant="tenant-b"))
    assert result.outcome is AddOutcome.ACCEPTED
    assert len(agg.advance_watermark(60_000)) == 2


def test_redelivery_after_finalisation_is_duplicate_not_late():
    # While the id is retained, "already counted" is the truthful
    # classification even though the window has closed.
    agg = minute_aggregator(allowed_lateness_ms=10_000)
    agg.add(ev("a", 50_000, 1.0))
    agg.advance_watermark(70_000)  # window finalised, id still retained
    assert agg.add(ev("a", 50_000, 1.0)).outcome is AddOutcome.DUPLICATE
    assert agg.drain_late_events() == ()


def test_dedupe_retention_expires_with_the_watermark():
    # Retention bound: ids are forgotten once the watermark passes
    # event_time + window size + lateness. After that a redelivery
    # is classified late — crucially it still cannot double-count,
    # because its windows are finalised by then.
    agg = minute_aggregator(allowed_lateness_ms=10_000)
    agg.add(ev("a", 50_000, 1.0))
    agg.advance_watermark(70_000)
    assert agg.stats().dedupe_entries == 1
    agg.advance_watermark(130_000)  # 50s + 60s size + 10s lateness
    assert agg.stats().dedupe_entries == 0
    assert agg.add(ev("a", 50_000, 1.0)).outcome is AddOutcome.LATE
    assert agg.stats().emitted_total == 1


def test_dedupe_cap_evicts_oldest_and_counts_it():
    agg = minute_aggregator(max_dedupe_entries=2)
    for i in range(3):
        agg.add(ev(f"e{i}", i * 1_000, 1.0))
    stats = agg.stats()
    assert stats.dedupe_entries == 2
    assert stats.dedupe_evicted_total == 1
    # The evicted id is forgotten: its redelivery counts again. That
    # is the documented price of the cap, visible in the counter.
    assert agg.add(ev("e0", 0, 1.0)).outcome is AddOutcome.ACCEPTED
    assert agg.add(ev("e2", 2_000, 1.0)).outcome is AddOutcome.DUPLICATE


def test_late_event_redelivery_is_duplicate_not_double_late():
    agg = minute_aggregator()
    agg.advance_watermark(600_000)
    assert agg.add(ev("old", 1_000, 1.0)).outcome is AddOutcome.LATE
    assert agg.add(ev("old", 1_000, 1.0)).outcome is AddOutcome.DUPLICATE
    assert agg.stats().late_total == 1


# -- validation ---------------------------------------------------------------


@pytest.mark.parametrize("bad_value", [math.nan, math.inf, -math.inf, True, "1.0", None])
def test_event_rejects_non_finite_and_non_numeric_values(bad_value):
    with pytest.raises(InvalidEventError):
        ev("a", 0, bad_value)


def test_event_accepts_int_values_as_floats():
    event = ev("a", 0, 7)
    assert event.value == 7.0
    assert isinstance(event.value, float)


@pytest.mark.parametrize("field", ["tenant_id", "source", "metric", "event_id"])
@pytest.mark.parametrize("bad", ["", "   ", None, 42])
def test_event_rejects_blank_key_parts(field, bad):
    kwargs = dict(event_id="a", tenant_id="t", source="s", metric="m",
                  value=1.0, event_time_ms=0)
    kwargs[field] = bad
    with pytest.raises(InvalidEventError):
        MetricEvent(**kwargs)


def test_event_rejects_oversized_key_parts():
    with pytest.raises(InvalidEventError):
        ev("a", 0, 1.0, tenant="x" * 65)
    with pytest.raises(InvalidEventError):
        ev("x" * 257, 0, 1.0)


@pytest.mark.parametrize("bad_ts", [-1, True, 1.5, "0"])
def test_event_rejects_bad_timestamps(bad_ts):
    with pytest.raises(InvalidEventError):
        ev("a", bad_ts, 1.0)


def test_add_rejects_non_events():
    with pytest.raises(InvalidEventError):
        minute_aggregator().add({"event_id": "a"})  # type: ignore[arg-type]


@pytest.mark.parametrize("kwargs", [
    {"allowed_lateness_ms": -1},
    {"allowed_lateness_ms": True},
    {"max_dedupe_entries": 0},
    {"max_dedupe_entries": -3},
    {"max_late_events": 0},
    {"max_late_events": 1.5},
])
def test_aggregator_rejects_bad_config(kwargs):
    with pytest.raises(InvalidWindowConfigError):
        minute_aggregator(**kwargs)


def test_aggregator_rejects_bad_assigner():
    with pytest.raises(InvalidWindowConfigError):
        KeyedWindowAggregator(object())  # type: ignore[arg-type]
    with pytest.raises(InvalidWindowConfigError):
        KeyedWindowAggregator(None)  # type: ignore[arg-type]


# -- stats and concurrency -----------------------------------------------------


def test_stats_tell_the_whole_story():
    agg = minute_aggregator(allowed_lateness_ms=10_000)
    agg.add(ev("a", 0, 1.0))
    agg.add(ev("a", 0, 1.0))          # duplicate
    agg.advance_watermark(70_000)     # emits [0,60s)
    agg.add(ev("b", 5_000, 1.0))      # late
    agg.add(ev("c", 80_000, 1.0))     # accepted into [60s,120s)
    stats = agg.stats()
    assert stats.watermark_ms == 70_000
    assert stats.open_windows == 1
    assert stats.accepted_total == 2
    assert stats.duplicate_total == 1
    assert stats.late_total == 1
    assert stats.late_windows_total == 1
    assert stats.emitted_total == 1
    assert stats.late_buffered == 1


def test_concurrent_adds_and_advances_emit_each_window_once():
    agg = minute_aggregator(allowed_lateness_ms=0)
    errors: list[BaseException] = []

    def producer(worker: int) -> None:
        try:
            for i in range(250):
                agg.add(ev(f"w{worker}-{i}", (i % 60) * 1_000, 1.0))
        except BaseException as exc:  # surfaced in the main thread
            errors.append(exc)

    threads = [threading.Thread(target=producer, args=(w,)) for w in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []

    emitted: list = []
    advancers = [
        threading.Thread(
            target=lambda: emitted.extend(agg.advance_watermark(60_000))
        )
        for _ in range(4)
    ]
    for thread in advancers:
        thread.start()
    for thread in advancers:
        thread.join()
    # Four racing advances, one window, one emission, all 1000 events.
    assert len(emitted) == 1
    assert emitted[0].count == 1000
    assert emitted[0].total == 1000.0
    assert agg.stats().accepted_total == 1000


def test_concurrent_duplicate_delivery_counts_once():
    agg = minute_aggregator()
    outcomes: list[AddOutcome] = []
    lock = threading.Lock()

    def deliver() -> None:
        outcome = agg.add(ev("same", 0, 2.0)).outcome
        with lock:
            outcomes.append(outcome)

    threads = [threading.Thread(target=deliver) for _ in range(16)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert outcomes.count(AddOutcome.ACCEPTED) == 1
    assert outcomes.count(AddOutcome.DUPLICATE) == 15
    (emitted,) = agg.advance_watermark(60_000)
    assert emitted.count == 1
