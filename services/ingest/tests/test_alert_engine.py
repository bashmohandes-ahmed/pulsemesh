"""Engine state machine: pending/firing/resolved, hysteresis,
renotify, stale windows, tenant isolation, registry behaviour."""
import threading

import pytest

from app.aggregation.types import AggregationKey, WindowAggregate
from app.aggregation.windows import Window
from app.alerts.engine import AlertEngine, AlertState, TransitionKind
from app.alerts.errors import DuplicateRuleError, UnknownRuleError
from app.alerts.rules import AggregateField, AlertRule, Comparator, Severity

MIN = 60_000


def agg(value, end, tenant="acme", source="host-1", metric="cpu", count=1):
    """Aggregate whose mean/min/max/total all read as `value`."""
    return WindowAggregate(
        key=AggregationKey(tenant, source, metric),
        window=Window(end - MIN, end),
        count=count, total=value * count, minimum=value, maximum=value,
    )


def rule(**overrides):
    base = dict(
        rule_id="cpu-high", tenant_id="acme", source="host-1",
        metric="cpu", comparator=Comparator.GT, threshold=90.0,
    )
    base.update(overrides)
    return AlertRule(**base)


def engine_with(**overrides):
    e = AlertEngine()
    e.register(rule(**overrides))
    return e


def kinds(transitions):
    return [t.kind for t in transitions]


# -- basic firing / resolving ----------------------------------------

def test_fires_immediately_with_zero_for_duration():
    e = engine_with()
    out = e.evaluate(agg(95.0, MIN))
    assert kinds(out) == [TransitionKind.FIRING]
    t = out[0]
    assert t.rule_id == "cpu-high"
    assert t.value == 95.0
    assert t.threshold == 90.0
    assert t.at_ms == MIN
    assert t.since_ms == MIN
    assert t.severity is Severity.WARNING


def test_no_fire_at_or_below_threshold_for_gt():
    e = engine_with()
    assert e.evaluate(agg(90.0, MIN)) == []
    assert e.evaluate(agg(10.0, 2 * MIN)) == []
    assert e.active_alerts() == []


def test_firing_only_notified_once_then_resolved_once():
    e = engine_with()
    assert kinds(e.evaluate(agg(95.0, MIN))) == [TransitionKind.FIRING]
    assert e.evaluate(agg(96.0, 2 * MIN)) == []
    assert e.evaluate(agg(97.0, 3 * MIN)) == []
    assert kinds(e.evaluate(agg(50.0, 4 * MIN))) == [TransitionKind.RESOLVED]
    assert e.evaluate(agg(50.0, 5 * MIN)) == []
    assert e.active_alerts() == []


def test_refires_after_resolve_as_new_incident():
    e = engine_with()
    e.evaluate(agg(95.0, MIN))
    e.evaluate(agg(50.0, 2 * MIN))
    out = e.evaluate(agg(99.0, 3 * MIN))
    assert kinds(out) == [TransitionKind.FIRING]
    assert out[0].since_ms == 3 * MIN


# -- for-duration ------------------------------------------------------

def test_for_duration_requires_continuous_breach():
    e = engine_with(for_duration_ms=2 * MIN)
    assert e.evaluate(agg(95.0, MIN)) == []          # pending since 1m
    assert e.evaluate(agg(95.0, 2 * MIN)) == []      # held 1m
    out = e.evaluate(agg(95.0, 3 * MIN))             # held 2m -> fire
    assert kinds(out) == [TransitionKind.FIRING]
    assert out[0].since_ms == MIN  # incident start, not fire time


def test_pending_visible_in_active_alerts():
    e = engine_with(for_duration_ms=5 * MIN)
    e.evaluate(agg(95.0, MIN))
    active = e.active_alerts()
    assert len(active) == 1
    assert active[0].state is AlertState.PENDING
    assert active[0].since_ms == MIN
    assert active[0].last_value == 95.0


def test_pending_resets_on_non_breaching_window():
    e = engine_with(for_duration_ms=2 * MIN)
    e.evaluate(agg(95.0, MIN))
    e.evaluate(agg(95.0, 2 * MIN))
    assert e.evaluate(agg(50.0, 3 * MIN)) == []  # reset, no resolve (never fired)
    assert e.active_alerts() == []
    assert e.evaluate(agg(95.0, 4 * MIN)) == []  # pending restarts here
    assert e.evaluate(agg(95.0, 5 * MIN)) == []
    assert kinds(e.evaluate(agg(95.0, 6 * MIN))) == [TransitionKind.FIRING]


def test_for_duration_uses_window_end_gaps_as_elapsed():
    # Windows need not be adjacent: elapsed event time is what counts.
    e = engine_with(for_duration_ms=10 * MIN)
    assert e.evaluate(agg(95.0, MIN)) == []
    assert kinds(e.evaluate(agg(95.0, 11 * MIN))) == [TransitionKind.FIRING]


# -- hysteresis ---------------------------------------------------------

def test_hysteresis_prevents_flapping():
    e = engine_with(clear_threshold=85.0)
    assert kinds(e.evaluate(agg(95.0, MIN))) == [TransitionKind.FIRING]
    assert e.evaluate(agg(88.0, 2 * MIN)) == []   # below threshold, above clear
    assert e.evaluate(agg(92.0, 3 * MIN)) == []   # back above, still same incident
    assert e.evaluate(agg(86.0, 4 * MIN)) == []
    assert kinds(e.evaluate(agg(85.0, 5 * MIN))) == [TransitionKind.RESOLVED]


def test_lower_rule_with_hysteresis():
    e = engine_with(comparator=Comparator.LT, threshold=10.0, clear_threshold=15.0)
    assert kinds(e.evaluate(agg(5.0, MIN))) == [TransitionKind.FIRING]
    assert e.evaluate(agg(12.0, 2 * MIN)) == []
    assert kinds(e.evaluate(agg(15.0, 3 * MIN))) == [TransitionKind.RESOLVED]


# -- renotify -------------------------------------------------------------

def test_renotify_interval_in_event_time():
    e = engine_with(renotify_ms=2 * MIN)
    assert kinds(e.evaluate(agg(95.0, MIN))) == [TransitionKind.FIRING]
    assert e.evaluate(agg(95.0, 2 * MIN)) == []
    assert kinds(e.evaluate(agg(95.0, 3 * MIN))) == [TransitionKind.RENOTIFY]
    assert e.evaluate(agg(95.0, 4 * MIN)) == []
    assert kinds(e.evaluate(agg(95.0, 5 * MIN))) == [TransitionKind.RENOTIFY]
    assert kinds(e.evaluate(agg(10.0, 6 * MIN))) == [TransitionKind.RESOLVED]


def test_no_renotify_by_default():
    e = engine_with()
    e.evaluate(agg(95.0, MIN))
    for i in range(2, 8):
        assert e.evaluate(agg(95.0, i * MIN)) == []


# -- stale / replayed windows --------------------------------------------

def test_stale_window_ignored_and_counted():
    e = engine_with()
    assert kinds(e.evaluate(agg(95.0, 2 * MIN))) == [TransitionKind.FIRING]
    # Replay of an older window that would have resolved it:
    assert e.evaluate(agg(10.0, MIN)) == []
    # Exact repeat of the last window:
    assert e.evaluate(agg(10.0, 2 * MIN)) == []
    assert e.stats().stale_total == 2
    assert len(e.active_alerts()) == 1  # still firing
    assert kinds(e.evaluate(agg(10.0, 3 * MIN))) == [TransitionKind.RESOLVED]


def test_stale_is_per_state_not_global():
    e = AlertEngine()
    e.register(rule(source="*"))
    e.evaluate(agg(95.0, 5 * MIN, source="host-1"))
    # host-2 has seen nothing yet; an "old" window is fresh for it.
    out = e.evaluate(agg(95.0, MIN, source="host-2"))
    assert kinds(out) == [TransitionKind.FIRING]
    assert e.stats().stale_total == 0


# -- matching / isolation ---------------------------------------------------

def test_tenant_isolation():
    e = engine_with()
    assert e.evaluate(agg(999.0, MIN, tenant="other")) == []
    assert e.stats().unmatched_total == 1
    assert e.active_alerts() == []


def test_disabled_rule_never_evaluated():
    e = engine_with(enabled=False)
    assert e.evaluate(agg(999.0, MIN)) == []
    assert e.stats().unmatched_total == 1
    assert e.stats().enabled_rules == 0


def test_wildcard_rule_tracks_sources_independently():
    e = AlertEngine()
    e.register(rule(source="*"))
    assert kinds(e.evaluate(agg(95.0, MIN, source="host-1"))) == [TransitionKind.FIRING]
    assert kinds(e.evaluate(agg(95.0, MIN, source="host-2"))) == [TransitionKind.FIRING]
    assert kinds(e.evaluate(agg(10.0, 2 * MIN, source="host-1"))) == [TransitionKind.RESOLVED]
    active = e.active_alerts()
    assert [a.key.source for a in active] == ["host-2"]


def test_multiple_rules_same_aggregate_deterministic_order():
    e = AlertEngine()
    e.register(rule(rule_id="b-rule", threshold=80.0))
    e.register(rule(rule_id="a-rule", threshold=70.0))
    out = e.evaluate(agg(95.0, MIN))
    assert [t.rule_id for t in out] == ["a-rule", "b-rule"]


def test_field_selection_count():
    e = engine_with(field=AggregateField.COUNT, threshold=100.0)
    assert e.evaluate(agg(1.0, MIN, count=50)) == []
    assert kinds(e.evaluate(agg(1.0, 2 * MIN, count=150))) == [TransitionKind.FIRING]


def test_evaluate_many_concatenates_in_order():
    e = engine_with()
    out = e.evaluate_many([agg(95.0, MIN), agg(10.0, 2 * MIN), agg(95.0, 3 * MIN)])
    assert kinds(out) == [
        TransitionKind.FIRING, TransitionKind.RESOLVED, TransitionKind.FIRING,
    ]


# -- registry ---------------------------------------------------------------

def test_duplicate_rule_rejected_same_tenant_allowed_other_tenant():
    e = engine_with()
    with pytest.raises(DuplicateRuleError):
        e.register(rule())
    e.register(rule(tenant_id="other"))  # same id, different tenant: fine
    assert e.stats().rules == 2


def test_unregister_resolves_firing_and_drops_pending_silently():
    e = AlertEngine()
    e.register(rule(source="*", for_duration_ms=MIN))
    e.evaluate(agg(95.0, MIN, source="host-1"))
    e.evaluate(agg(95.0, 2 * MIN, source="host-1"))  # firing
    e.evaluate(agg(95.0, 2 * MIN, source="host-2"))  # pending only
    out = e.unregister("acme", "cpu-high")
    assert kinds(out) == [TransitionKind.RESOLVED]
    assert out[0].key.source == "host-1"
    assert e.active_alerts() == []
    with pytest.raises(UnknownRuleError):
        e.unregister("acme", "cpu-high")


def test_get_and_list_rules():
    e = AlertEngine()
    e.register(rule(rule_id="z"))
    e.register(rule(rule_id="a"))
    e.register(rule(rule_id="a", tenant_id="other"))
    assert e.get_rule("acme", "z").rule_id == "z"
    with pytest.raises(UnknownRuleError):
        e.get_rule("acme", "nope")
    assert [(r.tenant_id, r.rule_id) for r in e.list_rules()] == [
        ("acme", "a"), ("acme", "z"), ("other", "a"),
    ]
    assert [r.rule_id for r in e.list_rules("other")] == ["a"]


def test_stats_counters():
    e = engine_with(renotify_ms=MIN)
    e.evaluate(agg(95.0, MIN))                    # firing
    e.evaluate(agg(95.0, 2 * MIN))                # renotify
    e.evaluate(agg(95.0, MIN))                    # stale
    e.evaluate(agg(10.0, 3 * MIN, tenant="x"))    # unmatched
    e.evaluate(agg(10.0, 3 * MIN))                # resolved
    s = e.stats()
    assert (s.rules, s.enabled_rules) == (1, 1)
    assert s.evaluated_total == 4
    assert s.unmatched_total == 1
    assert s.stale_total == 1
    assert (s.firing_total, s.renotify_total, s.resolved_total) == (1, 1, 1)
    assert (s.active_firing, s.active_pending) == (0, 0)


def test_concurrent_evaluation_fires_exactly_once():
    e = engine_with()
    results: list = []
    lock = threading.Lock()

    def worker(i):
        out = e.evaluate(agg(95.0, (i + 1) * MIN))
        with lock:
            results.extend(out)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # Windows may arrive out of order across threads (stale ones are
    # dropped), but the firing transition happens exactly once.
    assert kinds(results) == [TransitionKind.FIRING]
    assert len(e.active_alerts()) == 1
