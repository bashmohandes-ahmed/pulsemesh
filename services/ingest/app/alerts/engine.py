"""The alert state machine: aggregates in, transitions out.

State is kept per ``(tenant, rule, source)`` — a wildcard rule
watching fifty sources has fifty independent alert states, because
one source recovering must not resolve another source's incident.
Each state is one of:

- INACTIVE: condition not holding (or never evaluated).
- PENDING: condition holding, but for less than the rule's
  ``for_duration_ms``. No notification yet; a non-breaching window
  drops straight back to INACTIVE. This is what stops a single
  spiky window from paging anyone.
- FIRING: notified. Stays firing until the value crosses the
  clear line (hysteresis), then emits RESOLVED exactly once.

Time here is *event time*: durations and renotify intervals are
measured between window end times, not wall clock. That makes
evaluation deterministic and replayable — feeding the same
aggregates in the same order always produces the same transitions,
which is what lets a post-incident replay explain exactly why an
alert fired when it did. The price is stated plainly: if windows
stop arriving, no transition happens; "no data" alerting needs a
clock-driven sweep and is not claimed here.

Ordering: aggregates for one state must arrive with strictly
increasing window end times. A stale or repeated window (end <=
last evaluated end for that state) is ignored and counted, never
re-evaluated — re-evaluating an old window could resurrect a
resolved alert or extend a pending period with time that has
already passed. This mirrors the aggregator's emit-exactly-once
contract upstream; the engine defends itself anyway because
at-least-once delivery is the pipeline's stated semantics.

The engine is in-memory and single-process, like Days 8–9: state
resets on restart, so a firing alert whose condition still holds
will re-fire after a restart once its for-duration elapses again.
Durable alert state belongs with the durable stream; claiming
otherwise would be exactly the silent-failure mode alerting
exists to prevent. Notifications themselves (webhook/email/…)
are the caller's job: the engine returns transitions, it does not
send anything.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass
from enum import Enum

from ..aggregation.types import AggregationKey, WindowAggregate
from ..aggregation.windows import Window
from .errors import DuplicateRuleError, UnknownRuleError
from .rules import AlertRule, Severity


class AlertState(str, Enum):
    INACTIVE = "inactive"
    PENDING = "pending"
    FIRING = "firing"


class TransitionKind(str, Enum):
    FIRING = "firing"      # pending/inactive -> firing (notify)
    RENOTIFY = "renotify"  # still firing, renotify interval elapsed
    RESOLVED = "resolved"  # firing -> inactive (notify)


@dataclass(frozen=True)
class AlertTransition:
    """One state change a caller should act on (notify/log/store).

    Carries the observed value and the rule's threshold/clear line
    so a notification can say *what* crossed *what*, and the window
    that caused it so the aggregate can be found again. ``since_ms``
    is when the condition first started holding (window end time),
    which for a firing alert is the incident start, not the moment
    the for-duration happened to elapse.
    """

    kind: TransitionKind
    rule_id: str
    tenant_id: str
    key: AggregationKey
    severity: Severity
    value: float
    threshold: float
    clear_threshold: float | None
    window: Window
    since_ms: int

    @property
    def at_ms(self) -> int:
        """Event time of the transition: the causing window's end."""
        return self.window.end_ms


@dataclass(frozen=True)
class ActiveAlert:
    """A currently pending or firing alert, for listing/inspection."""

    rule_id: str
    tenant_id: str
    key: AggregationKey
    severity: Severity
    state: AlertState  # PENDING or FIRING, never INACTIVE
    since_ms: int
    last_value: float
    last_window: Window


@dataclass(frozen=True)
class EngineStats:
    rules: int
    enabled_rules: int
    evaluated_total: int     # aggregates matched to at least one rule
    unmatched_total: int     # aggregates no enabled rule matched
    stale_total: int         # (rule, key) evaluations skipped as stale
    firing_total: int        # FIRING transitions emitted
    renotify_total: int
    resolved_total: int
    active_firing: int
    active_pending: int


@dataclass
class _State:
    state: AlertState = AlertState.INACTIVE
    since_ms: int = 0            # window end when condition first held
    last_end_ms: int | None = None
    last_notified_ms: int | None = None
    last_value: float = 0.0
    last_window: Window | None = None


@dataclass
class _Counters:
    evaluated: int = 0
    unmatched: int = 0
    stale: int = 0
    firing: int = 0
    renotify: int = 0
    resolved: int = 0


class AlertEngine:
    """Evaluates window aggregates against registered rules.

    Thread-safe: one lock around registry + state, same choice as
    the stream log and aggregator — evaluation is cheap and a
    single lock keeps transitions for one aggregate atomic with
    respect to rule changes.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rules: dict[tuple[str, str], AlertRule] = {}
        self._states: dict[tuple[str, str, AggregationKey], _State] = {}
        self._counters = _Counters()

    # -- registry ---------------------------------------------------

    def register(self, rule: AlertRule) -> None:
        with self._lock:
            ident = (rule.tenant_id, rule.rule_id)
            if ident in self._rules:
                raise DuplicateRuleError(
                    f"rule {rule.rule_id!r} already registered for "
                    f"tenant {rule.tenant_id!r}; unregister it first"
                )
            self._rules[ident] = rule

    def unregister(self, tenant_id: str, rule_id: str) -> list[AlertTransition]:
        """Remove a rule, resolving any of its firing alerts.

        Returns the RESOLVED transitions for alerts that were
        firing, so callers can send the all-clear instead of
        leaving a dangling incident. Pending alerts vanish silently
        (nobody was notified, so nobody needs an all-clear).
        """
        with self._lock:
            rule = self._rules.pop((tenant_id, rule_id), None)
            if rule is None:
                raise UnknownRuleError(
                    f"no rule {rule_id!r} for tenant {tenant_id!r}"
                )
            transitions: list[AlertTransition] = []
            for ident in [i for i in self._states if i[:2] == (tenant_id, rule_id)]:
                state = self._states.pop(ident)
                if state.state is AlertState.FIRING and state.last_window is not None:
                    transitions.append(
                        self._transition(
                            TransitionKind.RESOLVED, rule, ident[2], state,
                            state.last_value, state.last_window,
                        )
                    )
                    self._counters.resolved += 1
            transitions.sort(key=lambda t: (t.key.source, t.key.metric))
            return transitions

    def get_rule(self, tenant_id: str, rule_id: str) -> AlertRule:
        with self._lock:
            rule = self._rules.get((tenant_id, rule_id))
            if rule is None:
                raise UnknownRuleError(
                    f"no rule {rule_id!r} for tenant {tenant_id!r}"
                )
            return rule

    def list_rules(self, tenant_id: str | None = None) -> list[AlertRule]:
        with self._lock:
            rules = [
                r for r in self._rules.values()
                if tenant_id is None or r.tenant_id == tenant_id
            ]
        return sorted(rules, key=lambda r: (r.tenant_id, r.rule_id))

    # -- evaluation -------------------------------------------------

    def evaluate(self, aggregate: WindowAggregate) -> list[AlertTransition]:
        """Evaluate one aggregate against every matching enabled rule.

        Transitions are returned in deterministic (tenant, rule_id,
        source) order so replays and tests compare exactly.
        """
        with self._lock:
            matching = [
                r for r in self._rules.values()
                if r.enabled and r.matches(aggregate)
            ]
            if not matching:
                self._counters.unmatched += 1
                return []
            self._counters.evaluated += 1
            transitions: list[AlertTransition] = []
            for rule in sorted(matching, key=lambda r: (r.tenant_id, r.rule_id)):
                transition = self._evaluate_one(rule, aggregate)
                if transition is not None:
                    transitions.append(transition)
            return transitions

    def evaluate_many(
        self, aggregates: list[WindowAggregate]
    ) -> list[AlertTransition]:
        """Evaluate a batch in the given order, concatenating transitions."""
        out: list[AlertTransition] = []
        for aggregate in aggregates:
            out.extend(self.evaluate(aggregate))
        return out

    def _evaluate_one(
        self, rule: AlertRule, aggregate: WindowAggregate
    ) -> AlertTransition | None:
        ident = (rule.tenant_id, rule.rule_id, aggregate.key)
        state = self._states.setdefault(ident, _State())
        end_ms = aggregate.window.end_ms
        if state.last_end_ms is not None and end_ms <= state.last_end_ms:
            # Stale/replayed window for this state: counted, never
            # re-evaluated (see module docstring).
            self._counters.stale += 1
            return None
        state.last_end_ms = end_ms
        value = rule.field.read(aggregate)
        state.last_value = value
        state.last_window = aggregate.window

        if state.state is AlertState.FIRING:
            if rule.cleared_by(value):
                state.state = AlertState.INACTIVE
                state.last_notified_ms = None
                self._counters.resolved += 1
                return self._transition(
                    TransitionKind.RESOLVED, rule, aggregate.key, state,
                    value, aggregate.window,
                )
            if (
                rule.renotify_ms > 0
                and state.last_notified_ms is not None
                and end_ms - state.last_notified_ms >= rule.renotify_ms
            ):
                state.last_notified_ms = end_ms
                self._counters.renotify += 1
                return self._transition(
                    TransitionKind.RENOTIFY, rule, aggregate.key, state,
                    value, aggregate.window,
                )
            return None

        # INACTIVE or PENDING.
        if not rule.breached_by(value):
            state.state = AlertState.INACTIVE
            return None
        if state.state is AlertState.INACTIVE:
            state.state = AlertState.PENDING
            state.since_ms = end_ms
        # The condition has held from since_ms through this window.
        # With for_duration_ms == 0 this fires immediately, on the
        # first breaching window.
        if end_ms - state.since_ms >= rule.for_duration_ms:
            state.state = AlertState.FIRING
            state.last_notified_ms = end_ms
            self._counters.firing += 1
            return self._transition(
                TransitionKind.FIRING, rule, aggregate.key, state,
                value, aggregate.window,
            )
        return None

    def _transition(
        self,
        kind: TransitionKind,
        rule: AlertRule,
        key: AggregationKey,
        state: _State,
        value: float,
        window: Window,
    ) -> AlertTransition:
        return AlertTransition(
            kind=kind,
            rule_id=rule.rule_id,
            tenant_id=rule.tenant_id,
            key=key,
            severity=rule.severity,
            value=value,
            threshold=rule.threshold,
            clear_threshold=rule.clear_threshold,
            window=window,
            since_ms=state.since_ms,
        )

    # -- inspection -------------------------------------------------

    def active_alerts(
        self, tenant_id: str | None = None
    ) -> list[ActiveAlert]:
        """Pending + firing alerts, deterministic order."""
        with self._lock:
            out: list[ActiveAlert] = []
            for (tenant, rule_id, key), state in self._states.items():
                if state.state is AlertState.INACTIVE:
                    continue
                if tenant_id is not None and tenant != tenant_id:
                    continue
                rule = self._rules.get((tenant, rule_id))
                if rule is None or state.last_window is None:
                    continue
                out.append(
                    ActiveAlert(
                        rule_id=rule_id,
                        tenant_id=tenant,
                        key=key,
                        severity=rule.severity,
                        state=state.state,
                        since_ms=state.since_ms,
                        last_value=state.last_value,
                        last_window=state.last_window,
                    )
                )
        return sorted(
            out, key=lambda a: (a.tenant_id, a.rule_id, a.key.source, a.key.metric)
        )

    def stats(self) -> EngineStats:
        with self._lock:
            firing = sum(
                1 for s in self._states.values() if s.state is AlertState.FIRING
            )
            pending = sum(
                1 for s in self._states.values() if s.state is AlertState.PENDING
            )
            return EngineStats(
                rules=len(self._rules),
                enabled_rules=sum(1 for r in self._rules.values() if r.enabled),
                evaluated_total=self._counters.evaluated,
                unmatched_total=self._counters.unmatched,
                stale_total=self._counters.stale,
                firing_total=self._counters.firing,
                renotify_total=self._counters.renotify,
                resolved_total=self._counters.resolved,
                active_firing=firing,
                active_pending=pending,
            )
