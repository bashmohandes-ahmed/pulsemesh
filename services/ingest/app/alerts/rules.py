"""Alert rule definitions: what to watch, and what counts as bad.

A rule is a frozen value validated at construction, same rule as
the aggregation package: an invalid rule cannot exist long enough
to reach the engine. Rules evaluate *window aggregates* (Day 9),
not raw events — alerting on single samples pages people for noise,
while a window mean/max/count is already the smoothed fact an
operator would look at. Which aggregate field a rule reads is part
of the rule, stated explicitly, never inferred from the metric
name.

Three anti-flapping mechanisms are first-class rule fields, because
an alert that fires and resolves every window trains everyone to
ignore it:

- ``for_duration_ms``: the condition must hold continuously (across
  consecutive evaluated windows) for this long before firing.
  ``0`` fires on the first breaching window.
- ``clear_threshold``: hysteresis. Once firing, the value must
  cross back past this *separate* threshold to resolve, so a value
  hovering exactly on the threshold does not flap. It must sit on
  the non-breaching side of ``threshold``; ``None`` means resolve
  as soon as the condition stops holding.
- ``renotify_ms``: while firing, repeat notifications are emitted
  at most this often (measured in window-end time). ``0`` means
  notify once, on the firing transition only.

Tenant is part of the rule identity: a rule only ever sees
aggregates from its own tenant, so one tenant's rule can never
fire on another tenant's data even if source and metric collide.
``source="*"`` matches every source in the tenant; the metric is
always exact — a wildcard metric would let a rule silently start
watching metrics that did not exist when it was written.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum

from ..aggregation.types import WindowAggregate
from .errors import InvalidRuleError

# Length limits mirror ingest/aggregation so a key that ingest
# accepted is always alertable.
_MAX_RULE_ID_LEN = 128
_MAX_TENANT_LEN = 64
_MAX_SOURCE_LEN = 128
_MAX_METRIC_LEN = 128

WILDCARD_SOURCE = "*"


class Comparator(str, Enum):
    """How the observed value is compared against the threshold."""

    GT = "gt"    # value > threshold
    GTE = "gte"  # value >= threshold
    LT = "lt"    # value < threshold
    LTE = "lte"  # value <= threshold

    def holds(self, value: float, threshold: float) -> bool:
        if self is Comparator.GT:
            return value > threshold
        if self is Comparator.GTE:
            return value >= threshold
        if self is Comparator.LT:
            return value < threshold
        return value <= threshold

    @property
    def is_upper(self) -> bool:
        """True when breaching means "too high" (gt/gte)."""
        return self in (Comparator.GT, Comparator.GTE)


class AggregateField(str, Enum):
    """Which number of a WindowAggregate the rule reads."""

    MEAN = "mean"
    TOTAL = "total"
    MINIMUM = "minimum"
    MAXIMUM = "maximum"
    COUNT = "count"

    def read(self, aggregate: WindowAggregate) -> float:
        if self is AggregateField.MEAN:
            return aggregate.mean
        if self is AggregateField.TOTAL:
            return aggregate.total
        if self is AggregateField.MINIMUM:
            return aggregate.minimum
        if self is AggregateField.MAXIMUM:
            return aggregate.maximum
        return float(aggregate.count)


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


def _require_text(name: str, value: object, max_len: int) -> str:
    if not isinstance(value, str) or not value.strip():
        raise InvalidRuleError(f"{name} must be a non-blank string, got {value!r}")
    if len(value) > max_len:
        raise InvalidRuleError(
            f"{name} must be at most {max_len} characters, got {len(value)}"
        )
    return value


def _require_finite(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise InvalidRuleError(f"{name} must be a number, got {value!r}")
    if not math.isfinite(value):
        # A NaN threshold makes every comparison False (alert never
        # fires) and an infinite one makes the rule meaningless;
        # both are configuration bugs, rejected here, not at 3 a.m.
        raise InvalidRuleError(f"{name} must be finite, got {value!r}")
    return float(value)


def _require_duration(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidRuleError(f"{name} must be an int (ms), got {value!r}")
    if value < 0:
        raise InvalidRuleError(f"{name} must be >= 0, got {value}")
    return value


@dataclass(frozen=True)
class AlertRule:
    """One threshold rule over window aggregates.

    Identity is ``(tenant_id, rule_id)``. ``enabled=False`` rules
    are registered but never evaluated, so a rule can be staged or
    muted without losing its definition; disabling a rule with an
    active alert is an engine operation (it resolves the alert),
    not something this value object decides.
    """

    rule_id: str
    tenant_id: str
    source: str
    metric: str
    comparator: Comparator
    threshold: float
    field: AggregateField = AggregateField.MEAN
    severity: Severity = Severity.WARNING
    for_duration_ms: int = 0
    clear_threshold: float | None = None
    renotify_ms: int = 0
    enabled: bool = True

    def __post_init__(self) -> None:
        _require_text("rule_id", self.rule_id, _MAX_RULE_ID_LEN)
        _require_text("tenant_id", self.tenant_id, _MAX_TENANT_LEN)
        _require_text("source", self.source, _MAX_SOURCE_LEN)
        _require_text("metric", self.metric, _MAX_METRIC_LEN)
        if not isinstance(self.comparator, Comparator):
            raise InvalidRuleError(
                f"comparator must be a Comparator, got {self.comparator!r}"
            )
        if not isinstance(self.field, AggregateField):
            raise InvalidRuleError(f"field must be an AggregateField, got {self.field!r}")
        if not isinstance(self.severity, Severity):
            raise InvalidRuleError(f"severity must be a Severity, got {self.severity!r}")
        object.__setattr__(self, "threshold", _require_finite("threshold", self.threshold))
        _require_duration("for_duration_ms", self.for_duration_ms)
        _require_duration("renotify_ms", self.renotify_ms)
        if not isinstance(self.enabled, bool):
            raise InvalidRuleError(f"enabled must be a bool, got {self.enabled!r}")
        if self.clear_threshold is not None:
            clear = _require_finite("clear_threshold", self.clear_threshold)
            object.__setattr__(self, "clear_threshold", clear)
            # Hysteresis only works if the clear line is on the
            # healthy side: for an upper rule (fire above
            # threshold) clearing must require dropping to a value
            # at or below the threshold, and strictly below it for
            # gt — otherwise the alert could resolve while the
            # condition still holds, or never resolve at all.
            if self.comparator.is_upper and clear > self.threshold:
                raise InvalidRuleError(
                    f"clear_threshold ({clear}) must be <= threshold "
                    f"({self.threshold}) for comparator {self.comparator.value}"
                )
            if not self.comparator.is_upper and clear < self.threshold:
                raise InvalidRuleError(
                    f"clear_threshold ({clear}) must be >= threshold "
                    f"({self.threshold}) for comparator {self.comparator.value}"
                )

    def matches(self, aggregate: WindowAggregate) -> bool:
        """True when this rule watches the aggregate's key.

        Tenant must match exactly — this is the isolation boundary.
        Source matches exactly or via the ``*`` wildcard; metric is
        always exact (see module docstring).
        """
        key = aggregate.key
        return (
            key.tenant_id == self.tenant_id
            and key.metric == self.metric
            and (self.source == WILDCARD_SOURCE or key.source == self.source)
        )

    def breached_by(self, value: float) -> bool:
        return self.comparator.holds(value, self.threshold)

    def cleared_by(self, value: float) -> bool:
        """True when a firing alert may resolve at ``value``.

        With a clear threshold, the value must cross that line
        (strictly past it for upper rules is *not* required: at the
        clear line the incident is over by definition of the line).
        Without one, resolution is simply "condition no longer
        holds".
        """
        if self.clear_threshold is None:
            return not self.breached_by(value)
        if self.comparator.is_upper:
            return value <= self.clear_threshold
        return value >= self.clear_threshold
