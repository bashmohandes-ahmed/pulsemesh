"""Rule validation, matching and comparator/hysteresis semantics."""
import math

import pytest

from app.aggregation.types import AggregationKey, WindowAggregate
from app.aggregation.windows import Window
from app.alerts.errors import InvalidRuleError
from app.alerts.rules import AggregateField, AlertRule, Comparator, Severity


def rule(**overrides):
    base = dict(
        rule_id="cpu-high",
        tenant_id="acme",
        source="host-1",
        metric="cpu",
        comparator=Comparator.GT,
        threshold=90.0,
    )
    base.update(overrides)
    return AlertRule(**base)


def aggregate(tenant="acme", source="host-1", metric="cpu", count=2,
              total=190.0, minimum=80.0, maximum=110.0, start=0, end=60_000):
    return WindowAggregate(
        key=AggregationKey(tenant, source, metric),
        window=Window(start, end),
        count=count, total=total, minimum=minimum, maximum=maximum,
    )


def test_defaults_are_mean_warning_immediate():
    r = rule()
    assert r.field is AggregateField.MEAN
    assert r.severity is Severity.WARNING
    assert r.for_duration_ms == 0
    assert r.clear_threshold is None
    assert r.renotify_ms == 0
    assert r.enabled is True


def test_threshold_int_normalised_to_float():
    assert rule(threshold=90).threshold == 90.0
    assert isinstance(rule(threshold=90).threshold, float)


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf, True, "90", None])
def test_non_finite_or_non_numeric_threshold_rejected(bad):
    with pytest.raises(InvalidRuleError):
        rule(threshold=bad)


@pytest.mark.parametrize("field_name", ["rule_id", "tenant_id", "source", "metric"])
@pytest.mark.parametrize("bad", ["", "   ", None, 42])
def test_blank_identity_fields_rejected(field_name, bad):
    with pytest.raises(InvalidRuleError):
        rule(**{field_name: bad})


def test_oversized_identity_fields_rejected():
    with pytest.raises(InvalidRuleError):
        rule(tenant_id="t" * 65)
    with pytest.raises(InvalidRuleError):
        rule(rule_id="r" * 129)


@pytest.mark.parametrize("name", ["for_duration_ms", "renotify_ms"])
@pytest.mark.parametrize("bad", [-1, 1.5, True, "1000"])
def test_durations_must_be_non_negative_ints(name, bad):
    with pytest.raises(InvalidRuleError):
        rule(**{name: bad})


def test_wrong_enum_types_rejected():
    with pytest.raises(InvalidRuleError):
        rule(comparator="gt")
    with pytest.raises(InvalidRuleError):
        rule(field="mean")
    with pytest.raises(InvalidRuleError):
        rule(severity="warning")
    with pytest.raises(InvalidRuleError):
        rule(enabled="yes")


def test_clear_threshold_must_be_on_healthy_side_upper():
    rule(clear_threshold=85.0)  # below threshold: fine
    rule(clear_threshold=90.0)  # at threshold: fine
    with pytest.raises(InvalidRuleError):
        rule(clear_threshold=95.0)


def test_clear_threshold_must_be_on_healthy_side_lower():
    rule(comparator=Comparator.LT, threshold=10.0, clear_threshold=15.0)
    with pytest.raises(InvalidRuleError):
        rule(comparator=Comparator.LT, threshold=10.0, clear_threshold=5.0)


def test_clear_threshold_must_be_finite():
    with pytest.raises(InvalidRuleError):
        rule(clear_threshold=math.nan)


@pytest.mark.parametrize(
    "comparator,threshold,value,expected",
    [
        (Comparator.GT, 90.0, 90.0, False),
        (Comparator.GT, 90.0, 90.1, True),
        (Comparator.GTE, 90.0, 90.0, True),
        (Comparator.GTE, 90.0, 89.9, False),
        (Comparator.LT, 10.0, 10.0, False),
        (Comparator.LT, 10.0, 9.9, True),
        (Comparator.LTE, 10.0, 10.0, True),
        (Comparator.LTE, 10.0, 10.1, False),
    ],
)
def test_comparator_boundaries(comparator, threshold, value, expected):
    assert rule(comparator=comparator, threshold=threshold).breached_by(value) is expected


def test_cleared_without_hysteresis_is_not_breached():
    r = rule()
    assert r.cleared_by(90.0) is True
    assert r.cleared_by(91.0) is False


def test_cleared_with_hysteresis_upper():
    r = rule(clear_threshold=85.0)
    assert r.cleared_by(88.0) is False  # below threshold, above clear line
    assert r.cleared_by(85.0) is True
    assert r.cleared_by(80.0) is True


def test_cleared_with_hysteresis_lower():
    r = rule(comparator=Comparator.LT, threshold=10.0, clear_threshold=15.0)
    assert r.cleared_by(12.0) is False
    assert r.cleared_by(15.0) is True


def test_matches_exact_key():
    assert rule().matches(aggregate()) is True


def test_matches_rejects_other_tenant_source_metric():
    r = rule()
    assert r.matches(aggregate(tenant="other")) is False
    assert r.matches(aggregate(source="host-2")) is False
    assert r.matches(aggregate(metric="mem")) is False


def test_wildcard_source_matches_any_source_same_tenant_only():
    r = rule(source="*")
    assert r.matches(aggregate(source="host-99")) is True
    assert r.matches(aggregate(tenant="other", source="host-99")) is False
    assert r.matches(aggregate(metric="mem")) is False


@pytest.mark.parametrize(
    "field,expected",
    [
        (AggregateField.MEAN, 95.0),
        (AggregateField.TOTAL, 190.0),
        (AggregateField.MINIMUM, 80.0),
        (AggregateField.MAXIMUM, 110.0),
        (AggregateField.COUNT, 2.0),
    ],
)
def test_aggregate_field_reads(field, expected):
    assert field.read(aggregate()) == expected


def test_rule_is_frozen():
    r = rule()
    with pytest.raises(Exception):
        r.threshold = 1.0  # type: ignore[misc]
