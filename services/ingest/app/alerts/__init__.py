"""Alert rules engine (Week 2, Day 10).

Threshold rules over Day 9 window aggregates: per-(tenant, rule,
source) inactive/pending/firing state, for-duration before firing,
clear-threshold hysteresis, renotify intervals, stale-window
rejection. Event-time driven and in-memory — transitions are
returned to the caller, nothing is sent, and durable alert state
is not claimed; see docs/alerting.md for the contract and limits.
"""
from .engine import (
    ActiveAlert,
    AlertEngine,
    AlertState,
    AlertTransition,
    EngineStats,
    TransitionKind,
)
from .errors import (
    AlertError,
    DuplicateRuleError,
    InvalidRuleError,
    UnknownRuleError,
)
from .rules import (
    WILDCARD_SOURCE,
    AggregateField,
    AlertRule,
    Comparator,
    Severity,
)

__all__ = [
    "WILDCARD_SOURCE",
    "ActiveAlert",
    "AggregateField",
    "AlertEngine",
    "AlertError",
    "AlertRule",
    "AlertState",
    "AlertTransition",
    "Comparator",
    "DuplicateRuleError",
    "EngineStats",
    "InvalidRuleError",
    "Severity",
    "TransitionKind",
    "UnknownRuleError",
]
