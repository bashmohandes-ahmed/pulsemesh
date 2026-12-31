"""Event-time windowed aggregation (Week 2, Day 9).

Tumbling/hopping windows over (tenant, source, metric) keys, with
monotonic watermarks, allowed lateness, a late-event side output and
duplicate-id absorption within retained state. Delivery into this
package is at-least-once and aggregation state is in-memory, so this
is explicitly not exactly-once; see docs/aggregation.md for the
contract and what exactly-once still needs.
"""
from .aggregator import KeyedWindowAggregator, WindowAssigner
from .errors import (
    AggregationError,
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
from .windows import MAX_WINDOWS_PER_EVENT, HoppingWindows, TumblingWindows, Window

__all__ = [
    "MAX_WINDOWS_PER_EVENT",
    "AddOutcome",
    "AddResult",
    "AggregationError",
    "AggregationKey",
    "AggregatorStats",
    "HoppingWindows",
    "InvalidEventError",
    "InvalidWindowConfigError",
    "KeyedWindowAggregator",
    "LateEvent",
    "MetricEvent",
    "TumblingWindows",
    "WatermarkRegressionError",
    "Window",
    "WindowAggregate",
    "WindowAssigner",
]
