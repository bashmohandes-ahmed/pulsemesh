"""Errors raised by windowed aggregation.

Same split as the stream package: validation errors mean the caller
sent something that can never succeed as-is (fix the event or the
config), while a watermark regression means the caller's notion of
event-time progress went backwards — which, if honoured, would
un-finalise windows that downstream consumers may already have seen.
"""
from __future__ import annotations


class AggregationError(Exception):
    """Base class for aggregation failures."""


class InvalidWindowConfigError(AggregationError, ValueError):
    """A window assigner or aggregator was configured unusably."""


class InvalidEventError(AggregationError, ValueError):
    """An event cannot be aggregated as-is (bad key, value or time)."""


class WatermarkRegressionError(AggregationError, ValueError):
    """A watermark advance tried to move event time backwards.

    Watermarks are monotonic because finalisation is irreversible:
    once a window has been emitted, letting the watermark retreat
    would either resurrect it (double emission) or silently swallow
    the events that arrive in the gap. Callers deriving watermarks
    from multiple partitions must take the minimum across inputs
    *before* advancing, not correct downwards afterwards.
    """

    def __init__(self, current_ms: int, attempted_ms: int) -> None:
        super().__init__(
            f"watermark cannot move backwards from {current_ms} "
            f"to {attempted_ms}"
        )
        self.current_ms = current_ms
        self.attempted_ms = attempted_ms
