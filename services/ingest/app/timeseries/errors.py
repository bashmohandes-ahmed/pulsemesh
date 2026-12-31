"""Errors raised by the time-series store.

Same split as the earlier packages: a validation error means the
point or query as written can never work (fix the caller), while a
conflict means two different facts claim the same window identity
(fix the producer). Neither is swallowed: a store that silently
drops or overwrites a point makes every chart drawn from it a lie
nobody can audit.
"""
from __future__ import annotations


class TimeSeriesError(Exception):
    """Base class for time-series store failures."""


class InvalidPointError(TimeSeriesError, ValueError):
    """A window aggregate cannot be stored as written."""


class InvalidQueryError(TimeSeriesError, ValueError):
    """A range/downsample query cannot be answered as written."""


class ConflictingPointError(TimeSeriesError, ValueError):
    """A different aggregate already occupies this (key, window).

    Emitted windows are immutable facts (Day 9). An identical
    redelivery is absorbed as a duplicate, but a *different* value
    for the same window means a producer re-emitted history, and
    overwriting would rewrite what alerts already fired on.
    """
