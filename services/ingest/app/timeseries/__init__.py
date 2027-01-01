"""Time-series storage for window aggregates (Week 3, Day 11).

Stores Day 9 emitted aggregates as immutable points, one per
(key, window), with range queries, count-weighted downsampling and
explicit counted retention. In-memory and single-process — durable
storage is not claimed; see docs/timeseries.md for the contract.
"""
from .errors import (
    ConflictingPointError,
    InvalidPointError,
    InvalidQueryError,
    TimeSeriesError,
)
from .store import (
    AppendOutcome,
    DownsampledPoint,
    SeriesPoint,
    SeriesSummary,
    StoreStats,
    TimeSeriesStore,
)

__all__ = [
    "AppendOutcome",
    "ConflictingPointError",
    "DownsampledPoint",
    "InvalidPointError",
    "InvalidQueryError",
    "SeriesPoint",
    "SeriesSummary",
    "StoreStats",
    "TimeSeriesError",
    "TimeSeriesStore",
]
