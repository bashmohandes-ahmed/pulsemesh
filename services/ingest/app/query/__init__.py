"""Query API service layer (Week 3, Day 12).

Bounded, tenant-scoped reads over the Day 11 time-series store:
series discovery for dashboards, half-open range queries, and
count-weighted downsampling, with an explicit point cap that
reports truncation instead of silently dropping data. See
docs/query-api.md for the HTTP contract and honest limits.
"""
from .service import (
    MAX_POINTS,
    QueryPoint,
    QueryResult,
    QueryService,
    SeriesInfo,
)

__all__ = [
    "MAX_POINTS",
    "QueryPoint",
    "QueryResult",
    "QueryService",
    "SeriesInfo",
]
