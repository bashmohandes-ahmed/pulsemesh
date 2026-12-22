"""Tenant identity for the ingest service.

A tenant is the unit of authentication, rate limiting and data
scoping: an API key belongs to exactly one tenant, and a tenant can
only write and read its own events.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Tenant:
    """A customer of the ingest API and its traffic allowance.

    ``rate_per_sec`` is the sustained request rate; ``burst`` is how
    many requests may arrive at once before the limiter starts
    rejecting. Both come from configuration (see app.config).
    """

    id: str
    rate_per_sec: float
    burst: int

    def __post_init__(self) -> None:
        if not self.id:
            raise ValueError("tenant id must not be empty")
        if self.rate_per_sec <= 0:
            raise ValueError(
                f"tenant {self.id!r}: rate_per_sec must be > 0, "
                f"got {self.rate_per_sec}"
            )
        if self.burst < 1:
            raise ValueError(
                f"tenant {self.id!r}: burst must be >= 1, got {self.burst}"
            )
