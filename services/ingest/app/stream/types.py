"""Shared result types for the partitioned stream.

Everything handed back to a caller is a frozen dataclass: records and
assignments are facts about a moment in time, and letting a caller
mutate one would let it rewrite what another thread already read.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class StreamRecord:
    """One appended record, addressed by (partition, offset).

    ``offset`` is dense within its partition (0, 1, 2, … with no gaps)
    and is the only position a consumer commits. ``sequence`` is a
    stream-wide append counter: it orders records across partitions
    by arrival at this process, which is useful for debugging and
    tests, but consumers must not treat it as a delivery order —
    cross-partition ordering is deliberately not guaranteed.
    """

    partition: int
    offset: int
    sequence: int
    tenant_id: str
    source_key: str
    value: Any
    idempotency_key: str | None = None


@dataclass(frozen=True)
class AppendReceipt:
    """What an append returns: the stored record, or the original.

    ``duplicate`` is True when (tenant, idempotency_key) was seen
    before and nothing new was stored; ``record`` is then the
    original record, so a retried producer learns the offset its
    first attempt actually landed at.
    """

    record: StreamRecord
    duplicate: bool = False

    @property
    def partition(self) -> int:
        return self.record.partition

    @property
    def offset(self) -> int:
        return self.record.offset


@dataclass(frozen=True)
class Assignment:
    """The partitions one group member owns in one generation.

    ``generation`` increments on every membership change. A member
    should treat an assignment from an older generation as void:
    after a rebalance, partitions it used to own belong to someone
    else, and commits carrying the old generation are fenced off.
    """

    group_id: str
    member_id: str
    partitions: tuple[int, ...]
    generation: int


@dataclass(frozen=True)
class LagSnapshot:
    """How far a group is behind, per partition and in total.

    Lag is high_watermark − committed_offset: records appended but
    not yet committed as consumed. It says nothing about records a
    member has fetched but not committed — that gap is exactly the
    at-least-once window, and it is the consumer's to close.
    """

    group_id: str
    per_partition: Mapping[int, int]

    @property
    def total(self) -> int:
        return sum(self.per_partition.values())
