"""Deterministic partition assignment for consumer groups.

The assignor is a pure function — same partitions, same members,
same answer, in any process, regardless of join order. That property
is worth more than cleverness here: when two members disagree about
who owns a partition, both process it (duplicates) or neither does
(a silent stall), and a pure function makes that disagreement
impossible as long as they agree on membership.

Strategy: **range assignment**. Members are sorted by id, partitions
are dealt out as contiguous ranges, and range sizes differ by at
most one. Contiguous ranges keep a member's partitions together,
which reads well in logs and lag reports ("member b owns 4–7").
Round-robin would spread load slightly more evenly when partition
sizes are skewed, but partition skew in PulseMesh comes from hot
keys, which neither strategy can see; range is the simpler thing to
reason about until load-aware assignment earns its complexity.

Members beyond the partition count get empty assignments. That is
correct, not an error: extra members are standby capacity that takes
over on the next rebalance when someone leaves.
"""
from __future__ import annotations

from collections.abc import Iterable

from .partitioner import validate_partition_count


def assign_partitions(
    partition_count: int, member_ids: Iterable[str]
) -> dict[str, tuple[int, ...]]:
    """Map each member to its contiguous range of partitions.

    Every partition is assigned to exactly one member (when at least
    one member exists), ranges never overlap, and sizes differ by at
    most one. Duplicate member ids collapse to one member — the
    coordinator rejects duplicate joins before this is called, so
    collapsing here is belt-and-braces, not the contract.
    """
    validate_partition_count(partition_count)
    members = sorted(set(member_ids))
    if not members:
        return {}

    base, remainder = divmod(partition_count, len(members))
    assignment: dict[str, tuple[int, ...]] = {}
    start = 0
    for index, member in enumerate(members):
        # The first `remainder` members take one extra partition, so
        # sizes are base+1 or base and the ranges tile exactly.
        size = base + 1 if index < remainder else base
        assignment[member] = tuple(range(start, start + size))
        start += size
    return assignment
