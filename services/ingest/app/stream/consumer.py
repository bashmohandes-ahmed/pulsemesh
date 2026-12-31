"""Consumer groups: membership, assignments, committed offsets, lag.

A group is a named set of members that divide a stream's partitions
between them and share one committed offset per partition. Different
groups read the same stream independently — the aggregation workers
and the anomaly detector each get their own group and their own
position, and neither can rewind the other.

The consumption contract, honestly stated:

- ``fetch_next`` returns records starting at the group's committed
  offset and **does not advance anything**. A member processes the
  records, then ``commit``s the offset after the last one it
  handled. Crash between fetch and commit → the records are
  delivered again. That is at-least-once delivery, and downstream
  handlers must be idempotent or dedupe. Exactly-once would need
  the offset commit and the downstream write in one transaction;
  that coupling does not exist yet and is not claimed here.
- Committed offsets move **forward only**, never past the high
  watermark, and only from the member that currently owns the
  partition. Together with generation fencing, that is what stops
  a zombie member (paused, partitioned, or just slow) from
  corrupting the group's position after a rebalance.
- Committed offsets **survive an empty group**. When the last
  member leaves, the group keeps its position, so a redeployed
  consumer resumes where it stopped instead of replaying the
  stream from zero. (They do not survive a process restart — this
  coordinator is in-memory, like the log it fronts.)
- Membership changes **rebalance immediately** and bump the group
  generation. There is no heartbeat/session-timeout machinery yet:
  a member that dies without leaving keeps its partitions until an
  operator (or a future failure detector) removes it. That gap is
  documented, not hidden.

One lock guards all group state. Coordinator operations are short
and never call user code, so a single lock beats lock striping for
correctness reasoning at this scale.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass, field

from .assignment import assign_partitions
from .errors import (
    CommitRegressionError,
    NotAssignedError,
    OffsetOutOfRangeError,
    StaleGenerationError,
    UnknownMemberError,
    UnknownPartitionError,
)
from .log import DEFAULT_MAX_FETCH, PartitionedLog
from .partitioner import validate_key_part
from .types import Assignment, LagSnapshot, StreamRecord


@dataclass
class _GroupState:
    members: set[str] = field(default_factory=set)
    # partition → next offset to consume. Missing means 0 (never
    # committed), which is also the correct resume point for a group
    # that has consumed nothing.
    committed: dict[int, int] = field(default_factory=dict)
    generation: int = 0


class ConsumerGroupCoordinator:
    """Coordinates consumer groups over one partitioned log."""

    def __init__(self, log: PartitionedLog) -> None:
        self._log = log
        self._groups: dict[str, _GroupState] = {}
        self._lock = threading.RLock()

    # -- membership -------------------------------------------------

    def join(self, group_id: str, member_id: str) -> Assignment:
        """Add a member (creating the group if needed) and rebalance.

        Joining twice with the same member id is a no-op that returns
        the current assignment rather than bumping the generation —
        a retried join must not fence off the member's own commits.
        """
        validate_key_part("group_id", group_id)
        validate_key_part("member_id", member_id)
        with self._lock:
            group = self._groups.setdefault(group_id, _GroupState())
            if member_id not in group.members:
                group.members.add(member_id)
                group.generation += 1
            return self._assignment_locked(group_id, group, member_id)

    def leave(self, group_id: str, member_id: str) -> bool:
        """Remove a member and rebalance. Returns False if it wasn't there.

        Leaving is idempotent (a shutdown path may call it twice),
        unlike fetch/commit, where acting as a non-member is a bug
        worth surfacing. Committed offsets are kept even if the
        group becomes empty.
        """
        with self._lock:
            group = self._groups.get(group_id)
            if group is None or member_id not in group.members:
                return False
            group.members.discard(member_id)
            group.generation += 1
            return True

    def members(self, group_id: str) -> tuple[str, ...]:
        """Current member ids, sorted (empty for an unknown group)."""
        with self._lock:
            group = self._groups.get(group_id)
            return tuple(sorted(group.members)) if group else ()

    def assignment(self, group_id: str, member_id: str) -> Assignment:
        """The member's current assignment; raises if it is not a member."""
        with self._lock:
            group = self._require_member(group_id, member_id)
            return self._assignment_locked(group_id, group, member_id)

    def generation(self, group_id: str) -> int:
        """The group's current generation (0 for an unknown group)."""
        with self._lock:
            group = self._groups.get(group_id)
            return group.generation if group else 0

    # -- consumption ------------------------------------------------

    def fetch_next(
        self,
        group_id: str,
        member_id: str,
        partition: int,
        limit: int = DEFAULT_MAX_FETCH,
    ) -> tuple[StreamRecord, ...]:
        """Records from the committed offset on an owned partition.

        Does not advance the committed offset: call ``commit`` after
        processing. Fetching twice without committing returns the
        same records — that redelivery is the at-least-once contract
        working as designed, not a bug.
        """
        with self._lock:
            group = self._require_member(group_id, member_id)
            self._require_owned(group_id, group, member_id, partition)
            start = group.committed.get(partition, 0)
        # Fetch outside the coordinator lock: the log has its own
        # lock, and holding ours across it would serialise unrelated
        # groups behind one fetch for no correctness gain. The start
        # offset was read atomically above; a concurrent commit can
        # only move it forward, so we may redeliver, never skip.
        return self._log.fetch(partition, start, limit)

    def commit(
        self,
        group_id: str,
        member_id: str,
        partition: int,
        next_offset: int,
        *,
        generation: int | None = None,
    ) -> int:
        """Commit ``next_offset`` (the next record to consume) for a partition.

        The offset is "next to consume", Kafka-style, so committing
        the high watermark means fully caught up and lag arithmetic
        is a plain subtraction. Returns the committed offset.
        Committing the current offset again is a harmless no-op;
        committing backwards, past the high watermark, for a
        partition the member no longer owns, or with a stale
        generation all raise — each is a distinct caller bug or
        zombie-member symptom and deserves its own error.
        """
        if isinstance(next_offset, bool) or not isinstance(next_offset, int):
            raise ValueError("next_offset must be an int")
        if next_offset < 0:
            raise ValueError(f"next_offset must be >= 0, got {next_offset}")
        with self._lock:
            group = self._require_member(group_id, member_id)
            if generation is not None and generation != group.generation:
                raise StaleGenerationError(group_id, generation, group.generation)
            self._require_owned(group_id, group, member_id, partition)
            high_watermark = self._log.high_watermark(partition)
            if next_offset > high_watermark:
                raise OffsetOutOfRangeError(partition, next_offset, high_watermark)
            current = group.committed.get(partition, 0)
            if next_offset < current:
                raise CommitRegressionError(partition, current, next_offset)
            group.committed[partition] = next_offset
            return next_offset

    def committed_offset(self, group_id: str, partition: int) -> int:
        """The group's committed offset on a partition (0 if none/unknown)."""
        self._check_partition(partition)
        with self._lock:
            group = self._groups.get(group_id)
            return group.committed.get(partition, 0) if group else 0

    def lag(self, group_id: str) -> LagSnapshot:
        """Per-partition lag (high watermark − committed) for a group."""
        with self._lock:
            group = self._groups.get(group_id)
            committed = dict(group.committed) if group else {}
        per_partition = {
            partition: self._log.high_watermark(partition)
            - committed.get(partition, 0)
            for partition in range(self._log.partition_count)
        }
        return LagSnapshot(group_id=group_id, per_partition=per_partition)

    # -- internals --------------------------------------------------

    def _assignment_locked(
        self, group_id: str, group: _GroupState, member_id: str
    ) -> Assignment:
        ranges = assign_partitions(self._log.partition_count, group.members)
        return Assignment(
            group_id=group_id,
            member_id=member_id,
            partitions=ranges.get(member_id, ()),
            generation=group.generation,
        )

    def _require_member(self, group_id: str, member_id: str) -> _GroupState:
        group = self._groups.get(group_id)
        if group is None or member_id not in group.members:
            raise UnknownMemberError(group_id, member_id)
        return group

    def _require_owned(
        self,
        group_id: str,
        group: _GroupState,
        member_id: str,
        partition: int,
    ) -> None:
        self._check_partition(partition)
        ranges = assign_partitions(self._log.partition_count, group.members)
        if partition not in ranges.get(member_id, ()):
            raise NotAssignedError(group_id, member_id, partition)

    def _check_partition(self, partition: int) -> None:
        if (
            isinstance(partition, bool)
            or not isinstance(partition, int)
            or not 0 <= partition < self._log.partition_count
        ):
            raise UnknownPartitionError(partition, self._log.partition_count)
