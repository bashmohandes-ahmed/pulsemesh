"""Errors raised by the partitioned stream.

The split that matters to callers: validation errors mean the caller
sent something that can never succeed as-is (fix the request), while
assignment/generation errors mean the world changed underneath a
consumer (rejoin, take the new assignment, retry). Conflating the two
is how consumers end up in retry loops against a partition they no
longer own.
"""
from __future__ import annotations


class StreamError(Exception):
    """Base class for partitioned-stream failures."""


class InvalidStreamConfigError(StreamError, ValueError):
    """A stream was configured with values it cannot run with."""


class InvalidPartitionKeyError(StreamError, ValueError):
    """The tenant/source key cannot be routed to a partition."""


class UnknownPartitionError(StreamError, ValueError):
    """The partition index is outside the stream's partition range."""

    def __init__(self, partition: int, partition_count: int) -> None:
        super().__init__(
            f"partition {partition} out of range for a stream with "
            f"{partition_count} partition(s)"
        )
        self.partition = partition
        self.partition_count = partition_count


class OffsetOutOfRangeError(StreamError, ValueError):
    """A fetch/commit offset is beyond the partition's high watermark.

    Returning an empty fetch instead would hide real bugs: a consumer
    asking past the end has usually confused offsets between
    partitions, or is reading a stream that was truncated/recreated.
    Asking exactly *at* the high watermark is fine — that is simply
    "caught up, nothing new yet".
    """

    def __init__(self, partition: int, offset: int, high_watermark: int) -> None:
        super().__init__(
            f"offset {offset} on partition {partition} is beyond the "
            f"high watermark {high_watermark}"
        )
        self.partition = partition
        self.offset = offset
        self.high_watermark = high_watermark


class UnknownMemberError(StreamError):
    """The member is not part of the group (never joined, or left)."""

    def __init__(self, group_id: str, member_id: str) -> None:
        super().__init__(
            f"member {member_id!r} is not in consumer group {group_id!r}"
        )
        self.group_id = group_id
        self.member_id = member_id


class NotAssignedError(StreamError):
    """The member tried to fetch/commit a partition it does not own.

    This is the normal consequence of a rebalance, not a bug in the
    stream: another member owns the partition now, and letting both
    commit offsets for it would corrupt the group's position.
    """

    def __init__(self, group_id: str, member_id: str, partition: int) -> None:
        super().__init__(
            f"member {member_id!r} of group {group_id!r} does not own "
            f"partition {partition} in the current assignment"
        )
        self.group_id = group_id
        self.member_id = member_id
        self.partition = partition


class StaleGenerationError(StreamError):
    """A commit carried a generation older than the group's current one.

    Generation fencing is what stops a slow ("zombie") member from
    committing offsets after a rebalance has already handed its
    partitions to someone else.
    """

    def __init__(self, group_id: str, expected: int, current: int) -> None:
        super().__init__(
            f"group {group_id!r} is at generation {current}, "
            f"commit carried stale generation {expected}"
        )
        self.group_id = group_id
        self.expected = expected
        self.current = current


class CommitRegressionError(StreamError, ValueError):
    """A commit tried to move a group's offset backwards.

    Committed offsets only move forward. Reprocessing history is a
    legitimate need, but it must be an explicit operator action
    (reset), never a side effect of a buggy or replayed commit —
    otherwise a stale member could silently rewind the whole group.
    """

    def __init__(self, partition: int, committed: int, attempted: int) -> None:
        super().__init__(
            f"cannot commit offset {attempted} on partition {partition}: "
            f"group is already committed at {committed}"
        )
        self.partition = partition
        self.committed = committed
        self.attempted = attempted
