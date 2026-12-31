"""Consumer groups + range assignment: coverage, fencing, lag."""
import threading

import pytest

from app.stream import ConsumerGroupCoordinator, PartitionedLog, assign_partitions
from app.stream.errors import (
    CommitRegressionError,
    NotAssignedError,
    OffsetOutOfRangeError,
    StaleGenerationError,
    UnknownMemberError,
    UnknownPartitionError,
)


def make(partitions=4, records_per_partition=0):
    log = PartitionedLog(1 if records_per_partition else partitions)
    if records_per_partition:
        for i in range(records_per_partition):
            log.append("t", "d", i)
    return log, ConsumerGroupCoordinator(log)


# -- assignment ------------------------------------------------------


def test_assignment_covers_every_partition_exactly_once():
    for partitions in (1, 2, 5, 16, 100):
        for member_count in (1, 2, 3, 7, 20):
            members = [f"m-{i}" for i in range(member_count)]
            ranges = assign_partitions(partitions, members)
            dealt = sorted(p for r in ranges.values() for p in r)
            assert dealt == list(range(partitions))


def test_assignment_sizes_differ_by_at_most_one():
    ranges = assign_partitions(10, ["a", "b", "c"])
    sizes = sorted(len(r) for r in ranges.values())
    assert sizes == [3, 3, 4]
    # Contiguous ranges, dealt in sorted-member order.
    assert ranges["a"] == (0, 1, 2, 3)
    assert ranges["b"] == (4, 5, 6)
    assert ranges["c"] == (7, 8, 9)


def test_assignment_ignores_join_order():
    assert assign_partitions(8, ["c", "a", "b"]) == assign_partitions(
        8, ["a", "b", "c"]
    )


def test_more_members_than_partitions_leaves_standbys():
    ranges = assign_partitions(2, ["a", "b", "c"])
    assert ranges["a"] == (0,)
    assert ranges["b"] == (1,)
    assert ranges["c"] == ()


def test_assignment_with_no_members_is_empty():
    assert assign_partitions(4, []) == {}


# -- membership / rebalance ------------------------------------------


def test_join_returns_assignment_and_bumps_generation():
    _, coordinator = make()
    first = coordinator.join("agg", "m-1")
    assert first.partitions == (0, 1, 2, 3)
    assert first.generation == 1
    second = coordinator.join("agg", "m-2")
    assert second.partitions == (2, 3)
    assert second.generation == 2
    # The first member's range shrank in the rebalance.
    assert coordinator.assignment("agg", "m-1").partitions == (0, 1)


def test_rejoining_same_member_is_a_no_op():
    _, coordinator = make()
    coordinator.join("agg", "m-1")
    again = coordinator.join("agg", "m-1")
    assert again.generation == 1  # no spurious rebalance/fencing


def test_leave_rebalances_and_is_idempotent():
    _, coordinator = make()
    coordinator.join("agg", "m-1")
    coordinator.join("agg", "m-2")
    assert coordinator.leave("agg", "m-2") is True
    assert coordinator.assignment("agg", "m-1").partitions == (0, 1, 2, 3)
    assert coordinator.leave("agg", "m-2") is False
    assert coordinator.leave("no-such-group", "m-1") is False


def test_unknown_member_cannot_fetch_or_commit():
    _, coordinator = make()
    with pytest.raises(UnknownMemberError):
        coordinator.fetch_next("agg", "ghost", 0)
    with pytest.raises(UnknownMemberError):
        coordinator.commit("agg", "ghost", 0, 0)
    with pytest.raises(UnknownMemberError):
        coordinator.assignment("agg", "ghost")


# -- fetch / commit ----------------------------------------------------


def test_fetch_next_starts_at_committed_and_does_not_advance():
    _, coordinator = make(records_per_partition=5)
    coordinator.join("agg", "m-1")
    first = coordinator.fetch_next("agg", "m-1", 0)
    assert [r.value for r in first] == [0, 1, 2, 3, 4]
    # No commit yet: redelivery is the at-least-once contract.
    assert coordinator.fetch_next("agg", "m-1", 0) == first
    coordinator.commit("agg", "m-1", 0, 3)
    assert [r.value for r in coordinator.fetch_next("agg", "m-1", 0)] == [3, 4]


def test_fetch_next_respects_limit():
    _, coordinator = make(records_per_partition=10)
    coordinator.join("agg", "m-1")
    assert len(coordinator.fetch_next("agg", "m-1", 0, limit=4)) == 4


def test_commit_only_forward():
    _, coordinator = make(records_per_partition=5)
    coordinator.join("agg", "m-1")
    assert coordinator.commit("agg", "m-1", 0, 3) == 3
    assert coordinator.commit("agg", "m-1", 0, 3) == 3  # same offset: no-op
    with pytest.raises(CommitRegressionError):
        coordinator.commit("agg", "m-1", 0, 2)
    assert coordinator.committed_offset("agg", 0) == 3


def test_commit_past_high_watermark_rejected():
    _, coordinator = make(records_per_partition=5)
    coordinator.join("agg", "m-1")
    with pytest.raises(OffsetOutOfRangeError):
        coordinator.commit("agg", "m-1", 0, 6)
    assert coordinator.commit("agg", "m-1", 0, 5) == 5  # caught up is fine


def test_commit_rejects_negative_and_bool_offsets():
    _, coordinator = make(records_per_partition=5)
    coordinator.join("agg", "m-1")
    with pytest.raises(ValueError):
        coordinator.commit("agg", "m-1", 0, -1)
    with pytest.raises(ValueError):
        coordinator.commit("agg", "m-1", 0, True)


def test_member_cannot_touch_unowned_partition():
    _, coordinator = make()
    coordinator.join("agg", "m-1")
    coordinator.join("agg", "m-2")  # m-1 owns (0,1), m-2 owns (2,3)
    with pytest.raises(NotAssignedError):
        coordinator.fetch_next("agg", "m-1", 3)
    with pytest.raises(NotAssignedError):
        coordinator.commit("agg", "m-1", 3, 0)


def test_stale_generation_commit_is_fenced():
    _, coordinator = make(records_per_partition=5)
    assignment = coordinator.join("agg", "m-1")
    coordinator.join("agg", "m-2")  # rebalance: generation moves on
    # m-1 still owns partition 0, but its old generation is void.
    with pytest.raises(StaleGenerationError):
        coordinator.commit("agg", "m-1", 0, 1, generation=assignment.generation)
    current = coordinator.assignment("agg", "m-1")
    assert coordinator.commit("agg", "m-1", 0, 1, generation=current.generation) == 1


def test_groups_have_independent_positions():
    log, coordinator = make(records_per_partition=5)
    coordinator.join("agg", "m-1")
    coordinator.join("anomaly", "m-1")
    coordinator.commit("agg", "m-1", 0, 5)
    assert coordinator.committed_offset("agg", 0) == 5
    assert coordinator.committed_offset("anomaly", 0) == 0
    assert len(coordinator.fetch_next("anomaly", "m-1", 0)) == 5
    assert log.total_records == 5


def test_committed_offsets_survive_empty_group():
    _, coordinator = make(records_per_partition=5)
    coordinator.join("agg", "m-1")
    coordinator.commit("agg", "m-1", 0, 4)
    coordinator.leave("agg", "m-1")
    assert coordinator.members("agg") == ()
    # A redeployed consumer resumes at 4, not from zero.
    coordinator.join("agg", "m-2")
    assert [r.value for r in coordinator.fetch_next("agg", "m-2", 0)] == [4]


def test_unknown_partition_rejected_everywhere():
    _, coordinator = make()
    coordinator.join("agg", "m-1")
    with pytest.raises(UnknownPartitionError):
        coordinator.fetch_next("agg", "m-1", 99)
    with pytest.raises(UnknownPartitionError):
        coordinator.commit("agg", "m-1", 99, 0)
    with pytest.raises(UnknownPartitionError):
        coordinator.committed_offset("agg", 99)


# -- lag ---------------------------------------------------------------


def test_lag_is_high_watermark_minus_committed():
    log, coordinator = make(records_per_partition=10)
    coordinator.join("agg", "m-1")
    assert coordinator.lag("agg").total == 10
    coordinator.commit("agg", "m-1", 0, 7)
    snapshot = coordinator.lag("agg")
    assert snapshot.per_partition == {0: 3}
    assert snapshot.total == 3
    log.append("t", "d", "new")
    assert coordinator.lag("agg").total == 4


def test_lag_for_unknown_group_counts_everything():
    _, coordinator = make(records_per_partition=3)
    assert coordinator.lag("never-joined").total == 3
    assert coordinator.committed_offset("never-joined", 0) == 0


def test_lag_across_partitions():
    log = PartitionedLog(4)
    coordinator = ConsumerGroupCoordinator(log)
    coordinator.join("agg", "m-1")
    for i in range(100):
        log.append("t", f"device-{i}", i)
    snapshot = coordinator.lag("agg")
    assert snapshot.total == 100
    for partition in range(4):
        coordinator.commit(
            "agg", "m-1", partition, log.high_watermark(partition)
        )
    assert coordinator.lag("agg").total == 0


def test_concurrent_join_leave_keeps_assignment_consistent():
    _, coordinator = make(partitions=16)
    errors = []

    def churn(worker: int) -> None:
        try:
            for _ in range(100):
                coordinator.join("agg", f"m-{worker}")
                coordinator.leave("agg", f"m-{worker}")
        except Exception as exc:  # pragma: no cover - failure path
            errors.append(exc)

    threads = [threading.Thread(target=churn, args=(w,)) for w in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert coordinator.members("agg") == ()
