"""Retention policy planning (pure; no file touched)."""
import pytest

from app.eventlog.index import IndexEntry
from app.eventlog.retention import RetentionPolicy


def entries(count, frame_length=100, first_offset=0):
    return [
        IndexEntry(
            offset=first_offset + i,
            file_position=i * frame_length,
            frame_length=frame_length,
            tenant_id="acme",
        )
        for i in range(count)
    ]


def test_max_records_keeps_newest_suffix():
    policy = RetentionPolicy(max_records=3)
    assert policy.plan(entries(10)) == 7
    assert policy.plan(entries(3)) is None
    assert policy.plan(entries(2)) is None
    assert policy.plan([]) is None


def test_max_bytes_keeps_what_fits():
    policy = RetentionPolicy(max_bytes=250)
    # 10 x 100B frames, 250B budget: newest two fit whole, the
    # third would exceed, so keep from offset 8.
    assert policy.plan(entries(10)) == 8
    assert RetentionPolicy(max_bytes=10_000).plan(entries(10)) is None


def test_newest_record_always_kept_even_if_oversized():
    policy = RetentionPolicy(max_bytes=10)
    assert policy.plan(entries(5, frame_length=100)) == 4


def test_both_limits_take_the_stricter():
    policy = RetentionPolicy(max_records=8, max_bytes=250)
    assert policy.plan(entries(10)) == 8  # bytes bind harder
    policy = RetentionPolicy(max_records=2, max_bytes=10_000)
    assert policy.plan(entries(10)) == 8  # records bind harder


def test_plan_respects_existing_offset_gaps():
    # After a previous compaction offsets start at 7, not 0.
    policy = RetentionPolicy(max_records=2)
    assert policy.plan(entries(5, first_offset=7)) == 10


@pytest.mark.parametrize(
    "kwargs",
    [{}, {"max_records": 0}, {"max_bytes": 0}, {"max_records": -5}],
)
def test_invalid_policies_rejected(kwargs):
    with pytest.raises(ValueError):
        RetentionPolicy(**kwargs)
