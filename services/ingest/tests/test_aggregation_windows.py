"""Window assignment: epoch-aligned, half-open, validated."""
import pytest

from app.aggregation import HoppingWindows, TumblingWindows, Window
from app.aggregation.errors import InvalidEventError, InvalidWindowConfigError


def test_tumbling_assigns_containing_window():
    assigner = TumblingWindows(60_000)
    assert assigner.assign(0) == (Window(0, 60_000),)
    assert assigner.assign(59_999) == (Window(0, 60_000),)
    assert assigner.assign(90_000) == (Window(60_000, 120_000),)


def test_tumbling_boundary_event_starts_the_next_window():
    # Half-open [start, end): an event exactly on a boundary belongs
    # to the window starting there, never to both.
    assigner = TumblingWindows(60_000)
    assert assigner.assign(60_000) == (Window(60_000, 120_000),)
    assert assigner.assign(120_000) == (Window(120_000, 180_000),)


def test_tumbling_windows_tile_without_gaps_or_overlap():
    assigner = TumblingWindows(10_000)
    windows = [assigner.assign(ts)[0] for ts in range(0, 100_000, 7_777)]
    for window in windows:
        assert window.start_ms % 10_000 == 0
        assert window.duration_ms == 10_000
        assert window.contains(window.start_ms)
        assert not window.contains(window.end_ms)


def test_tumbling_is_epoch_aligned_not_first_event_aligned():
    # Two independent assigners (two workers, or a restart) must
    # agree on window identity for the same event time.
    assert TumblingWindows(60_000).assign(123_456) == \
        TumblingWindows(60_000).assign(123_456) == (Window(120_000, 180_000),)


@pytest.mark.parametrize("bad_size", [0, -1, True, 1.5, "60000", None])
def test_tumbling_rejects_bad_sizes(bad_size):
    with pytest.raises(InvalidWindowConfigError):
        TumblingWindows(bad_size)


@pytest.mark.parametrize("bad_ts", [-1, True, 1.5, "0", None])
def test_assign_rejects_bad_event_times(bad_ts):
    with pytest.raises(InvalidEventError):
        TumblingWindows(60_000).assign(bad_ts)
    with pytest.raises(InvalidEventError):
        HoppingWindows(60_000, 10_000).assign(bad_ts)


def test_hopping_assigns_every_overlapping_window():
    # 5-minute windows hopping every minute: an event in minute 10
    # belongs to the five windows starting in minutes 6..10.
    assigner = HoppingWindows(size_ms=300_000, hop_ms=60_000)
    windows = assigner.assign(600_000)
    assert windows == tuple(
        Window(start, start + 300_000)
        for start in (360_000, 420_000, 480_000, 540_000, 600_000)
    )


def test_hopping_event_just_before_boundary_skips_the_next_window():
    assigner = HoppingWindows(size_ms=300_000, hop_ms=60_000)
    windows = assigner.assign(599_999)
    assert windows[-1] == Window(540_000, 840_000)
    assert all(w.contains(599_999) for w in windows)


def test_hopping_with_hop_equal_to_size_is_tumbling():
    hopping = HoppingWindows(size_ms=60_000, hop_ms=60_000)
    tumbling = TumblingWindows(60_000)
    for ts in (0, 1, 59_999, 60_000, 123_456):
        assert hopping.assign(ts) == tumbling.assign(ts)


def test_hopping_windows_can_start_before_the_epoch():
    # Epoch alignment is arithmetic, not a clamp: the window
    # [−240s, 60s) genuinely contains t=10s. Clamping it to start
    # at 0 would invent a window no other worker agrees on.
    assigner = HoppingWindows(size_ms=300_000, hop_ms=60_000)
    windows = assigner.assign(10_000)
    assert windows[0] == Window(-240_000, 60_000)
    assert windows[-1] == Window(0, 300_000)
    assert len(windows) == 5


def test_hopping_rejects_hop_larger_than_size():
    # A hop larger than the size leaves gaps where events fall into
    # no window at all — silent data loss, rejected at config time.
    with pytest.raises(InvalidWindowConfigError):
        HoppingWindows(size_ms=60_000, hop_ms=120_000)


@pytest.mark.parametrize("bad_hop", [0, -5, True, 2.5, "1000"])
def test_hopping_rejects_bad_hops(bad_hop):
    with pytest.raises(InvalidWindowConfigError):
        HoppingWindows(size_ms=60_000, hop_ms=bad_hop)


def test_hopping_rejects_absurd_fan_out():
    # size in ms, hop accidentally in "1": one event would fan out
    # into 86.4M window states. Fail at construction, not on data.
    with pytest.raises(InvalidWindowConfigError):
        HoppingWindows(size_ms=86_400_000, hop_ms=1)


def test_window_rejects_empty_and_inverted_ranges():
    with pytest.raises(InvalidWindowConfigError):
        Window(60_000, 60_000)
    with pytest.raises(InvalidWindowConfigError):
        Window(120_000, 60_000)
    with pytest.raises(InvalidWindowConfigError):
        Window(True, 60_000)


def test_window_is_frozen_and_orderable():
    window = Window(0, 60_000)
    with pytest.raises(Exception):
        window.start_ms = 1  # type: ignore[misc]
    assert Window(0, 60_000) < Window(60_000, 120_000)
