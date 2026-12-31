"""Event-time window assignment: tumbling and hopping windows.

Windows are half-open intervals ``[start_ms, end_ms)`` aligned to the
Unix epoch, in integer milliseconds — the same unit and origin as
the ingest schema's ``ts_ms``, so an event's timestamp needs no
conversion on its way in. Half-open matters: an event exactly on a
boundary belongs to the window that *starts* there, never to both,
and adjacent tumbling windows tile the timeline with no gap and no
overlap. Epoch alignment (rather than "first event starts the
window") means every worker, restart and replay assigns the same
event to the same window, which is what makes window identity
``(key, start, end)`` usable as an idempotency key downstream.

Only fixed-size windows exist here. Session windows and per-key
window sizes are deliberately absent until a consumer needs them;
a smaller contract is easier to keep honest.
"""
from __future__ import annotations

from dataclasses import dataclass

from .errors import InvalidWindowConfigError, InvalidEventError

# A hopping window with size/hop in the millions would fan one event
# out into millions of window states — a config typo (size in ms,
# hop in seconds) turning into an out-of-memory kill. Cap the fan-out
# at construction time, where the mistake is still cheap to report.
MAX_WINDOWS_PER_EVENT = 10_000


def _require_positive_int(name: str, value: object) -> int:
    # bool is an int subclass; True as a window size is a bug in the
    # caller, not a 1 ms window, so reject it rather than route on it.
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise InvalidWindowConfigError(
            f"{name} must be a positive int (milliseconds), got {value!r}"
        )
    return value


def _require_event_time_ms(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidEventError(
            f"event_time_ms must be a non-negative int (epoch ms), "
            f"got {value!r}"
        )
    return value


@dataclass(frozen=True, order=True)
class Window:
    """One half-open event-time window ``[start_ms, end_ms)``."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        for name, value in (("start_ms", self.start_ms), ("end_ms", self.end_ms)):
            if isinstance(value, bool) or not isinstance(value, int):
                raise InvalidWindowConfigError(
                    f"window {name} must be an int (epoch ms), got {value!r}"
                )
        if self.end_ms <= self.start_ms:
            raise InvalidWindowConfigError(
                f"window end_ms ({self.end_ms}) must be after "
                f"start_ms ({self.start_ms}); empty windows aggregate "
                f"nothing and only confuse finalisation"
            )

    @property
    def duration_ms(self) -> int:
        return self.end_ms - self.start_ms

    def contains(self, event_time_ms: int) -> bool:
        return self.start_ms <= event_time_ms < self.end_ms


class TumblingWindows:
    """Fixed, non-overlapping windows: ``[0, size), [size, 2*size), …``

    Every event lands in exactly one window. This is the right shape
    for per-minute rollups and anything that will be summed again
    downstream, because windows partition the timeline.
    """

    def __init__(self, size_ms: int) -> None:
        self._size_ms = _require_positive_int("size_ms", size_ms)

    @property
    def size_ms(self) -> int:
        return self._size_ms

    def assign(self, event_time_ms: int) -> tuple[Window, ...]:
        ts = _require_event_time_ms(event_time_ms)
        start = ts - (ts % self._size_ms)
        return (Window(start, start + self._size_ms),)

    def __repr__(self) -> str:
        return f"TumblingWindows(size_ms={self._size_ms})"


class HoppingWindows:
    """Fixed windows advancing by ``hop_ms``; windows overlap when
    ``hop_ms < size_ms``, so one event lands in several windows.

    This is the shape for "last 5 minutes, refreshed every minute"
    style aggregates. ``hop_ms == size_ms`` degenerates to tumbling.
    ``hop_ms > size_ms`` is rejected: it would leave gaps in the
    timeline where events are assigned to no window at all, i.e.
    silently dropped data. Sampling is a legitimate choice, but it
    must happen explicitly upstream, not as a side effect of window
    arithmetic.
    """

    def __init__(self, size_ms: int, hop_ms: int) -> None:
        self._size_ms = _require_positive_int("size_ms", size_ms)
        self._hop_ms = _require_positive_int("hop_ms", hop_ms)
        if self._hop_ms > self._size_ms:
            raise InvalidWindowConfigError(
                f"hop_ms ({self._hop_ms}) must not exceed size_ms "
                f"({self._size_ms}); a larger hop leaves gaps where "
                f"events fall into no window"
            )
        # Worst-case fan-out is ceil(size / hop); check it now so a
        # bad ratio fails at startup instead of on the first event.
        fan_out = -(-self._size_ms // self._hop_ms)
        if fan_out > MAX_WINDOWS_PER_EVENT:
            raise InvalidWindowConfigError(
                f"size_ms/hop_ms would assign one event to up to "
                f"{fan_out} windows (limit {MAX_WINDOWS_PER_EVENT}); "
                f"check for a units mistake"
            )

    @property
    def size_ms(self) -> int:
        return self._size_ms

    @property
    def hop_ms(self) -> int:
        return self._hop_ms

    def assign(self, event_time_ms: int) -> tuple[Window, ...]:
        ts = _require_event_time_ms(event_time_ms)
        # Latest window start at or before ts, then step backwards by
        # hop while the window still reaches past ts. Starts are
        # epoch-aligned multiples of hop_ms, same as tumbling.
        latest_start = ts - (ts % self._hop_ms)
        starts: list[int] = []
        start = latest_start
        while start + self._size_ms > ts:
            starts.append(start)
            start -= self._hop_ms
        starts.reverse()  # ascending by start, deterministic for callers
        return tuple(Window(s, s + self._size_ms) for s in starts)

    def __repr__(self) -> str:
        return f"HoppingWindows(size_ms={self._size_ms}, hop_ms={self._hop_ms})"
