"""Batch ingest processing with per-item results (Day 4, ADR-0004).

A batch is *not* a transaction. Telemetry senders buffer events and
flush them together; if one event in five hundred is malformed,
rejecting the other 499 forces the sender to bisect its own buffer
to find the bad one, and if the batch were all-or-nothing on
storage failure, a retry would resend events already stored.
Idempotency keys (Day 3) make per-item outcomes safe, so the
contract is:

- every item gets its own result, in request order, by index;
- validation / tenant / size failures reject that item only and
  processing continues with the next one;
- a storage failure stops the batch: that item is ``error``
  (retryable, same idempotency key), and every later item is
  ``not_attempted`` rather than hammering a log that just failed.
  Items already accepted stay accepted — their offsets are in the
  response, and a retry of the whole batch dedupes them.

This module is the pure core: the HTTP layer supplies validation
and append callables, so the semantics above are unit-testable
without FastAPI or a real log.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Protocol

from app.eventlog.errors import (
    AppendFailedError,
    LogClosedError,
    RecordTooLargeError,
)


class ItemStatus(str, Enum):
    accepted = "accepted"  # stored; offset is new
    duplicate = "duplicate"  # already stored; offset is the original
    rejected = "rejected"  # this item will never be accepted as-is
    error = "error"  # storage failed; retry with same idempotency key
    not_attempted = "not_attempted"  # skipped after a storage failure


@dataclass(frozen=True)
class ItemResult:
    index: int
    status: ItemStatus
    offset: int | None = None
    # Machine-readable reason for rejected/error items, e.g.
    # "validation", "tenant_mismatch", "too_large", "storage".
    # Clients switch on this, never on the human message.
    error_code: str | None = None
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            "index": self.index,
            "status": self.status.value,
        }
        if self.offset is not None:
            body["offset"] = self.offset
        if self.error_code is not None:
            body["error_code"] = self.error_code
            body["error"] = self.error
        return body


@dataclass(frozen=True)
class BatchOutcome:
    results: tuple[ItemResult, ...]

    def count(self, status: ItemStatus) -> int:
        return sum(1 for r in self.results if r.status is status)

    @property
    def accepted(self) -> int:
        return self.count(ItemStatus.accepted)

    @property
    def duplicates(self) -> int:
        return self.count(ItemStatus.duplicate)

    @property
    def rejected(self) -> int:
        return self.count(ItemStatus.rejected)

    @property
    def errors(self) -> int:
        return self.count(ItemStatus.error)

    @property
    def not_attempted(self) -> int:
        return self.count(ItemStatus.not_attempted)

    @property
    def stored_or_duplicate(self) -> int:
        """Items the client may drop from its buffer for good."""
        return self.accepted + self.duplicates

    def summary(self) -> dict[str, int]:
        return {
            "received": len(self.results),
            "accepted": self.accepted,
            "duplicates": self.duplicates,
            "rejected": self.rejected,
            "errors": self.errors,
            "not_attempted": self.not_attempted,
        }


class ItemRejected(Exception):
    """Raised by the validation callable to reject one item.

    Carries a stable ``code`` for clients and a human ``message``.
    The message must never echo secrets; validation errors are
    summarised by the caller before they get here.
    """

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class AppendOutcome(Protocol):
    offset: int
    duplicate: bool


# validate(raw_item) -> event dict ready to store, or raise ItemRejected
ValidateFn = Callable[[Any], dict[str, Any]]
# append(event_dict) -> outcome with .offset/.duplicate; may raise
# RecordTooLargeError / AppendFailedError / LogClosedError
AppendFn = Callable[[dict[str, Any]], AppendOutcome]


@dataclass
class BatchProcessor:
    """Applies the per-item contract to one batch, in order.

    Order matters: offsets are assigned in request order, so a
    sender replaying its buffer sees its own events in the order it
    sent them (per batch; concurrent batches interleave freely).
    """

    validate: ValidateFn
    append: AppendFn

    def process(self, items: list[Any]) -> BatchOutcome:
        results: list[ItemResult] = []
        storage_failed = False
        for index, raw in enumerate(items):
            if storage_failed:
                results.append(
                    ItemResult(index, ItemStatus.not_attempted)
                )
                continue
            try:
                event = self.validate(raw)
            except ItemRejected as exc:
                results.append(
                    ItemResult(
                        index,
                        ItemStatus.rejected,
                        error_code=exc.code,
                        error=exc.message,
                    )
                )
                continue
            try:
                outcome = self.append(event)
            except RecordTooLargeError:
                results.append(
                    ItemResult(
                        index,
                        ItemStatus.rejected,
                        error_code="too_large",
                        error="event exceeds maximum stored size",
                    )
                )
            except (AppendFailedError, LogClosedError):
                # Same promise as the single-event 503: unknown
                # whether this frame landed, retry with the same
                # idempotency key and dedupe resolves it. Stop
                # here — a failing log will fail the next item too,
                # and each attempt costs an fsync timeout.
                storage_failed = True
                results.append(
                    ItemResult(
                        index,
                        ItemStatus.error,
                        error_code="storage",
                        error=(
                            "event log unavailable; retry this item "
                            "with the same idempotency key"
                        ),
                    )
                )
            else:
                results.append(
                    ItemResult(
                        index,
                        ItemStatus.duplicate
                        if outcome.duplicate
                        else ItemStatus.accepted,
                        offset=outcome.offset,
                    )
                )
        return BatchOutcome(results=tuple(results))


def http_status_for(outcome: BatchOutcome) -> int:
    """Overall status for a processed batch.

    - 202 if at least one item was stored or deduped, even when
      others were rejected or a later item hit a storage error:
      the batch partially succeeded and the per-item results say
      exactly what to retry or drop. Answering 5xx here would make
      naive clients retry accepted items (harmless, thanks to
      dedupe, but wasteful) and, worse, might make them treat
      stored events as lost.
    - 503 if nothing was stored and storage failed: the whole
      batch is retryable as-is.
    - 422 if every item was rejected: nothing stored, retrying
      unchanged will never succeed.
    """
    if outcome.stored_or_duplicate > 0:
        return 202
    if outcome.errors > 0 or outcome.not_attempted > 0:
        return 503
    return 422
