"""Batch processor semantics: partial failure is the whole point."""
from dataclasses import dataclass

from app.batching import (
    BatchProcessor,
    ItemRejected,
    ItemStatus,
    http_status_for,
)
from app.eventlog.errors import AppendFailedError, RecordTooLargeError


@dataclass
class Outcome:
    offset: int
    duplicate: bool = False


def make_processor(append=None, validate=None):
    stored = []

    def default_append(event):
        stored.append(event)
        return Outcome(offset=len(stored) - 1)

    processor = BatchProcessor(
        validate=validate or (lambda raw: raw),
        append=append or default_append,
    )
    return processor, stored


def test_all_accepted_in_request_order_with_offsets():
    processor, stored = make_processor()
    outcome = processor.process([{"n": 1}, {"n": 2}, {"n": 3}])
    assert [r.status for r in outcome.results] == [ItemStatus.accepted] * 3
    assert [r.offset for r in outcome.results] == [0, 1, 2]
    assert outcome.summary() == {
        "received": 3,
        "accepted": 3,
        "duplicates": 0,
        "rejected": 0,
        "errors": 0,
        "not_attempted": 0,
    }
    assert http_status_for(outcome) == 202


def test_one_bad_item_does_not_sink_its_neighbours():
    def validate(raw):
        if raw.get("bad"):
            raise ItemRejected("validation", "kind: bad value")
        return raw

    processor, stored = make_processor(validate=validate)
    outcome = processor.process([{"n": 1}, {"bad": True}, {"n": 2}])
    statuses = [r.status for r in outcome.results]
    assert statuses == [
        ItemStatus.accepted,
        ItemStatus.rejected,
        ItemStatus.accepted,
    ]
    assert outcome.results[1].error_code == "validation"
    assert len(stored) == 2
    assert http_status_for(outcome) == 202


def test_all_rejected_is_422_not_202():
    def validate(raw):
        raise ItemRejected("validation", "nope")

    processor, _ = make_processor(validate=validate)
    outcome = processor.process([{}, {}])
    assert outcome.rejected == 2
    assert http_status_for(outcome) == 422


def test_duplicates_report_the_original_offset():
    processor, _ = make_processor(
        append=lambda event: Outcome(offset=41, duplicate=True)
    )
    outcome = processor.process([{"n": 1}])
    result = outcome.results[0]
    assert result.status is ItemStatus.duplicate
    assert result.offset == 41
    assert outcome.stored_or_duplicate == 1


def test_storage_failure_stops_the_batch_and_marks_the_rest():
    calls = []

    def append(event):
        calls.append(event)
        if len(calls) == 2:
            raise AppendFailedError("disk on fire")
        return Outcome(offset=len(calls) - 1)

    processor, _ = make_processor(append=append)
    outcome = processor.process([{"n": i} for i in range(5)])
    assert [r.status for r in outcome.results] == [
        ItemStatus.accepted,
        ItemStatus.error,
        ItemStatus.not_attempted,
        ItemStatus.not_attempted,
        ItemStatus.not_attempted,
    ]
    assert outcome.results[1].error_code == "storage"
    assert len(calls) == 2  # never hammered the failing log
    # Something was stored, so the client gets 202 + per-item truth,
    # not a 5xx that implies the whole batch was lost.
    assert http_status_for(outcome) == 202


def test_storage_failure_with_nothing_stored_is_503():
    def append(event):
        raise AppendFailedError("disk on fire")

    processor, _ = make_processor(append=append)
    outcome = processor.process([{"n": 1}, {"n": 2}])
    assert outcome.errors == 1 and outcome.not_attempted == 1
    assert http_status_for(outcome) == 503


def test_oversized_item_is_rejected_and_processing_continues():
    def append(event):
        if event.get("big"):
            raise RecordTooLargeError(size=2_000_000, limit=1_048_576)
        return Outcome(offset=0)

    processor, _ = make_processor(append=append)
    outcome = processor.process([{"big": True}, {"n": 1}])
    assert outcome.results[0].status is ItemStatus.rejected
    assert outcome.results[0].error_code == "too_large"
    assert outcome.results[1].status is ItemStatus.accepted


def test_result_dicts_omit_absent_fields():
    processor, _ = make_processor()
    accepted = processor.process([{"n": 1}]).results[0].as_dict()
    assert accepted == {"index": 0, "status": "accepted", "offset": 0}
