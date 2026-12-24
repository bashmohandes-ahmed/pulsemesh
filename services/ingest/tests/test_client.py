"""Reference client: chunking, Retry-After, partial-result retries."""
import pytest

from app.client import IngestError, PulseMeshClient, parse_retry_after


def events(n):
    return [{"tenant_id": "acme", "name": f"e{i}"} for i in range(n)]


def accepted_body(chunk):
    return {
        "summary": {"received": len(chunk), "accepted": len(chunk)},
        "results": [
            {"index": i, "status": "accepted", "offset": i}
            for i in range(len(chunk))
        ],
    }


class FakeTransport:
    """Scripted responses; records every request body."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.requests = []

    def __call__(self, method, url, headers, body):
        self.requests.append((method, url, headers, body))
        return self.responses.pop(0)


def make_client(transport, **over):
    sleeps = []
    client = PulseMeshClient(
        base_url="http://ingest.test/",
        api_key="pm_live_x",
        transport=transport,
        sleep=sleeps.append,
        **over,
    )
    return client, sleeps


def test_chunks_and_assigns_stable_idempotency_keys():
    transport = FakeTransport([
        (202, {}, accepted_body(events(2))),
        (202, {}, accepted_body(events(1))),
    ])
    client, _ = make_client(transport, batch_size=2)
    report = client.send_events(events(3))
    assert report.accepted == 3 and report.requests == 2
    sent = [r[3]["events"] for r in transport.requests]
    assert [len(chunk) for chunk in sent] == [2, 1]
    keys = [e["idempotency_key"] for chunk in sent for e in chunk]
    assert all(keys) and len(set(keys)) == 3
    assert transport.requests[0][2]["X-API-Key"] == "pm_live_x"
    assert transport.requests[0][1].endswith("/v1/events/batch")


def test_existing_idempotency_keys_are_preserved():
    transport = FakeTransport([(202, {}, accepted_body(events(1)))])
    client, _ = make_client(transport)
    client.send_events([{"name": "e", "idempotency_key": "mine"}])
    assert transport.requests[0][3]["events"][0][
        "idempotency_key"
    ] == "mine"


def test_503_waits_retry_after_then_resends_same_keys():
    transport = FakeTransport([
        (503, {"Retry-After": "2"}, {"detail": "saturated"}),
        (202, {}, accepted_body(events(1))),
    ])
    client, sleeps = make_client(transport)
    report = client.send_events(events(1))
    assert report.accepted == 1 and report.requests == 2
    assert sleeps == [2.0]
    first = transport.requests[0][3]["events"][0]["idempotency_key"]
    second = transport.requests[1][3]["events"][0]["idempotency_key"]
    assert first == second  # retry cannot double-store


def test_retry_after_is_capped():
    transport = FakeTransport([
        (429, {"retry-after": "3600"}, {"detail": "slow down"}),
        (202, {}, accepted_body(events(1))),
    ])
    client, sleeps = make_client(transport, max_retry_wait_seconds=30)
    client.send_events(events(1))
    assert sleeps == [30.0]


def test_partial_result_retries_only_unacknowledged_items():
    partial = {
        "results": [
            {"index": 0, "status": "accepted", "offset": 0},
            {"index": 1, "status": "rejected",
             "error_code": "validation", "error": "kind: bad"},
            {"index": 2, "status": "error", "error_code": "storage"},
            {"index": 3, "status": "not_attempted"},
        ]
    }
    transport = FakeTransport([
        (202, {}, partial),
        (202, {}, accepted_body(events(2))),
    ])
    client, _ = make_client(transport)
    report = client.send_events(events(4))
    assert report.accepted == 3
    assert len(report.rejected) == 1
    assert report.rejected[0][1] == "validation"
    resent = transport.requests[1][3]["events"]
    assert [e["name"] for e in resent] == ["e2", "e3"]


def test_giving_up_returns_pending_events_with_keys():
    transport = FakeTransport([
        (503, {"Retry-After": "1"}, {"detail": "saturated"}),
        (503, {"Retry-After": "1"}, {"detail": "saturated"}),
    ])
    client, _ = make_client(transport, max_attempts=2)
    with pytest.raises(IngestError) as excinfo:
        client.send_events(events(2))
    assert len(excinfo.value.pending) == 2
    assert all(e["idempotency_key"] for e in excinfo.value.pending)


def test_auth_failure_is_not_retried():
    transport = FakeTransport([(401, {}, {"detail": "invalid API key"})])
    client, sleeps = make_client(transport)
    with pytest.raises(IngestError):
        client.send_events(events(1))
    assert len(transport.requests) == 1 and sleeps == []


@pytest.mark.parametrize(
    "headers,expected",
    [
        ({"Retry-After": "3"}, 3.0),
        ({"retry-after": "0"}, 0.0),
        ({"Retry-After": "soon"}, 1.0),
        ({}, 1.0),
    ],
)
def test_parse_retry_after(headers, expected):
    assert parse_retry_after(headers, default=1.0) == expected
