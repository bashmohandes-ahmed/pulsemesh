"""Reference client tracing: every attempt carries a request id
and a traceparent span; retries are new spans under one trace."""
import pytest

from app.client import PulseMeshClient
from app.observability.context import parse_traceparent

CALLER_TRACEPARENT = (
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
)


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
    def __init__(self, responses):
        self.responses = list(responses)
        self.requests = []

    def __call__(self, method, url, headers, body):
        self.requests.append((method, url, headers, body))
        return self.responses.pop(0)


def make_client(transport, **over):
    return PulseMeshClient(
        base_url="http://ingest.test",
        transport=transport,
        sleep=lambda _seconds: None,
        **over,
    )


def test_every_attempt_carries_ids():
    transport = FakeTransport([(202, {}, accepted_body(events(1)))])
    report = make_client(transport).send_events(events(1))
    headers = transport.requests[0][2]
    assert headers["X-Request-ID"]
    parsed = parse_traceparent(headers["traceparent"])
    assert parsed is not None
    assert report.request_ids == [headers["X-Request-ID"]]


def test_caller_trace_continues_with_child_spans():
    transport = FakeTransport([
        (503, {"Retry-After": "0"}, {"detail": "saturated"}),
        (202, {}, accepted_body(events(1))),
    ])
    make_client(
        transport, traceparent=CALLER_TRACEPARENT
    ).send_events(events(1))
    spans = []
    for _method, _url, headers, _body in transport.requests:
        parsed = parse_traceparent(headers["traceparent"])
        assert parsed.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
        spans.append(parsed.parent_span_id)
    # Each attempt is its own span, neither is the caller's span.
    assert len(set(spans)) == 2
    assert "00f067aa0ba902b7" not in spans


def test_retries_get_fresh_request_ids_one_trace():
    transport = FakeTransport([
        (503, {"Retry-After": "0"}, {"detail": "saturated"}),
        (202, {}, accepted_body(events(1))),
    ])
    report = make_client(
        transport, request_id="caller-req-1234"
    ).send_events(events(1))
    sent_ids = [r[2]["X-Request-ID"] for r in transport.requests]
    # Caller id names the first attempt only; the retry is a
    # distinct request server-side and gets its own id.
    assert sent_ids[0] == "caller-req-1234"
    assert sent_ids[1] != "caller-req-1234"
    traces = {
        parse_traceparent(r[2]["traceparent"]).trace_id
        for r in transport.requests
    }
    assert len(traces) == 1
    assert report.request_ids == sent_ids


def test_server_echoed_request_id_wins_in_report():
    transport = FakeTransport([(
        202,
        {"x-request-id": "server-side-id-99"},
        accepted_body(events(1)),
    )])
    report = make_client(transport).send_events(events(1))
    assert report.request_ids == ["server-side-id-99"]


def test_chunks_share_one_trace():
    transport = FakeTransport([
        (202, {}, accepted_body(events(2))),
        (202, {}, accepted_body(events(1))),
    ])
    make_client(transport, batch_size=2).send_events(events(3))
    traces = {
        parse_traceparent(r[2]["traceparent"]).trace_id
        for r in transport.requests
    }
    assert len(traces) == 1


@pytest.mark.parametrize("over", [
    {"traceparent": "garbage"},
    {"traceparent": "00-" + "0" * 32 + "-" + "a" * 16 + "-01"},
    {"request_id": "has space-1234"},
    {"request_id": "x"},
])
def test_invalid_caller_ids_rejected_at_construction(over):
    # Failing here beats the server silently replacing the id and
    # correlation being lost without anyone noticing.
    with pytest.raises(ValueError):
        make_client(FakeTransport([]), **over)
