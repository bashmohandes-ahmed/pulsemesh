"""Request/trace context: validation is the security boundary —
inbound ids land in log files, so malformed ones are replaced,
never echoed."""
import re

import pytest

from app.observability.context import (
    bind_context,
    bind_tenant,
    child_traceparent,
    current_context,
    is_valid_request_id,
    new_traceparent,
    parse_traceparent,
    reset_context,
    resolve_request_id,
    start_request_context,
)

VALID_TRACEPARENT = (
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
)


@pytest.mark.parametrize("value", [
    "my-req-1234",
    "a" * 8,
    "A" * 128,
    "svc.ingest_01-abcdef",
    "0123456789abcdef0123456789abcdef",
])
def test_valid_request_ids_are_honoured(value):
    assert is_valid_request_id(value)
    assert resolve_request_id(value) == value


@pytest.mark.parametrize("value", [
    None,
    "",
    "short",
    "a" * 129,
    "has space in it",
    "newline\ninjection-1234",
    "carriage\rreturn-1234",
    "slash/segment-1234",
    "quote\"injection-12",
    "unicode-✓-1234567",
])
def test_invalid_request_ids_are_replaced_not_echoed(value):
    assert not is_valid_request_id(value)
    resolved = resolve_request_id(value)
    assert resolved != value
    assert is_valid_request_id(resolved)


def test_generated_request_ids_do_not_collide():
    ids = {resolve_request_id(None) for _ in range(100)}
    assert len(ids) == 100


def test_parse_valid_traceparent():
    parsed = parse_traceparent(VALID_TRACEPARENT)
    assert parsed.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert parsed.parent_span_id == "00f067aa0ba902b7"
    assert parsed.sampled is True


def test_parse_unsampled_flag():
    parsed = parse_traceparent(VALID_TRACEPARENT[:-2] + "00")
    assert parsed.sampled is False


@pytest.mark.parametrize("value", [
    None,
    "",
    "not-a-traceparent",
    # Uppercase hex is invalid per W3C; other systems reject it,
    # so propagating it would split the trace.
    "00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01",
    # All-zero ids are forbidden.
    "00-" + "0" * 32 + "-00f067aa0ba902b7-01",
    "00-4bf92f3577b34da6a3ce929d0e0e4736-" + "0" * 16 + "-01",
    # Version ff is forbidden; unknown versions are not guessed at.
    "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    # Wrong lengths and trailing fields.
    "00-4bf92f35-00f067aa0ba902b7-01",
    VALID_TRACEPARENT + "-extra",
    VALID_TRACEPARENT + "\n00-" + "a" * 32 + "-" + "b" * 16 + "-01",
])
def test_parse_rejects_malformed_traceparent(value):
    assert parse_traceparent(value) is None


def test_inbound_trace_continues_with_child_span():
    context = start_request_context("req-12345678", VALID_TRACEPARENT)
    assert context.request_id == "req-12345678"
    assert context.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert context.parent_span_id == "00f067aa0ba902b7"
    # Our span is fresh — never the caller's span id.
    assert context.span_id != "00f067aa0ba902b7"
    assert re.fullmatch(r"[0-9a-f]{16}", context.span_id)
    assert context.traceparent() == (
        f"00-{context.trace_id}-{context.span_id}-01"
    )


def test_invalid_traceparent_starts_fresh_trace():
    context = start_request_context(None, "garbage")
    assert context.parent_span_id is None
    assert re.fullmatch(r"[0-9a-f]{32}", context.trace_id)
    assert context.trace_id != "0" * 32
    assert parse_traceparent(context.traceparent()) is not None


def test_unsampled_flag_is_honoured():
    context = start_request_context(
        None, VALID_TRACEPARENT[:-2] + "00"
    )
    assert context.sampled is False
    assert context.traceparent().endswith("-00")


def test_child_traceparent_keeps_trace_mints_span():
    child = child_traceparent(VALID_TRACEPARENT)
    parsed = parse_traceparent(child)
    assert parsed.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert parsed.parent_span_id != "00f067aa0ba902b7"


def test_child_traceparent_rejects_garbage_loudly():
    # Client-side a bad traceparent is our own bug: raise, don't
    # silently disconnect the trace.
    with pytest.raises(ValueError):
        child_traceparent("garbage")


def test_new_traceparent_is_valid_and_unique():
    values = {new_traceparent() for _ in range(50)}
    assert len(values) == 50
    assert all(parse_traceparent(v) for v in values)


def test_contextvar_bind_reset_and_tenant():
    assert current_context() is None
    context = start_request_context("req-12345678", None)
    token = bind_context(context)
    try:
        assert current_context() is context
        bind_tenant("acme")
        assert current_context().tenant_id == "acme"
    finally:
        reset_context(token)
    assert current_context() is None


def test_bind_tenant_without_context_is_a_noop():
    bind_tenant("acme")  # must not raise outside a request
    assert current_context() is None
