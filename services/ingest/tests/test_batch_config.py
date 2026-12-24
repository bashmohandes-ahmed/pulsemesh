"""Batch/backpressure configuration: defaults, env, fail-loud ranges."""
import pytest

from app.config import Settings, load_settings


def test_defaults_when_unset():
    settings = load_settings({})
    assert settings.batch_max_events == 500
    assert settings.batch_max_bytes == 4 * 1024 * 1024
    assert settings.ingest_max_inflight == 32
    assert settings.ingest_max_queue == 64
    assert settings.ingest_queue_wait_ms == 250


def test_env_overrides_are_parsed():
    settings = load_settings({
        "PULSEMESH_BATCH_MAX_EVENTS": "100",
        "PULSEMESH_BATCH_MAX_BYTES": "1048576",
        "PULSEMESH_INGEST_MAX_INFLIGHT": "8",
        "PULSEMESH_INGEST_MAX_QUEUE": "0",
        "PULSEMESH_INGEST_QUEUE_WAIT_MS": "0",
    })
    assert settings.batch_max_events == 100
    assert settings.batch_max_bytes == 1048576
    assert settings.ingest_max_inflight == 8
    assert settings.ingest_max_queue == 0
    assert settings.ingest_queue_wait_ms == 0


@pytest.mark.parametrize(
    "env",
    [
        {"PULSEMESH_BATCH_MAX_EVENTS": "0"},
        {"PULSEMESH_BATCH_MAX_EVENTS": "10001"},
        {"PULSEMESH_BATCH_MAX_EVENTS": "many"},
        {"PULSEMESH_BATCH_MAX_EVENTS": "1.5"},
        {"PULSEMESH_BATCH_MAX_BYTES": "512"},
        {"PULSEMESH_INGEST_MAX_INFLIGHT": "0"},
        {"PULSEMESH_INGEST_MAX_QUEUE": "-1"},
        {"PULSEMESH_INGEST_QUEUE_WAIT_MS": "60001"},
    ],
)
def test_out_of_range_or_malformed_env_fails_startup(env):
    with pytest.raises(ValueError) as excinfo:
        load_settings(env)
    # The error names the variable so an operator can find the typo.
    assert next(iter(env)) in str(excinfo.value)


def test_direct_settings_construction_is_validated_too():
    with pytest.raises(ValueError):
        Settings(entries=(), auth_enabled=False, batch_max_events=0)
    with pytest.raises(ValueError):
        Settings(entries=(), auth_enabled=False, ingest_max_inflight=0)


def test_limits_apply_in_developer_mode_too():
    # No API keys configured must not silently drop the limits.
    settings = load_settings({"PULSEMESH_BATCH_MAX_EVENTS": "5"})
    assert settings.auth_enabled is False
    assert settings.batch_max_events == 5
