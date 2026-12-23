"""PULSEMESH_EVENT_LOG / _FSYNC parsing (app.config)."""
import pytest

from app.config import DEFAULT_EVENT_LOG_PATH, Settings, load_settings


def test_unset_defaults_to_durable_file():
    settings = load_settings({})
    assert settings.event_log_path == DEFAULT_EVENT_LOG_PATH
    assert settings.event_log_fsync is True


@pytest.mark.parametrize("value", ["memory", "off", "none", "MEMORY", " Off "])
def test_memory_values_select_in_memory_log(value):
    settings = load_settings({"PULSEMESH_EVENT_LOG": value})
    assert settings.event_log_path is None


def test_explicit_path_is_used_verbatim():
    settings = load_settings(
        {"PULSEMESH_EVENT_LOG": "/var/lib/pulsemesh/events.log"}
    )
    assert settings.event_log_path == "/var/lib/pulsemesh/events.log"


def test_empty_path_fails_loudly():
    # Almost always a templating mistake; never guess durability.
    with pytest.raises(ValueError, match="set but empty"):
        load_settings({"PULSEMESH_EVENT_LOG": "  "})


@pytest.mark.parametrize(
    "value,expected",
    [("true", True), ("1", True), ("yes", True), ("on", True),
     ("false", False), ("0", False), ("no", False), ("off", False),
     ("TRUE", True)],
)
def test_fsync_boolean_parsing(value, expected):
    settings = load_settings({"PULSEMESH_EVENT_LOG_FSYNC": value})
    assert settings.event_log_fsync is expected


def test_invalid_fsync_value_fails_loudly():
    with pytest.raises(ValueError, match="not a boolean"):
        load_settings({"PULSEMESH_EVENT_LOG_FSYNC": "sometimes"})


def test_direct_settings_default_to_memory_for_hermetic_tests():
    # load_settings() is the deployment path (durable default);
    # constructing Settings by hand, as tests do, must not touch disk.
    assert Settings.disabled().event_log_path is None
    assert Settings(entries=(), auth_enabled=False).event_log_path is None


def test_event_log_config_composes_with_api_keys():
    settings = load_settings({
        "PULSEMESH_API_KEYS":
            "acme:pm_live_acme-test-key-0123456789:100:200",
        "PULSEMESH_EVENT_LOG": "memory",
    })
    assert settings.auth_enabled is True
    assert settings.event_log_path is None
