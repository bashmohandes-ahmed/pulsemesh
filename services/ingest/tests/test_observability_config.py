"""Logging config: env parsing fails loud, setup is idempotent,
and the configured format/level actually reach the output."""
import io
import json
import logging

import pytest

from app.config import Settings, load_settings
from app.observability.logging_config import configure_logging

BASE_ENV = {"PULSEMESH_EVENT_LOG": "memory"}


def test_defaults_are_json_info_ingest():
    settings = load_settings(BASE_ENV)
    assert settings.log_level == "INFO"
    assert settings.log_format == "json"
    assert settings.service_name == "ingest"


def test_env_values_are_normalised():
    settings = load_settings({
        **BASE_ENV,
        "PULSEMESH_LOG_LEVEL": "debug",
        "PULSEMESH_LOG_FORMAT": "TEXT",
        "PULSEMESH_SERVICE_NAME": "ingest-eu",
    })
    assert settings.log_level == "DEBUG"
    assert settings.log_format == "text"
    assert settings.service_name == "ingest-eu"


@pytest.mark.parametrize("env", [
    {"PULSEMESH_LOG_LEVEL": "verbose"},
    {"PULSEMESH_LOG_LEVEL": "10"},
    {"PULSEMESH_LOG_FORMAT": "yaml"},
    {"PULSEMESH_SERVICE_NAME": "has space"},
    {"PULSEMESH_SERVICE_NAME": "x" * 65},
])
def test_invalid_logging_env_fails_startup(env):
    with pytest.raises(ValueError):
        load_settings({**BASE_ENV, **env})


def test_direct_settings_construction_validates_too():
    with pytest.raises(ValueError):
        Settings(entries=(), auth_enabled=False, log_level="chatty")
    with pytest.raises(ValueError):
        Settings(entries=(), auth_enabled=False, log_format="xml")
    with pytest.raises(ValueError):
        Settings(entries=(), auth_enabled=False,
                  service_name="bad name")


def test_configure_logging_json_output_and_level():
    stream = io.StringIO()
    settings = Settings(
        entries=(), auth_enabled=False,
        log_level="WARNING", log_format="json",
        service_name="ingest-test",
    )
    logger = configure_logging(settings, stream=stream)
    logger.info("below_level_should_not_appear")
    logger.warning("disk_almost_full", extra={"event": "disk"})
    lines = stream.getvalue().strip().splitlines()
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["level"] == "WARNING"
    assert payload["service"] == "ingest-test"
    assert payload["message"] == "disk_almost_full"


def test_configure_logging_text_output():
    stream = io.StringIO()
    settings = Settings(
        entries=(), auth_enabled=False, log_format="text",
    )
    logger = configure_logging(settings, stream=stream)
    logger.info("service_started")
    line = stream.getvalue()
    assert "INFO" in line and "service_started" in line
    assert not line.lstrip().startswith("{")


def test_configure_logging_replaces_own_handler_not_stacks():
    # Building a second app must not double every log line.
    first, second = io.StringIO(), io.StringIO()
    settings = Settings(entries=(), auth_enabled=False)
    configure_logging(settings, stream=first)
    logger = configure_logging(settings, stream=second)
    logger.info("once_only")
    assert first.getvalue() == ""
    assert second.getvalue().count("once_only") == 1
    root = logging.getLogger("pulsemesh")
    owned = [h for h in root.handlers
              if getattr(h, "_pulsemesh_owned", False)]
    assert len(owned) == 1
    assert root.propagate is False
