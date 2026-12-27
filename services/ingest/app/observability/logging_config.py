"""Logging setup: one handler, configured once at app startup.

Everything logs through the ``pulsemesh`` logger tree
(``pulsemesh.ingest``, ``pulsemesh.ingest.access``, ...) and this
module attaches exactly one handler to its root, writing to
stderr — the container/systemd convention: the platform captures
the stream, the process never manages log files, rotation, or
shipping. ``propagate`` is off so lines are not duplicated by
whatever the embedding process (uvicorn, pytest) configured on the
root logger.

``configure_logging`` is idempotent: building a second app (tests
do this constantly) replaces our handler instead of stacking
another one, which is the usual way test runs end up printing
every line five times.
"""
from __future__ import annotations

import logging
import sys
from typing import TextIO

from app.config import Settings
from app.observability.formatter import JsonLogFormatter, TextLogFormatter

ROOT_LOGGER_NAME = "pulsemesh"
APP_LOGGER_NAME = "pulsemesh.ingest"
ACCESS_LOGGER_NAME = "pulsemesh.ingest.access"

# Marks the handler this module owns, so reconfiguration replaces
# it and never touches handlers other code attached (pytest's
# caplog, an embedder's sink).
_HANDLER_MARK = "_pulsemesh_owned"


def configure_logging(
    settings: Settings, stream: TextIO | None = None
) -> logging.Logger:
    """Apply level/format/service from settings; return the app
    logger. ``stream`` is injectable so tests can capture formatted
    output without touching global state beyond this logger tree."""
    formatter: logging.Formatter
    if settings.log_format == "text":
        formatter = TextLogFormatter(settings.service_name)
    else:
        formatter = JsonLogFormatter(settings.service_name)

    handler = logging.StreamHandler(stream or sys.stderr)
    handler.setFormatter(formatter)
    setattr(handler, _HANDLER_MARK, True)

    root = logging.getLogger(ROOT_LOGGER_NAME)
    for existing in list(root.handlers):
        if getattr(existing, _HANDLER_MARK, False):
            root.removeHandler(existing)
            existing.close()
    root.addHandler(handler)
    root.setLevel(settings.log_level)
    root.propagate = False
    return logging.getLogger(APP_LOGGER_NAME)


def access_logger() -> logging.Logger:
    return logging.getLogger(ACCESS_LOGGER_NAME)


def app_logger() -> logging.Logger:
    return logging.getLogger(APP_LOGGER_NAME)
