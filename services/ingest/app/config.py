"""Settings for the ingest service, read from the environment.

API keys are configured with a single variable:

    PULSEMESH_API_KEYS="acme:pm_live_...:100:200,globex:pm_live_...:10:20"

Each comma-separated entry is ``tenant:key:rate_per_sec:burst``.
Keeping keys in the environment (injected by the deploy platform's
secret store) means no credential ever lands in the repo, and
rotating a key is a config change plus a restart — see
docs/authentication.md.

If the variable is unset or empty, authentication is disabled.
That is a deliberate developer mode for local runs and tests, never
a production posture: /healthz reports ``auth_enabled`` so a
misconfigured deployment is visible instead of silent.

The durable event log (Day 3, ADR-0003) is configured with:

    PULSEMESH_EVENT_LOG=/var/lib/pulsemesh/events.log
    PULSEMESH_EVENT_LOG_FSYNC=true

Unset, the log defaults to ``data/pulsemesh-events.log`` relative to
the working directory — durable by default, because an ingest
service that forgets acknowledged events on restart is broken, not
simple. ``memory``/``off``/``none`` selects the in-memory log for
tests and local development; /healthz then reports
``event_log.durable: false`` out loud. FSYNC=false trades the
no-acknowledged-loss guarantee for throughput and exists for load
testing (Day 5), not production.

Batching and backpressure (Day 4, ADR-0004) are configured with:

    PULSEMESH_BATCH_MAX_EVENTS=500        # items per batch request
    PULSEMESH_BATCH_MAX_BYTES=4194304     # raw request body ceiling
    PULSEMESH_INGEST_MAX_INFLIGHT=32      # concurrent writes admitted
    PULSEMESH_INGEST_MAX_QUEUE=64         # writes allowed to wait
    PULSEMESH_INGEST_QUEUE_WAIT_MS=250    # how long a queued write waits

The defaults bound one process to work it can actually fsync;
raising them without load numbers (Day 5) trades explicit 503s for
invisible queueing, which is the failure ADR-0004 exists to avoid.

Logging (Day 6, ADR-0006) is configured with:

    PULSEMESH_LOG_LEVEL=INFO        # DEBUG/INFO/WARNING/ERROR/CRITICAL
    PULSEMESH_LOG_FORMAT=json       # json (production) or text (local)
    PULSEMESH_SERVICE_NAME=ingest   # stamped on every log line

JSON is the default because log lines are filtered by machines
before they are read by humans; text exists for a terminal. See
docs/observability.md for the field contract.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Mapping

from app.tenants import Tenant

ENV_API_KEYS = "PULSEMESH_API_KEYS"
ENV_EVENT_LOG = "PULSEMESH_EVENT_LOG"
ENV_EVENT_LOG_FSYNC = "PULSEMESH_EVENT_LOG_FSYNC"
ENV_BATCH_MAX_EVENTS = "PULSEMESH_BATCH_MAX_EVENTS"
ENV_BATCH_MAX_BYTES = "PULSEMESH_BATCH_MAX_BYTES"
ENV_INGEST_MAX_INFLIGHT = "PULSEMESH_INGEST_MAX_INFLIGHT"
ENV_INGEST_MAX_QUEUE = "PULSEMESH_INGEST_MAX_QUEUE"
ENV_INGEST_QUEUE_WAIT_MS = "PULSEMESH_INGEST_QUEUE_WAIT_MS"
ENV_LOG_LEVEL = "PULSEMESH_LOG_LEVEL"
ENV_LOG_FORMAT = "PULSEMESH_LOG_FORMAT"
ENV_SERVICE_NAME = "PULSEMESH_SERVICE_NAME"
ENV_AGGREGATION_WINDOW_MS = "PULSEMESH_AGGREGATION_WINDOW_MS"
ENV_ALLOWED_LATENESS_MS = "PULSEMESH_ALLOWED_LATENESS_MS"

LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
LOG_FORMATS = ("json", "text")
DEFAULT_LOG_LEVEL = "INFO"
DEFAULT_LOG_FORMAT = "json"
DEFAULT_SERVICE_NAME = "ingest"
# Service names land on every log line and in metric labels later;
# keep them to the same log-safe alphabet as tenant ids.
_SERVICE_NAME_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

# Defaults and the ranges validation accepts. The ceilings exist so
# a typo (an extra zero) fails startup instead of silently removing
# the bound the setting was supposed to provide.
DEFAULT_BATCH_MAX_EVENTS = 500
DEFAULT_BATCH_MAX_BYTES = 4 * 1024 * 1024
DEFAULT_INGEST_MAX_INFLIGHT = 32
DEFAULT_INGEST_MAX_QUEUE = 64
DEFAULT_INGEST_QUEUE_WAIT_MS = 250
DEFAULT_AGGREGATION_WINDOW_MS = 60_000
DEFAULT_ALLOWED_LATENESS_MS = 30_000

DEFAULT_EVENT_LOG_PATH = "data/pulsemesh-events.log"
_MEMORY_VALUES = {"memory", "off", "none"}
_TRUE_VALUES = {"1", "true", "yes", "on"}
_FALSE_VALUES = {"0", "false", "no", "off"}

# Tenant ids appear in event payloads too (max 64 chars there), so
# keep the same shape here and reject anything that would need
# escaping in logs, URLs or metric labels.
_TENANT_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

# Generated keys are ~51 chars (see app.security.generate_api_key).
# The floor exists so nobody ships "acme:secret:..." to production.
_MIN_KEY_LENGTH = 16


@dataclass(frozen=True)
class TenantKeyEntry:
    """One configured API key. The plaintext key lives only here,
    in memory, until app.security hashes it at startup."""

    tenant: Tenant
    key: str


@dataclass(frozen=True)
class Settings:
    entries: tuple[TenantKeyEntry, ...]
    auth_enabled: bool
    # None = in-memory log. The dataclass default is memory so tests
    # constructing Settings directly stay hermetic; load_settings()
    # (the deployment path) defaults to a durable file instead.
    event_log_path: str | None = None
    event_log_fsync: bool = True
    batch_max_events: int = DEFAULT_BATCH_MAX_EVENTS
    batch_max_bytes: int = DEFAULT_BATCH_MAX_BYTES
    ingest_max_inflight: int = DEFAULT_INGEST_MAX_INFLIGHT
    ingest_max_queue: int = DEFAULT_INGEST_MAX_QUEUE
    ingest_queue_wait_ms: int = DEFAULT_INGEST_QUEUE_WAIT_MS
    log_level: str = DEFAULT_LOG_LEVEL
    log_format: str = DEFAULT_LOG_FORMAT
    service_name: str = DEFAULT_SERVICE_NAME
    # Day 13 pipeline: tumbling window size and the watermark lag
    # (how far event time must move past a window end before it
    # finalises into the query store).
    aggregation_window_ms: int = DEFAULT_AGGREGATION_WINDOW_MS
    allowed_lateness_ms: int = DEFAULT_ALLOWED_LATENESS_MS

    def __post_init__(self) -> None:
        # These two must agree: auth on with no keys would lock out
        # every client, auth off with keys configured would silently
        # ignore them. Both are operator mistakes worth failing on.
        if self.auth_enabled != bool(self.entries):
            raise ValueError(
                "auth_enabled must be True exactly when API keys are "
                "configured"
            )
        # Validate here, not only in load_settings, so tests and
        # embedders constructing Settings directly get the same
        # fail-loud behaviour as a misconfigured deployment.
        _check_range("batch_max_events", self.batch_max_events, 1, 10_000)
        _check_range(
            "batch_max_bytes", self.batch_max_bytes, 1024, 64 * 1024 * 1024
        )
        _check_range("ingest_max_inflight", self.ingest_max_inflight, 1, 1024)
        _check_range("ingest_max_queue", self.ingest_max_queue, 0, 100_000)
        _check_range(
            "ingest_queue_wait_ms", self.ingest_queue_wait_ms, 0, 60_000
        )
        _check_range(
            "aggregation_window_ms", self.aggregation_window_ms,
            1_000, 86_400_000,
        )
        _check_range(
            "allowed_lateness_ms", self.allowed_lateness_ms,
            0, 86_400_000,
        )
        if self.log_level not in LOG_LEVELS:
            raise ValueError(
                f"log_level must be one of {', '.join(LOG_LEVELS)}, "
                f"got {self.log_level!r}"
            )
        if self.log_format not in LOG_FORMATS:
            raise ValueError(
                f"log_format must be one of {', '.join(LOG_FORMATS)}, "
                f"got {self.log_format!r}"
            )
        if not _SERVICE_NAME_RE.match(self.service_name):
            raise ValueError(
                f"service_name {self.service_name!r} is invalid "
                "(1-64 chars: letters, digits, . _ -)"
            )

    @classmethod
    def disabled(cls) -> "Settings":
        """Developer mode: no keys, no auth, in-memory log."""
        return cls(entries=(), auth_enabled=False)


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build settings from ``env`` (defaults to os.environ)."""
    if env is None:
        env = os.environ
    event_log_path = _parse_event_log_path(env)
    event_log_fsync = _parse_event_log_fsync(env)
    limits = _parse_limits(env)
    logging_settings = _parse_logging(env)
    raw = env.get(ENV_API_KEYS, "").strip()
    if not raw:
        return Settings(
            entries=(),
            auth_enabled=False,
            event_log_path=event_log_path,
            event_log_fsync=event_log_fsync,
            **limits,
            **logging_settings,
        )
    return Settings(
        entries=tuple(_parse_entries(raw)),
        auth_enabled=True,
        event_log_path=event_log_path,
        event_log_fsync=event_log_fsync,
        **limits,
        **logging_settings,
    )


def _parse_logging(env: Mapping[str, str]) -> dict[str, str]:
    """Log level/format/service name. Same fail-loud rule as the
    limits parser: a typo'd level must fail startup, not silently
    fall back to INFO and hide the debug lines an operator just
    asked for during an incident. Values are normalised (level
    upper, format lower) so "info"/"JSON" work as expected."""
    level = env.get(ENV_LOG_LEVEL, "").strip().upper() or DEFAULT_LOG_LEVEL
    if level not in LOG_LEVELS:
        raise ValueError(
            f"{ENV_LOG_LEVEL}={level!r} is not a log level "
            f"(use {', '.join(LOG_LEVELS)})"
        )
    log_format = (
        env.get(ENV_LOG_FORMAT, "").strip().lower() or DEFAULT_LOG_FORMAT
    )
    if log_format not in LOG_FORMATS:
        raise ValueError(
            f"{ENV_LOG_FORMAT}={log_format!r} is not a log format "
            f"(use {', '.join(LOG_FORMATS)})"
        )
    service_name = (
        env.get(ENV_SERVICE_NAME, "").strip() or DEFAULT_SERVICE_NAME
    )
    if not _SERVICE_NAME_RE.match(service_name):
        raise ValueError(
            f"{ENV_SERVICE_NAME}={service_name!r} is invalid "
            "(1-64 chars: letters, digits, . _ -)"
        )
    return {
        "log_level": level,
        "log_format": log_format,
        "service_name": service_name,
    }


def _check_range(name: str, value: int, low: int, high: int) -> None:
    if not low <= value <= high:
        raise ValueError(f"{name} must be {low}..{high}, got {value}")


def _parse_limits(env: Mapping[str, str]) -> dict[str, int]:
    """Batch/backpressure limits from the environment.

    Each variable is an integer in a documented range; anything
    else (floats, words, empty) fails startup naming the variable,
    the same fail-loud rule as the API-key parser.
    """
    specs = (
        (ENV_BATCH_MAX_EVENTS, "batch_max_events",
         DEFAULT_BATCH_MAX_EVENTS, 1, 10_000),
        (ENV_BATCH_MAX_BYTES, "batch_max_bytes",
         DEFAULT_BATCH_MAX_BYTES, 1024, 64 * 1024 * 1024),
        (ENV_INGEST_MAX_INFLIGHT, "ingest_max_inflight",
         DEFAULT_INGEST_MAX_INFLIGHT, 1, 1024),
        (ENV_INGEST_MAX_QUEUE, "ingest_max_queue",
         DEFAULT_INGEST_MAX_QUEUE, 0, 100_000),
        (ENV_INGEST_QUEUE_WAIT_MS, "ingest_queue_wait_ms",
         DEFAULT_INGEST_QUEUE_WAIT_MS, 0, 60_000),
        (ENV_AGGREGATION_WINDOW_MS, "aggregation_window_ms",
         DEFAULT_AGGREGATION_WINDOW_MS, 1_000, 86_400_000),
        (ENV_ALLOWED_LATENESS_MS, "allowed_lateness_ms",
         DEFAULT_ALLOWED_LATENESS_MS, 0, 86_400_000),
    )
    limits: dict[str, int] = {}
    for env_name, field, default, low, high in specs:
        raw = env.get(env_name, "").strip()
        if not raw:
            limits[field] = default
            continue
        try:
            value = int(raw, 10)
        except ValueError:
            raise ValueError(
                f"{env_name}={raw!r} is not an integer"
            ) from None
        if not low <= value <= high:
            raise ValueError(
                f"{env_name} must be {low}..{high}, got {value}"
            )
        limits[field] = value
    return limits


def _parse_event_log_path(env: Mapping[str, str]) -> str | None:
    if ENV_EVENT_LOG not in env:
        return DEFAULT_EVENT_LOG_PATH
    raw = env[ENV_EVENT_LOG].strip()
    if not raw:
        # An empty value in a deployment config is almost always a
        # templating mistake; guessing "memory" would silently drop
        # durability, guessing a path would write somewhere odd.
        raise ValueError(
            f"{ENV_EVENT_LOG} is set but empty; set a file path, or "
            "'memory' for the in-memory log (tests/local dev only)"
        )
    if raw.lower() in _MEMORY_VALUES:
        return None
    return raw


def _parse_event_log_fsync(env: Mapping[str, str]) -> bool:
    raw = env.get(ENV_EVENT_LOG_FSYNC, "").strip().lower()
    if not raw:
        return True
    if raw in _TRUE_VALUES:
        return True
    if raw in _FALSE_VALUES:
        return False
    raise ValueError(
        f"{ENV_EVENT_LOG_FSYNC}={raw!r} is not a boolean "
        "(use true/false)"
    )


def _parse_entries(raw: str) -> list[TenantKeyEntry]:
    entries: list[TenantKeyEntry] = []
    seen_tenants: set[str] = set()
    seen_keys: set[str] = set()

    for index, chunk in enumerate(raw.split(","), start=1):
        chunk = chunk.strip()
        if not chunk:
            raise ValueError(
                f"{ENV_API_KEYS} entry {index}: empty entry "
                "(check for a stray comma)"
            )
        parts = chunk.split(":")
        if len(parts) != 4:
            # Never echo the chunk itself: it contains a secret.
            raise ValueError(
                f"{ENV_API_KEYS} entry {index}: expected "
                "'tenant:key:rate_per_sec:burst'"
            )
        tenant_id, key, rate_raw, burst_raw = (p.strip() for p in parts)

        if not _TENANT_ID_RE.match(tenant_id):
            raise ValueError(
                f"{ENV_API_KEYS} entry {index}: invalid tenant id "
                f"{tenant_id!r} (1-64 chars: letters, digits, . _ -)"
            )
        if len(key) < _MIN_KEY_LENGTH or any(c.isspace() for c in key):
            raise ValueError(
                f"{ENV_API_KEYS} entry {index} (tenant {tenant_id!r}): "
                f"API key must be at least {_MIN_KEY_LENGTH} characters "
                "with no whitespace; generate one with "
                "app.security.generate_api_key()"
            )
        try:
            rate = float(rate_raw)
        except ValueError:
            raise ValueError(
                f"{ENV_API_KEYS} entry {index} (tenant {tenant_id!r}): "
                f"rate_per_sec {rate_raw!r} is not a number"
            ) from None
        try:
            burst = int(burst_raw)
        except ValueError:
            raise ValueError(
                f"{ENV_API_KEYS} entry {index} (tenant {tenant_id!r}): "
                f"burst {burst_raw!r} is not an integer"
            ) from None

        if tenant_id in seen_tenants:
            raise ValueError(
                f"{ENV_API_KEYS} entry {index}: duplicate tenant "
                f"{tenant_id!r}; one key per tenant for now"
            )
        if key in seen_keys:
            raise ValueError(
                f"{ENV_API_KEYS} entry {index} (tenant {tenant_id!r}): "
                "this API key is already assigned to another tenant"
            )
        seen_tenants.add(tenant_id)
        seen_keys.add(key)

        # Tenant validates rate/burst ranges and raises with context.
        entries.append(
            TenantKeyEntry(
                tenant=Tenant(id=tenant_id, rate_per_sec=rate, burst=burst),
                key=key,
            )
        )
    return entries
