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

    def __post_init__(self) -> None:
        # These two must agree: auth on with no keys would lock out
        # every client, auth off with keys configured would silently
        # ignore them. Both are operator mistakes worth failing on.
        if self.auth_enabled != bool(self.entries):
            raise ValueError(
                "auth_enabled must be True exactly when API keys are "
                "configured"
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
    raw = env.get(ENV_API_KEYS, "").strip()
    if not raw:
        return Settings(
            entries=(),
            auth_enabled=False,
            event_log_path=event_log_path,
            event_log_fsync=event_log_fsync,
        )
    return Settings(
        entries=tuple(_parse_entries(raw)),
        auth_enabled=True,
        event_log_path=event_log_path,
        event_log_fsync=event_log_fsync,
    )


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
