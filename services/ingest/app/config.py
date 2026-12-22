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
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Mapping

from app.tenants import Tenant

ENV_API_KEYS = "PULSEMESH_API_KEYS"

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
        """Developer mode: no keys, no authentication."""
        return cls(entries=(), auth_enabled=False)


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build settings from ``env`` (defaults to os.environ)."""
    if env is None:
        env = os.environ
    raw = env.get(ENV_API_KEYS, "").strip()
    if not raw:
        return Settings.disabled()
    return Settings(entries=tuple(_parse_entries(raw)), auth_enabled=True)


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
