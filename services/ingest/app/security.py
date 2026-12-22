"""API-key authentication.

Keys are bearer secrets, so the store keeps only SHA-256 hashes of
them: a memory dump or an accidental log line never reveals a usable
key, and the plaintext exists only in the operator's secret store
and the client's config. SHA-256 (not a slow password hash) is the
right tool here because keys are high-entropy random strings, not
human-chosen passwords — there is nothing to brute-force offline,
and auth stays cheap on the hot ingest path. See
docs/adr/0002-api-keys-and-rate-limiting.md.
"""
from __future__ import annotations

import hashlib
import hmac
import secrets

from app.config import TenantKeyEntry
from app.tenants import Tenant

KEY_PREFIX = "pm_live_"


def generate_api_key() -> str:
    """Mint a new API key, e.g. ``pm_live_x7f...``.

    The prefix makes leaked keys recognisable to secret scanners and
    to humans reading a config file. 32 random bytes (256 bits) puts
    guessing out of reach.
    """
    return KEY_PREFIX + secrets.token_urlsafe(32)


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


class ApiKeyStore:
    """Maps API keys to tenants, storing hashes only."""

    def __init__(self, entries: tuple[TenantKeyEntry, ...]) -> None:
        self._by_hash: dict[str, Tenant] = {
            hash_api_key(entry.key): entry.tenant for entry in entries
        }

    def authenticate(self, header_value: str | None) -> Tenant | None:
        """Return the tenant for an ``X-API-Key`` header value.

        Returns None for a missing or unknown key; the caller turns
        that into a 401 without distinguishing the two to the client
        beyond "missing" vs "invalid".
        """
        if not header_value:
            return None
        presented = hash_api_key(header_value.strip())
        # Compare against every stored hash with compare_digest and
        # do not stop at the first match: response timing must not
        # reveal how close a guessed key is, or which tenant it
        # nearly matched. Tenant counts are small, so the linear
        # scan costs nothing next to the network round trip.
        matched: Tenant | None = None
        for stored_hash, tenant in self._by_hash.items():
            if hmac.compare_digest(presented, stored_hash):
                matched = tenant
        return matched

    def __len__(self) -> int:
        return len(self._by_hash)
