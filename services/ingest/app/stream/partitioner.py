"""Deterministic key → partition routing.

Every record for the same (tenant, source) must land on the same
partition, forever, in every process — that is what makes per-key
ordering possible at all. Two consequences drive this module:

- Python's built-in ``hash()`` is unusable: string hashing is salted
  per process (PYTHONHASHSEED), so two workers would route the same
  device to different partitions and ordering would silently break
  on the first restart. We hash with SHA-256 from ``hashlib``
  instead, which is stable across processes, versions and machines.
- The key encoding must be unambiguous. Joining with a separator
  lets ("ab", "c") and ("a", "bc") collide under some separators,
  and lets a crafted tenant id containing the separator impersonate
  another tenant's key space. Length-prefixing each part makes the
  encoding injective: different (tenant, source) pairs always encode
  to different bytes.

Changing the partition count re-routes keys (modulo arithmetic), so
partition count is a stream-creation decision, not a knob to turn
later; growing a stream means a new stream and a migration, which
the ADR spells out.
"""
from __future__ import annotations

import hashlib

from .errors import InvalidPartitionKeyError, InvalidStreamConfigError

# A sanity ceiling, not a tuning recommendation: past this, per-
# partition bookkeeping (offsets, assignments, lag) costs more than
# the parallelism buys, and the value is almost certainly a typo
# (e.g. a port number passed as a partition count).
MAX_PARTITIONS = 10_000

# Keys are identifiers (tenant id, device/source id), not payloads.
# Capping their length keeps a buggy producer from making the router
# hash megabytes per record.
MAX_KEY_LENGTH = 512


def validate_partition_count(partition_count: int) -> int:
    """Return ``partition_count`` if usable, else raise.

    ``bool`` is rejected explicitly: ``True`` is an ``int`` in Python,
    and a stream with "True partitions" is a caller bug we can catch
    here instead of debugging later.
    """
    if isinstance(partition_count, bool) or not isinstance(partition_count, int):
        raise InvalidStreamConfigError(
            f"partition_count must be an int, got {type(partition_count).__name__}"
        )
    if partition_count < 1:
        raise InvalidStreamConfigError(
            f"partition_count must be at least 1, got {partition_count}"
        )
    if partition_count > MAX_PARTITIONS:
        raise InvalidStreamConfigError(
            f"partition_count {partition_count} exceeds the sanity "
            f"ceiling of {MAX_PARTITIONS}"
        )
    return partition_count


def validate_key_part(name: str, value: str) -> str:
    """Validate one key part (tenant id or source key).

    Keys are compared exactly — no stripping or case-folding — because
    silently normalising here would merge two distinct devices into
    one ordering domain. Whitespace-only and empty keys are rejected
    rather than routed: they are always a producer bug, and routing
    them would pile unrelated records onto one hot partition.
    """
    if not isinstance(value, str):
        raise InvalidPartitionKeyError(
            f"{name} must be a string, got {type(value).__name__}"
        )
    if not value.strip():
        raise InvalidPartitionKeyError(f"{name} must not be empty or blank")
    if len(value) > MAX_KEY_LENGTH:
        raise InvalidPartitionKeyError(
            f"{name} is {len(value)} chars, limit is {MAX_KEY_LENGTH}"
        )
    return value


def encode_partition_key(tenant_id: str, source_key: str) -> bytes:
    """Encode (tenant, source) unambiguously as length-prefixed UTF-8."""
    tenant = validate_key_part("tenant_id", tenant_id).encode("utf-8")
    source = validate_key_part("source_key", source_key).encode("utf-8")
    return (
        len(tenant).to_bytes(4, "big")
        + tenant
        + len(source).to_bytes(4, "big")
        + source
    )


class Partitioner:
    """Routes (tenant_id, source_key) pairs to a fixed set of partitions."""

    def __init__(self, partition_count: int) -> None:
        self._partition_count = validate_partition_count(partition_count)

    @property
    def partition_count(self) -> int:
        return self._partition_count

    def partition_for(self, tenant_id: str, source_key: str) -> int:
        """Return the partition for a key. Same key → same partition, always.

        The first 8 bytes of the SHA-256 digest, read big-endian, give
        a 64-bit value spread evenly enough that modulo bias across
        any realistic partition count is negligible.
        """
        digest = hashlib.sha256(encode_partition_key(tenant_id, source_key)).digest()
        return int.from_bytes(digest[:8], "big") % self._partition_count
