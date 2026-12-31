"""Partitioner: stability is the whole point, so it is tested hardest."""
import hashlib

import pytest

from app.stream import Partitioner, encode_partition_key
from app.stream.errors import InvalidPartitionKeyError, InvalidStreamConfigError
from app.stream.partitioner import MAX_KEY_LENGTH, MAX_PARTITIONS


def test_same_key_always_same_partition():
    partitioner = Partitioner(16)
    first = partitioner.partition_for("tenant-a", "device-1")
    for _ in range(100):
        assert partitioner.partition_for("tenant-a", "device-1") == first


def test_routing_matches_documented_sha256_scheme():
    # Pin the scheme itself: if this ever changes, every key in every
    # existing stream re-routes, so the change must be deliberate and
    # this test must be updated with a migration story, not casually.
    encoded = encode_partition_key("tenant-a", "device-1")
    expected = int.from_bytes(hashlib.sha256(encoded).digest()[:8], "big") % 16
    assert Partitioner(16).partition_for("tenant-a", "device-1") == expected


def test_key_encoding_is_unambiguous():
    # Without length prefixes these pairs could encode identically
    # under a naive separator join.
    assert encode_partition_key("ab", "c") != encode_partition_key("a", "bc")
    assert encode_partition_key("a:b", "c") != encode_partition_key("a", "b:c")
    assert encode_partition_key("tenant", "device") != encode_partition_key(
        "device", "tenant"
    )


def test_tenant_is_part_of_the_key():
    # Same device id under two tenants is two ordering domains; they
    # must not be forced onto one partition by construction. (They
    # may still collide by hash — that is fine and expected.)
    encodings = {
        encode_partition_key(f"tenant-{i}", "device-1") for i in range(50)
    }
    assert len(encodings) == 50


def test_single_partition_routes_everything_to_zero():
    partitioner = Partitioner(1)
    for i in range(50):
        assert partitioner.partition_for("tenant", f"device-{i}") == 0


def test_partition_is_always_in_range():
    for count in (2, 3, 7, 64, 257):
        partitioner = Partitioner(count)
        for i in range(200):
            partition = partitioner.partition_for("tenant", f"device-{i}")
            assert 0 <= partition < count


def test_distribution_is_roughly_even_for_many_keys():
    # Deterministic keys, so this cannot flake: SHA-256 output is
    # fixed. Bounds are loose (half to double the mean) — the test
    # guards against a broken hash/modulo, not against mild skew.
    partitioner = Partitioner(16)
    counts = [0] * 16
    total = 16_000
    for i in range(total):
        counts[partitioner.partition_for("tenant", f"device-{i}")] += 1
    mean = total / 16
    assert all(mean / 2 < count < mean * 2 for count in counts)


def test_unicode_keys_route_stably():
    partitioner = Partitioner(8)
    partition = partitioner.partition_for("مستأجر", "جهاز-١")
    assert partitioner.partition_for("مستأجر", "جهاز-١") == partition
    assert 0 <= partition < 8


@pytest.mark.parametrize("bad_count", [0, -1, -100, MAX_PARTITIONS + 1])
def test_invalid_partition_counts_rejected(bad_count):
    with pytest.raises(InvalidStreamConfigError):
        Partitioner(bad_count)


@pytest.mark.parametrize("bad_count", [True, False, 1.5, "16", None])
def test_non_int_partition_counts_rejected(bad_count):
    with pytest.raises(InvalidStreamConfigError):
        Partitioner(bad_count)


@pytest.mark.parametrize("bad_key", ["", "   ", None, 42, b"device"])
def test_invalid_source_keys_rejected(bad_key):
    with pytest.raises(InvalidPartitionKeyError):
        Partitioner(4).partition_for("tenant", bad_key)


@pytest.mark.parametrize("bad_tenant", ["", "  ", None, 7])
def test_invalid_tenants_rejected(bad_tenant):
    with pytest.raises(InvalidPartitionKeyError):
        Partitioner(4).partition_for(bad_tenant, "device-1")


def test_oversized_key_rejected():
    with pytest.raises(InvalidPartitionKeyError):
        Partitioner(4).partition_for("tenant", "x" * (MAX_KEY_LENGTH + 1))


def test_key_at_length_limit_accepted():
    partition = Partitioner(4).partition_for("tenant", "x" * MAX_KEY_LENGTH)
    assert 0 <= partition < 4
