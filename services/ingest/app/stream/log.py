"""The partitioned, append-only, in-memory stream log.

Semantics, stated plainly because consumers will build on them:

- **Ordering is per key, not global.** Records sharing a
  (tenant, source) key land on one partition and are readable in
  append order. Records on different partitions have no defined
  order relative to each other. Concurrent appends of the same key
  are ordered by lock acquisition — i.e. by arrival at this
  process, not by any timestamp inside the payload. A producer that
  needs its own send order preserved must not pipeline sends for
  the same key.
- **Offsets are dense per partition** (0, 1, 2, …). The high
  watermark is the next offset to be written, so "fetch at the high
  watermark" means caught up, and lag arithmetic stays trivial.
- **Producer dedupe is in-process only.** An append carrying an
  idempotency key already seen for that tenant returns the original
  record and stores nothing. The index lives in memory and grows
  with distinct keys; it does not survive a restart. Durability is
  the durable event log's job (Day 3) — this layer is the routing
  and consumption model that will sit on top of durable storage,
  and it does not pretend otherwise.
- **Delivery is at-least-once.** Nothing here marks a record
  consumed; consumer groups track committed offsets separately, and
  a consumer that crashes before committing will see the record
  again. Exactly-once needs transactional coupling between offset
  commits and downstream writes, which does not exist yet (see
  docs/stream-processing.md).

Thread-safety: one re-entrant lock guards every mutation and read,
so a fetch never observes a half-appended partition and two racing
appends of one key cannot interleave offsets.
"""
from __future__ import annotations

import threading
from collections.abc import Mapping
from typing import Any

from .errors import OffsetOutOfRangeError, UnknownPartitionError
from .partitioner import Partitioner, validate_key_part
from .types import AppendReceipt, StreamRecord

DEFAULT_MAX_FETCH = 1_000


class PartitionedLog:
    """A fixed-partition append-only log held in memory."""

    def __init__(self, partition_count: int) -> None:
        self._partitioner = Partitioner(partition_count)
        self._partitions: list[list[StreamRecord]] = [
            [] for _ in range(partition_count)
        ]
        self._next_sequence = 0
        # (tenant_id, idempotency_key) → the record first stored.
        self._dedupe: dict[tuple[str, str], StreamRecord] = {}
        self._lock = threading.RLock()

    @property
    def partition_count(self) -> int:
        return self._partitioner.partition_count

    @property
    def partitioner(self) -> Partitioner:
        return self._partitioner

    def partition_for(self, tenant_id: str, source_key: str) -> int:
        """Where a key routes, without appending (for tests/operators)."""
        return self._partitioner.partition_for(tenant_id, source_key)

    def append(
        self,
        tenant_id: str,
        source_key: str,
        value: Any,
        *,
        idempotency_key: str | None = None,
    ) -> AppendReceipt:
        """Append ``value`` under (tenant, source) and return its receipt.

        Mapping values are shallow-copied so a producer mutating its
        dict after appending cannot rewrite history a consumer is
        about to read. (Nested structures are still shared; payloads
        are expected to be treated as immutable once sent.)
        """
        partition = self._partitioner.partition_for(tenant_id, source_key)
        if idempotency_key is not None:
            validate_key_part("idempotency_key", idempotency_key)
        stored_value = dict(value) if isinstance(value, Mapping) else value
        with self._lock:
            if idempotency_key is not None:
                original = self._dedupe.get((tenant_id, idempotency_key))
                if original is not None:
                    return AppendReceipt(record=original, duplicate=True)
            records = self._partitions[partition]
            record = StreamRecord(
                partition=partition,
                offset=len(records),
                sequence=self._next_sequence,
                tenant_id=tenant_id,
                source_key=source_key,
                value=stored_value,
                idempotency_key=idempotency_key,
            )
            records.append(record)
            self._next_sequence += 1
            if idempotency_key is not None:
                self._dedupe[(tenant_id, idempotency_key)] = record
            return AppendReceipt(record=record, duplicate=False)

    def fetch(
        self,
        partition: int,
        from_offset: int,
        limit: int = DEFAULT_MAX_FETCH,
    ) -> tuple[StreamRecord, ...]:
        """Return up to ``limit`` records starting at ``from_offset``.

        Fetching exactly at the high watermark returns an empty
        tuple (caught up). Fetching beyond it raises
        ``OffsetOutOfRangeError`` — see that error for why silence
        would be worse.
        """
        self._check_partition(partition)
        if isinstance(from_offset, bool) or not isinstance(from_offset, int):
            raise ValueError("from_offset must be an int")
        if from_offset < 0:
            raise ValueError(f"from_offset must be >= 0, got {from_offset}")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError(f"limit must be a positive int, got {limit!r}")
        with self._lock:
            records = self._partitions[partition]
            if from_offset > len(records):
                raise OffsetOutOfRangeError(partition, from_offset, len(records))
            return tuple(records[from_offset : from_offset + limit])

    def high_watermark(self, partition: int) -> int:
        """The next offset to be written on ``partition`` (= its length)."""
        self._check_partition(partition)
        with self._lock:
            return len(self._partitions[partition])

    def partition_sizes(self) -> tuple[int, ...]:
        """Record count per partition, in partition order (for skew checks)."""
        with self._lock:
            return tuple(len(records) for records in self._partitions)

    @property
    def total_records(self) -> int:
        with self._lock:
            return self._next_sequence

    def _check_partition(self, partition: int) -> None:
        if (
            isinstance(partition, bool)
            or not isinstance(partition, int)
            or not 0 <= partition < self.partition_count
        ):
            raise UnknownPartitionError(partition, self.partition_count)
