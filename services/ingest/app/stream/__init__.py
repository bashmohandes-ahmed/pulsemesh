"""Partitioned stream + consumer groups (Week 2 foundation).

Routing is deterministic per (tenant, source) key, ordering is
guaranteed per key within a partition, and consumer groups divide
partitions between members with forward-only committed offsets.
Delivery is at-least-once; see docs/stream-processing.md for the
full contract and what exactly-once still needs.
"""
from .assignment import assign_partitions
from .consumer import ConsumerGroupCoordinator
from .errors import (
    CommitRegressionError,
    InvalidPartitionKeyError,
    InvalidStreamConfigError,
    NotAssignedError,
    OffsetOutOfRangeError,
    StaleGenerationError,
    StreamError,
    UnknownMemberError,
    UnknownPartitionError,
)
from .log import PartitionedLog
from .partitioner import Partitioner, encode_partition_key
from .types import AppendReceipt, Assignment, LagSnapshot, StreamRecord

__all__ = [
    "AppendReceipt",
    "Assignment",
    "CommitRegressionError",
    "ConsumerGroupCoordinator",
    "InvalidPartitionKeyError",
    "InvalidStreamConfigError",
    "LagSnapshot",
    "NotAssignedError",
    "OffsetOutOfRangeError",
    "PartitionedLog",
    "Partitioner",
    "StaleGenerationError",
    "StreamError",
    "StreamRecord",
    "UnknownMemberError",
    "UnknownPartitionError",
    "assign_partitions",
    "encode_partition_key",
]
