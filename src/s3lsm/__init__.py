"""s3-lsm — an object-storage-native LSM storage engine (Phase 1 walking skeleton)."""

from .config import EngineConfig
from .engine import Engine, Transaction
from .errors import (
    CommitConflict,
    CommitOutcomeUnknown,
    CommitRetriesExhausted,
    CorruptSSTable,
    NotFound,
    S3LSMError,
    SnapshotUnavailable,
    UnsupportedFormat,
    VersionConflict,
)

__all__ = [
    "EngineConfig",
    "Engine",
    "Transaction",
    "S3LSMError",
    "NotFound",
    "CommitConflict",
    "CommitOutcomeUnknown",
    "CommitRetriesExhausted",
    "CorruptSSTable",
    "SnapshotUnavailable",
    "UnsupportedFormat",
    "VersionConflict",
]
