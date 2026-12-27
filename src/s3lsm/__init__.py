"""s3-lsm — an object-storage-native LSM storage engine (Phase 1 walking skeleton)."""

from .config import EngineConfig
from .engine import Engine
from .errors import (
    CommitConflict,
    CorruptSSTable,
    NotFound,
    S3LSMError,
    SnapshotUnavailable,
)

__all__ = [
    "EngineConfig",
    "Engine",
    "S3LSMError",
    "NotFound",
    "CommitConflict",
    "CorruptSSTable",
    "SnapshotUnavailable",
]
