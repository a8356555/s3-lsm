"""Exception hierarchy for s3-lsm."""

from __future__ import annotations


class S3LSMError(Exception):
    """Base class for all s3-lsm errors."""


class NotFound(S3LSMError):
    """An expected object was missing from the store (HTTP 404)."""


class CommitConflict(S3LSMError):
    """A conditional write lost the CAS race (HTTP 412 PreconditionFailed).

    Raised by the ``put_if_absent`` / ``put_if_match`` primitives. The manifest
    commit loop catches this to rebase-and-retry.
    """


class CorruptSSTable(S3LSMError):
    """An SSTable blob failed structural validation (bad magic, truncated, ...)."""


class BranchExists(S3LSMError):
    """A branch pointer already exists for the requested name (A2 branching)."""


class SnapshotUnavailable(S3LSMError):
    """A snapshot cannot be restored or branched from: at least one SSTable its
    manifest lists is no longer in the store (typically deleted by GC)."""

    def __init__(self, manifest_key: str, seq: int, missing: list[str]) -> None:
        super().__init__(
            f"snapshot {manifest_key} (seq {seq}) is missing {len(missing)} SSTable(s): "
            + ", ".join(missing)
        )
        self.manifest_key = manifest_key
        self.seq = seq
        self.missing = missing
