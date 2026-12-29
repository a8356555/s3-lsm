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


class CommitRetriesExhausted(S3LSMError):
    """A commit lost the pointer swap ``attempts`` times in a row and gave up.

    Nothing was committed and earlier commits are intact. After a failed flush the
    data is still in the MemTable, so calling ``flush`` again later is safe.
    """

    def __init__(self, pointer_key: str, attempts: int) -> None:
        super().__init__(
            f"commit to {pointer_key} gave up after {attempts} attempts: "
            "another writer moved the pointer first each time"
        )
        self.pointer_key = pointer_key
        self.attempts = attempts


class StaleCompaction(S3LSMError):
    """A compaction's inputs were replaced by another commit before it committed.

    Committing its output would add old versions of keys again, including deleted
    ones, so it is dropped. Nothing is lost: the other commit holds the data.
    """


class VersionConflict(S3LSMError):
    """``flush(expected_seq=n)`` found the branch at another seq: someone committed
    since the caller read. The batch is dropped; read again and retry."""

    def __init__(self, expected: int, actual: int) -> None:
        super().__init__(f"expected the branch at seq {expected}, found seq {actual}")
        self.expected = expected
        self.actual = actual


class CorruptSSTable(S3LSMError):
    """An SSTable failed validation: bad magic, an unsupported format version,
    truncated, or a CRC32 checksum that does not match the bytes read."""


class UnsupportedFormat(S3LSMError):
    """A manifest or pointer has a higher ``format_version`` than this code supports.
    Reading it could skip fields that matter, and a commit would write it back without
    them. The manifest and the pointer are left as they are."""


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
