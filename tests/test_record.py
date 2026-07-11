"""TOMBSTONE sentinel semantics (no MinIO)."""

from __future__ import annotations

from s3lsm.record import TOMBSTONE, _Tombstone


def test_tombstone_is_singleton():
    assert _Tombstone() is TOMBSTONE
    assert _Tombstone() is _Tombstone()


def test_tombstone_distinct_from_none_and_bytes():
    assert TOMBSTONE is not None
    assert TOMBSTONE != b""
    assert not isinstance(TOMBSTONE, bytes)


def test_tombstone_repr():
    assert repr(TOMBSTONE) == "TOMBSTONE"
