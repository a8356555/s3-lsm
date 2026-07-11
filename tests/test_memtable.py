"""MemTable unit tests (no MinIO)."""

from __future__ import annotations

import pytest

from s3lsm.memtable import MemTable
from s3lsm.record import TOMBSTONE


def test_put_get():
    m = MemTable()
    m.put(b"a", b"1")
    assert m.get(b"a") == b"1"
    assert m.get(b"missing") is None


def test_last_write_wins():
    m = MemTable()
    m.put(b"a", b"1")
    m.put(b"a", b"2")
    assert m.get(b"a") == b"2"
    assert len(m) == 1


def test_sorted_items():
    m = MemTable()
    for k in (b"c", b"a", b"b"):
        m.put(k, k)
    assert [k for k, _ in m.sorted_items()] == [b"a", b"b", b"c"]


def test_size_bytes_tracks_overwrite():
    m = MemTable()
    m.put(b"a", b"11")
    assert m.size_bytes == 3  # 1 + 2
    m.put(b"a", b"1")  # overwrite: shrink
    assert m.size_bytes == 2  # 1 + 1


def test_rejects_non_bytes():
    m = MemTable()
    with pytest.raises(TypeError):
        m.put("a", b"1")
    with pytest.raises(TypeError):
        m.put(b"a", "1")


def test_delete_stores_tombstone():
    m = MemTable()
    m.put(b"a", b"1")
    m.delete(b"a")
    assert m.lookup(b"a") is TOMBSTONE  # raw lookup sees the tombstone
    assert m.get(b"a") is None  # value view hides it


def test_delete_absent_key_is_a_tombstone_not_noop():
    m = MemTable()
    m.delete(b"ghost")  # deleting a never-seen key still records a tombstone
    assert m.lookup(b"ghost") is TOMBSTONE


def test_sorted_items_includes_tombstones():
    m = MemTable()
    m.put(b"a", b"1")
    m.delete(b"b")
    assert m.sorted_items() == [(b"a", b"1"), (b"b", TOMBSTONE)]


def test_delete_rejects_non_bytes():
    m = MemTable()
    with pytest.raises(TypeError):
        m.delete("a")
