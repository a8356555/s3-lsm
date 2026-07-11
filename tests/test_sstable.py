"""SSTable encode/read + zone-map pruning + tombstones + bloom + scan.

Pure unit tests (no MinIO).
"""

from __future__ import annotations

import pytest

from s3lsm.errors import CorruptSSTable
from s3lsm.record import TOMBSTONE
from s3lsm.sstable import SSTableReader, encode_sstable


def _items(n: int) -> list[tuple[bytes, bytes]]:
    return [(f"key{i:05d}".encode(), f"val{i:05d}".encode()) for i in range(n)]


def test_roundtrip_single_block():
    items = _items(10)
    reader = SSTableReader(encode_sstable(items, block_size=1 << 20))
    for k, v in items:
        assert reader.get(k) == v
    assert reader.num_entries == 10
    assert reader.min_key == b"key00000"
    assert reader.max_key == b"key00009"


def test_multi_block_boundary():
    # small block_size forces many blocks; keys must still be found across them
    items = _items(500)
    reader = SSTableReader(encode_sstable(items, block_size=64))
    assert len(reader.block_zone_maps()) > 1  # actually split into blocks
    for k, v in items:
        assert reader.get(k) == v
    assert reader.num_entries == 500


def test_zone_map_prunes_out_of_range_without_scanning():
    items = _items(200)
    reader = SSTableReader(encode_sstable(items, block_size=64))
    # below min and above max must be pruned WITHOUT reading any block
    assert reader.get(b"aaaaaaa") is None
    assert reader.last_blocks_scanned == 0
    assert reader.get(b"zzzzzzz") is None
    assert reader.last_blocks_scanned == 0
    # a real hit reads exactly one block
    assert reader.get(b"key00100") == b"val00100"
    assert reader.last_blocks_scanned == 1


def test_rejects_unsorted_input():
    with pytest.raises(ValueError):
        encode_sstable([(b"b", b"1"), (b"a", b"2")])


def test_rejects_duplicate_keys():
    with pytest.raises(ValueError):
        encode_sstable([(b"a", b"1"), (b"a", b"2")])


def test_rejects_empty():
    with pytest.raises(ValueError):
        encode_sstable([])


def test_corrupt_blob_bad_magic():
    blob = bytearray(encode_sstable(_items(3)))
    blob[-4:] = b"XXXX"  # trash the magic
    with pytest.raises(CorruptSSTable):
        SSTableReader(bytes(blob))


def test_corrupt_blob_truncated():
    with pytest.raises(CorruptSSTable):
        SSTableReader(b"short")


# -- Phase 2: tombstones ----------------------------------------------------

def test_tombstone_roundtrips_as_tombstone():
    items = [(b"a", b"1"), (b"b", TOMBSTONE), (b"c", b"3")]
    reader = SSTableReader(encode_sstable(items, block_size=1 << 20))
    assert reader.lookup(b"a") == b"1"
    assert reader.lookup(b"b") is TOMBSTONE  # deletion survives encode/decode
    assert reader.get(b"b") is None  # convenience get() maps tombstone → None
    assert reader.lookup(b"missing") is None  # absent (not a tombstone)


# -- Phase 2: bloom filter --------------------------------------------------

def test_bloom_skips_block_scan_for_in_range_absent_key():
    # keys 0,2,4,...,198 — odd keys are INSIDE [min,max] but absent, so the zone
    # map cannot prune them; the bloom filter must. Pick an odd key the bloom
    # actually rejects (deterministic search; ~99% of absents are rejected).
    items = [(f"k{i:05d}".encode(), b"v") for i in range(0, 200, 2)]
    reader = SSTableReader(encode_sstable(items, block_size=64))
    absent = next(
        k
        for k in (f"k{i:05d}".encode() for i in range(1, 200, 2))
        if not reader._bloom.might_contain(k)
    )
    assert reader.lookup(absent) is None
    assert reader.last_bloom_skipped is True  # ⚠ bloom said absent
    assert reader.last_blocks_scanned == 0  # ⚠ and NO block was read


def test_bloom_present_key_reads_one_block():
    items = [(f"k{i:05d}".encode(), b"v") for i in range(0, 200, 2)]
    reader = SSTableReader(encode_sstable(items, block_size=64))
    assert reader.lookup(b"k00100") == b"v"
    assert reader.last_bloom_skipped is False
    assert reader.last_blocks_scanned == 1


def test_out_of_range_key_pruned_before_bloom():
    items = _items(50)
    reader = SSTableReader(encode_sstable(items, block_size=64))
    assert reader.lookup(b"zzzzz") is None
    assert reader.last_blocks_scanned == 0
    assert reader.last_bloom_skipped is False  # zone map caught it first


# -- Phase 2: range scan ----------------------------------------------------

def test_scan_yields_sorted_subrange():
    items = _items(100)
    reader = SSTableReader(encode_sstable(items, block_size=64))
    got = list(reader.scan(b"key00010", b"key00015"))
    assert [k for k, _ in got] == [f"key{i:05d}".encode() for i in range(10, 15)]


def test_scan_includes_tombstones():
    items = [(b"a", b"1"), (b"b", TOMBSTONE), (b"c", b"3")]
    reader = SSTableReader(encode_sstable(items, block_size=1 << 20))
    got = dict(reader.scan(b"a", b"z"))
    assert got[b"b"] is TOMBSTONE


def test_scan_skips_non_overlapping_blocks():
    items = _items(300)
    reader = SSTableReader(encode_sstable(items, block_size=64))
    assert len(reader.block_zone_maps()) > 3  # many blocks
    list(reader.scan(b"key00100", b"key00105"))
    # only the block(s) overlapping the tiny range were read, not all of them
    assert reader.last_blocks_scanned < len(reader.block_zone_maps())


def test_items_returns_everything():
    items = [(b"a", b"1"), (b"b", TOMBSTONE), (b"c", b"3")]
    reader = SSTableReader(encode_sstable(items, block_size=1 << 20))
    assert list(reader.items()) == items
