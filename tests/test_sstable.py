"""SSTable encode/read + zone-map pruning. Pure unit tests (no MinIO)."""

from __future__ import annotations

import pytest

from s3lsm.errors import CorruptSSTable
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


def test_get_miss_within_range_reads_one_block():
    # keys 0,2,4,...; probe an odd key that lies inside the table range
    items = [(f"k{i:04d}".encode(), b"v") for i in range(0, 100, 2)]
    reader = SSTableReader(encode_sstable(items, block_size=64))
    assert reader.get(b"k0001") is None
    # a miss inside [min,max] still had to scan exactly the one candidate block
    assert reader.last_blocks_scanned == 1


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
