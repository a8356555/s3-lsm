"""SSTable checksums: a damaged byte is an error, never an answer.

In-memory model of S3 (tests/crash/faulty_store.py), not MinIO.
"""

from __future__ import annotations

import struct

import pytest

from s3lsm.errors import CorruptSSTable
from s3lsm.sstable import SSTableReader, encode_sstable
from tests.flaky_store import _open


def _small_table() -> tuple[list[tuple[bytes, bytes]], bytes]:
    items = [(f"k{i:03d}".encode(), f"value-{i:03d}".encode()) for i in range(40)]
    return items, encode_sstable(items, block_size=128)


def test_flipped_value_byte_is_an_error_not_data(store):
    e = _open()
    e.put("k", "price=1000")
    e.flush()
    (sst,) = store.sstables()
    body, etag = store.objects[sst]
    assert body.count(b"price=1000") == 1
    store.objects[sst] = (body.replace(b"price=1000", b"price=9000"), etag)
    with pytest.raises(CorruptSSTable, match="checksum"):
        _open().get("k")
    with pytest.raises(CorruptSSTable, match="checksum"):
        list(_open().scan())


def test_no_single_byte_flip_returns_a_wrong_answer():
    items, blob = _small_table()
    absent = [k + b"x" for k, _ in items]
    for pos in range(len(blob)):
        bad = bytearray(blob)
        bad[pos] ^= 0xFF
        for read in ("whole", "ranged"):
            try:
                if read == "whole":
                    r = SSTableReader(bytes(bad))
                else:
                    r = SSTableReader.open_ranged(lambda o, n, b=bytes(bad): b[o : o + n], len(bad))
                got = [r.lookup(k) for k, _ in items]
                missing = [r.lookup(k) for k in absent]
                scanned = list(r.scan())
            except CorruptSSTable:
                continue
            assert got == [v for _, v in items], f"byte {pos}: wrong value ({read})"
            assert missing == [None] * len(absent), f"byte {pos}: value for absent key ({read})"
            assert scanned == items, f"byte {pos}: wrong scan ({read})"


def test_checksum_costs_four_bytes_per_block_and_four_per_file():
    items, blob = _small_table()
    r = SSTableReader(blob)
    payload = sum(4 + len(k) + 1 + 4 + len(v) for k, v in items)
    blocks = len(r.block_zone_maps())
    assert blocks > 1
    assert len(blob) == payload + 4 * blocks + r.metadata_bytes + 48


def test_old_format_is_rejected_with_a_clear_message():
    old_footer = struct.pack("<QQQQII4s", 10, 0, 10, 0, 1, 1, b"S3L2")
    with pytest.raises(CorruptSSTable, match="S3L2.*not supported"):
        SSTableReader(b"x" * 10 + old_footer)
