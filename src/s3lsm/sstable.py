"""SSTable v2 — immutable sorted-KV object with zone maps, tombstones, bloom.

One SSTable == one object. Row-oriented KV blocks; each block index entry carries
its [min_key, max_key] (zone map). v2 adds a per-entry tombstone flag and a
per-SSTable bloom filter. Layout: BLOCKS | INDEX | BLOOM | FOOTER. See
docs/phases/phase-2-plan.md §2 for the byte layout and ADR-0001 for row-vs-columnar.
"""

from __future__ import annotations

import bisect
import struct
from collections.abc import Iterator
from dataclasses import dataclass

from .bloom import BloomFilter
from .errors import CorruptSSTable
from .record import TOMBSTONE, Lookup

_MAGIC = b"S3L2"
_U32 = struct.Struct("<I")
_U64 = struct.Struct("<Q")
# index_off, index_len, bloom_off, bloom_len, num_blocks, bloom_k, magic
_FOOTER = struct.Struct("<QQQQII4s")
_FOOTER_LEN = _FOOTER.size

_FLAG_VALUE = 0
_FLAG_TOMBSTONE = 1


def _pack_bytes(buf: bytearray, b: bytes) -> None:
    buf += _U32.pack(len(b))
    buf += b


def _read_bytes(blob: bytes, off: int) -> tuple[bytes, int]:
    (n,) = _U32.unpack_from(blob, off)
    off += _U32.size
    return blob[off : off + n], off + n


def _pack_entry(buf: bytearray, key: bytes, value: Lookup) -> None:
    _pack_bytes(buf, key)
    if value is TOMBSTONE:
        buf.append(_FLAG_TOMBSTONE)
        _pack_bytes(buf, b"")
    else:
        assert isinstance(value, bytes)
        buf.append(_FLAG_VALUE)
        _pack_bytes(buf, value)


def _read_entry(blob: bytes, off: int) -> tuple[bytes, Lookup, int]:
    key, off = _read_bytes(blob, off)
    flag = blob[off]
    off += 1
    val, off = _read_bytes(blob, off)
    value: Lookup = TOMBSTONE if flag == _FLAG_TOMBSTONE else val
    return key, value, off


@dataclass(frozen=True)
class _BlockIndexEntry:
    first_key: bytes
    last_key: bytes
    offset: int
    length: int
    num_entries: int


def encode_sstable(
    items: list[tuple[bytes, Lookup]],
    block_size: int = 4096,
    bloom_fp_rate: float = 0.01,
) -> bytes:
    """Encode sorted, unique-key ``items`` (value = bytes or TOMBSTONE) into a blob.

    Raises ValueError if items are empty, unsorted, or have duplicate keys.
    """
    if not items:
        raise ValueError("cannot encode an empty SSTable")
    for i in range(1, len(items)):
        if items[i][0] <= items[i - 1][0]:
            raise ValueError("SSTable items must be strictly sorted by unique key")

    blocks = bytearray()
    index: list[_BlockIndexEntry] = []
    cur = bytearray()
    cur_first: bytes | None = None
    cur_last: bytes | None = None
    cur_count = 0
    cur_start = 0

    def flush_block() -> None:
        nonlocal cur, cur_first, cur_last, cur_count, cur_start
        if cur_count == 0:
            return
        blocks.extend(cur)
        index.append(_BlockIndexEntry(cur_first, cur_last, cur_start, len(cur), cur_count))
        cur = bytearray()
        cur_first = cur_last = None
        cur_count = 0
        cur_start = len(blocks)

    for key, value in items:
        _pack_entry(cur, key, value)
        if cur_first is None:
            cur_first = key
        cur_last = key
        cur_count += 1
        if len(cur) >= block_size:
            flush_block()
    flush_block()

    index_off = len(blocks)
    index_buf = bytearray()
    for e in index:
        _pack_bytes(index_buf, e.first_key)
        _pack_bytes(index_buf, e.last_key)
        index_buf += _U64.pack(e.offset)
        index_buf += _U64.pack(e.length)
        index_buf += _U32.pack(e.num_entries)

    bloom = BloomFilter.build([k for k, _ in items], bloom_fp_rate)
    bloom_bytes = bloom.to_bytes()
    bloom_off = index_off + len(index_buf)

    out = bytearray()
    out += blocks
    out += index_buf
    out += bloom_bytes
    out += _FOOTER.pack(
        index_off, len(index_buf), bloom_off, len(bloom_bytes), len(index), bloom.k, _MAGIC
    )
    return bytes(out)


class SSTableReader:
    def __init__(self, blob: bytes) -> None:
        if len(blob) < _FOOTER_LEN:
            raise CorruptSSTable("blob shorter than footer")
        index_off, index_len, bloom_off, bloom_len, num_blocks, bloom_k, magic = (
            _FOOTER.unpack_from(blob, len(blob) - _FOOTER_LEN)
        )
        if magic != _MAGIC:
            raise CorruptSSTable("bad magic (not an S3L2 SSTable)")
        self._blob = blob
        self._index: list[_BlockIndexEntry] = []
        off = index_off
        end = index_off + index_len
        for _ in range(num_blocks):
            first_key, off = _read_bytes(blob, off)
            last_key, off = _read_bytes(blob, off)
            (block_off,) = _U64.unpack_from(blob, off)
            off += _U64.size
            (block_len,) = _U64.unpack_from(blob, off)
            off += _U64.size
            (n,) = _U32.unpack_from(blob, off)
            off += _U32.size
            self._index.append(_BlockIndexEntry(first_key, last_key, block_off, block_len, n))
        if off != end:
            raise CorruptSSTable("index section length mismatch")
        if not self._index:
            raise CorruptSSTable("SSTable has no blocks")
        self._bloom = BloomFilter.from_bytes(blob[bloom_off : bloom_off + bloom_len], bloom_k)
        self._first_keys = [e.first_key for e in self._index]
        # Instrumentation (reset per lookup/scan):
        self.last_blocks_scanned = 0
        self.last_bloom_skipped = False

    @property
    def min_key(self) -> bytes:
        return self._index[0].first_key

    @property
    def max_key(self) -> bytes:
        return self._index[-1].last_key

    @property
    def num_entries(self) -> int:
        return sum(e.num_entries for e in self._index)

    def block_zone_maps(self) -> list[tuple[bytes, bytes]]:
        return [(e.first_key, e.last_key) for e in self._index]

    def lookup(self, key: bytes) -> Lookup:
        """3-valued: bytes (value) | TOMBSTONE (deleted) | None (absent here)."""
        self.last_blocks_scanned = 0
        self.last_bloom_skipped = False
        if key < self.min_key or key > self.max_key:
            return None  # whole-table zone-map prune
        if not self._bloom.might_contain(key):
            self.last_bloom_skipped = True
            return None  # bloom says definitely absent — skip the block read
        idx = bisect.bisect_right(self._first_keys, key) - 1
        if idx < 0:
            return None
        entry = self._index[idx]
        if key < entry.first_key or key > entry.last_key:
            return None  # per-block zone-map prune (gap between blocks)
        self.last_blocks_scanned = 1
        return self._scan_block(entry, key)

    def get(self, key: bytes) -> bytes | None:
        """Convenience: a live value, or None for both tombstone and absent."""
        v = self.lookup(key)
        return v if isinstance(v, bytes) else None

    def scan(
        self, start: bytes | None = None, end: bytes | None = None
    ) -> Iterator[tuple[bytes, Lookup]]:
        """Yield (key, value|TOMBSTONE) for start <= key < end, in key order.

        Blocks whose [min,max] cannot overlap [start,end) are skipped (zone map);
        ``last_blocks_scanned`` counts blocks actually read.
        """
        self.last_blocks_scanned = 0
        for entry in self._index:
            if end is not None and entry.first_key >= end:
                break  # index is ordered; no later block can be in range
            if start is not None and entry.last_key < start:
                continue  # block entirely below the range
            self.last_blocks_scanned += 1
            for key, value in self._iter_block(entry):
                if start is not None and key < start:
                    continue
                if end is not None and key >= end:
                    break
                yield key, value

    def items(self) -> Iterator[tuple[bytes, Lookup]]:
        """All entries oldest-key → newest-key, including tombstones (compaction)."""
        for entry in self._index:
            yield from self._iter_block(entry)

    def _iter_block(self, entry: _BlockIndexEntry) -> Iterator[tuple[bytes, Lookup]]:
        blob = self._blob
        off = entry.offset
        end = entry.offset + entry.length
        while off < end:
            key, value, off = _read_entry(blob, off)
            yield key, value

    def _scan_block(self, entry: _BlockIndexEntry, key: bytes) -> Lookup:
        blob = self._blob
        off = entry.offset
        end = entry.offset + entry.length
        while off < end:
            k, value, off = _read_entry(blob, off)
            if k == key:
                return value
            if k > key:  # sorted block; passed the key
                return None
        return None
