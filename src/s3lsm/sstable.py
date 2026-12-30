"""SSTable v3 — immutable sorted-KV object with zone maps, tombstones, bloom, CRC32.

One SSTable == one object. Row-oriented KV blocks; each block index entry carries
its [min_key, max_key] (zone map). v2 added a per-entry tombstone flag and a
per-SSTable bloom filter. v3 adds checksums: 4 bytes of CRC32 after every block, and
one CRC32 in the footer over the index, the bloom filter and the footer fields.
Layout: (BLOCK CRC)* | INDEX | BLOOM | FOOTER. v2 objects are rejected, not read.
See docs/phases/phase-2-plan.md §2 for the v2 byte layout and ADR-0001 for
row-vs-columnar.
"""

from __future__ import annotations

import bisect
import struct
import zlib
from collections.abc import Callable, Iterator
from dataclasses import dataclass

from .bloom import BloomFilter
from .errors import CorruptSSTable
from .record import TOMBSTONE, Lookup

_MAGIC = b"S3L3"
_U32 = struct.Struct("<I")
_U64 = struct.Struct("<Q")
# Footer: index_off, index_len, bloom_off, bloom_len, num_blocks, bloom_k (the
# "head"), then the CRC32 of index + bloom + head, then the magic.
_FOOTER_HEAD = struct.Struct("<QQQQII")
_CRC_LEN = _U32.size
_FOOTER_LEN = _FOOTER_HEAD.size + _CRC_LEN + len(_MAGIC)

# First read of a ranged open: the last bytes of the object. With 16-byte keys and
# 100-byte values, the metadata of a 1 MiB SSTable (default flush size) fits, so
# opening one takes one request. Larger metadata takes a second request.
TAIL_GUESS_BYTES = 32 * 1024

# (offset, length) -> bytes of the SSTable object
ReadRange = Callable[[int, int], bytes]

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


def entry_size(key: bytes, value: Lookup) -> int:
    """Bytes that ``_pack_entry`` writes: the key, the value, two lengths and a flag."""
    return len(key) + (len(value) if isinstance(value, bytes) else 0) + 2 * _U32.size + 1


def _read_entry(blob: bytes, off: int) -> tuple[bytes, Lookup, int]:
    key, off = _read_bytes(blob, off)
    flag = blob[off]
    off += 1
    val, off = _read_bytes(blob, off)
    value: Lookup = TOMBSTONE if flag == _FLAG_TOMBSTONE else val
    return key, value, off


def _iter_entries(blocks: bytes) -> Iterator[tuple[bytes, Lookup]]:
    off = 0
    while off < len(blocks):
        key, value, off = _read_entry(blocks, off)
        yield key, value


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
        blocks.extend(_U32.pack(zlib.crc32(cur)))  # not counted in the index entry's length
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
    head = _FOOTER_HEAD.pack(
        index_off, len(index_buf), bloom_off, len(bloom_bytes), len(index), bloom.k
    )
    out += head
    out += _U32.pack(zlib.crc32(bytes(index_buf) + bloom_bytes + head))
    out += _MAGIC
    return bytes(out)


@dataclass(frozen=True)
class _Footer:
    index_off: int
    index_len: int
    bloom_len: int
    num_blocks: int
    bloom_k: int
    head: bytes  # the packed footer fields, which the checksum covers
    crc: int


def _parse_footer(tail: bytes, object_size: int) -> _Footer:
    """Decode the footer from the last bytes of an object of ``object_size`` bytes."""
    if len(tail) < _FOOTER_LEN:
        raise CorruptSSTable("blob shorter than footer")
    magic = tail[-len(_MAGIC) :]
    if magic == b"S3L2":
        raise CorruptSSTable(
            "SSTable format S3L2 (version 2, no checksums) is not supported; "
            "this version reads S3L3 only, so the data has to be written again"
        )
    if magic != _MAGIC:
        raise CorruptSSTable("bad magic (not an S3L3 SSTable)")
    head = tail[-_FOOTER_LEN : -_FOOTER_LEN + _FOOTER_HEAD.size]
    index_off, index_len, bloom_off, bloom_len, num_blocks, bloom_k = _FOOTER_HEAD.unpack(head)
    (crc,) = _U32.unpack_from(tail, len(tail) - len(_MAGIC) - _CRC_LEN)
    # The sections must fill the object exactly; otherwise an offset is wrong.
    if index_off + index_len != bloom_off or bloom_off + bloom_len + _FOOTER_LEN != object_size:
        raise CorruptSSTable("footer offsets do not match the object size")
    return _Footer(index_off, index_len, bloom_len, num_blocks, bloom_k, head, crc)


def _read_exact(read_range: ReadRange, offset: int, length: int) -> bytes:
    data = read_range(offset, length)
    if len(data) != length:
        raise CorruptSSTable(f"wanted {length} bytes at offset {offset}, got {len(data)}")
    return data


def _checked_block(raw: bytes, offset: int) -> bytes:
    """Return a block without its CRC32 trailer; raise if the two do not match."""
    payload = raw[:-_CRC_LEN]
    if _U32.pack(zlib.crc32(payload)) != raw[-_CRC_LEN:]:
        raise CorruptSSTable(f"checksum mismatch in the block at offset {offset}")
    return payload


class SSTableReader:
    """Holds an SSTable's index and bloom filter; reads blocks when needed.

    ``SSTableReader(blob)`` reads from a whole object in memory.
    ``SSTableReader.open_ranged`` reads from a store with range requests.
    """

    def __init__(self, blob: bytes) -> None:
        footer = _parse_footer(blob, len(blob))
        self._load(footer, blob[footer.index_off : -_FOOTER_LEN], lambda o, n: blob[o : o + n])

    @classmethod
    def open_ranged(
        cls, read_range: ReadRange, size: int, tail_guess: int = TAIL_GUESS_BYTES
    ) -> SSTableReader:
        """Open an object of ``size`` bytes without downloading its blocks.

        Reads the last ``tail_guess`` bytes; if the metadata starts earlier, reads
        the missing part with one more request."""
        if size < _FOOTER_LEN:
            raise CorruptSSTable("blob shorter than footer")
        tail_len = min(size, max(tail_guess, _FOOTER_LEN))
        start = size - tail_len
        tail = _read_exact(read_range, start, tail_len)
        footer = _parse_footer(tail, size)
        if footer.index_off < start:
            tail = _read_exact(read_range, footer.index_off, start - footer.index_off) + tail
            start = footer.index_off
        reader = cls.__new__(cls)
        reader._load(footer, tail[footer.index_off - start : -_FOOTER_LEN], read_range)
        return reader

    def _load(self, footer: _Footer, metadata: bytes, read_range: ReadRange) -> None:
        """Decode ``metadata`` (the index section followed by the bloom section)."""
        if zlib.crc32(metadata + footer.head) != footer.crc:
            raise CorruptSSTable("checksum mismatch in the index, bloom filter or footer")
        self._read_range = read_range
        self.metadata_bytes = len(metadata)
        self._index: list[_BlockIndexEntry] = []
        off = 0
        for _ in range(footer.num_blocks):
            first_key, off = _read_bytes(metadata, off)
            last_key, off = _read_bytes(metadata, off)
            (block_off,) = _U64.unpack_from(metadata, off)
            off += _U64.size
            (block_len,) = _U64.unpack_from(metadata, off)
            off += _U64.size
            (n,) = _U32.unpack_from(metadata, off)
            off += _U32.size
            self._index.append(_BlockIndexEntry(first_key, last_key, block_off, block_len, n))
        if off != footer.index_len:
            raise CorruptSSTable("index section length mismatch")
        if not self._index:
            raise CorruptSSTable("SSTable has no blocks")
        self._bloom = BloomFilter.from_bytes(metadata[footer.index_len :], footer.bloom_k)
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
        ``last_blocks_scanned`` counts blocks actually read. The remaining blocks
        are next to each other, so they are fetched with one read.
        """
        wanted = [
            e
            for e in self._index
            if (end is None or e.first_key < end) and (start is None or e.last_key >= start)
        ]
        self.last_blocks_scanned = len(wanted)
        if not wanted:
            return
        base = wanted[0].offset
        length = wanted[-1].offset + wanted[-1].length + _CRC_LEN - base
        data = _read_exact(self._read_range, base, length)
        for e in wanted:
            at = e.offset - base
            block = _checked_block(data[at : at + e.length + _CRC_LEN], e.offset)
            for key, value in _iter_entries(block):
                if start is not None and key < start:
                    continue
                if end is not None and key >= end:
                    return
                yield key, value

    def items(self) -> Iterator[tuple[bytes, Lookup]]:
        """All entries oldest-key → newest-key, including tombstones (compaction)."""
        return self.scan()

    def _scan_block(self, entry: _BlockIndexEntry, key: bytes) -> Lookup:
        raw = _read_exact(self._read_range, entry.offset, entry.length + _CRC_LEN)
        for k, value in _iter_entries(_checked_block(raw, entry.offset)):
            if k == key:
                return value
            if k > key:  # sorted block; passed the key
                return None
        return None
