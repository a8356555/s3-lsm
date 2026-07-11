"""A per-SSTable bloom filter (dependency-free).

Used on the read path: before scanning any block for a key that survives the
zone-map prune, ``might_contain`` can still say "definitely absent" and let the
reader skip the block read entirely. That is the mechanism the bloom test asserts
on (via ``SSTableReader.last_bloom_skipped``), not merely the returned ``None``.

Hashing is double hashing over a bit array: one blake2b digest is split into two
64-bit halves ``h1, h2`` and bit ``i`` is ``(h1 + i*h2) % m``. No false
negatives — that invariant is unit-tested.
"""

from __future__ import annotations

import hashlib
import math

_LN2 = math.log(2)


class BloomFilter:
    def __init__(self, bits: bytearray, k: int) -> None:
        self._bits = bits
        self._m = len(bits) * 8  # bit count (byte-aligned)
        self._k = k

    @staticmethod
    def build(keys: list[bytes], fp_rate: float = 0.01) -> BloomFilter:
        n = len(keys)
        if n == 0:
            return BloomFilter(bytearray(1), 1)
        m = max(8, math.ceil(-n * math.log(fp_rate) / (_LN2 * _LN2)))
        m = (m + 7) // 8 * 8  # round up to whole bytes
        k = max(1, round(m / n * _LN2))
        bits = bytearray(m // 8)
        bloom = BloomFilter(bits, k)
        for key in keys:
            bloom._add(key)
        return bloom

    @staticmethod
    def from_bytes(bits: bytes, k: int) -> BloomFilter:
        return BloomFilter(bytearray(bits), k)

    def to_bytes(self) -> bytes:
        return bytes(self._bits)

    @property
    def m_bits(self) -> int:
        return self._m

    @property
    def k(self) -> int:
        return self._k

    def _indexes(self, key: bytes):
        digest = hashlib.blake2b(key, digest_size=16).digest()
        h1 = int.from_bytes(digest[:8], "little")
        h2 = int.from_bytes(digest[8:], "little") or 1  # avoid a zero step
        for i in range(self._k):
            yield (h1 + i * h2) % self._m

    def _add(self, key: bytes) -> None:
        for idx in self._indexes(key):
            self._bits[idx >> 3] |= 1 << (idx & 7)

    def might_contain(self, key: bytes) -> bool:
        for idx in self._indexes(key):
            if not (self._bits[idx >> 3] & (1 << (idx & 7))):
                return False
        return True
