"""Bloom filter correctness (no MinIO)."""

from __future__ import annotations

from s3lsm.bloom import BloomFilter


def _keys(n: int) -> list[bytes]:
    return [f"key{i:06d}".encode() for i in range(n)]


def test_no_false_negatives():
    keys = _keys(1000)
    bloom = BloomFilter.build(keys, fp_rate=0.01)
    # every inserted key MUST report present (correctness invariant)
    for k in keys:
        assert bloom.might_contain(k)


def test_false_positive_rate_in_ballpark():
    keys = _keys(2000)
    bloom = BloomFilter.build(keys, fp_rate=0.01)
    absent = [f"absent{i:06d}".encode() for i in range(5000)]
    fps = sum(1 for k in absent if bloom.might_contain(k))
    rate = fps / len(absent)
    # target 1%; allow generous slack, but it must be far below "always yes"
    assert rate < 0.05, rate


def test_to_from_bytes_roundtrip():
    keys = _keys(500)
    bloom = BloomFilter.build(keys, fp_rate=0.01)
    restored = BloomFilter.from_bytes(bloom.to_bytes(), bloom.k)
    assert restored.m_bits == bloom.m_bits
    for k in keys:
        assert restored.might_contain(k)


def test_empty_keys_builds_valid_filter():
    bloom = BloomFilter.build([], fp_rate=0.01)
    # no keys inserted → nothing is present
    assert not bloom.might_contain(b"anything")
