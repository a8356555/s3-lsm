"""Manifest serialization + immutability unit tests (no MinIO)."""

from __future__ import annotations

from s3lsm.manifest import Manifest, SSTableMeta


def _meta(key: str, mn: bytes, mx: bytes) -> SSTableMeta:
    return SSTableMeta(key=key, min_key=mn, max_key=mx, num_entries=1, size_bytes=10)


def test_empty():
    m = Manifest.empty()
    assert m.seq == 0
    assert m.sstables == ()


def test_json_roundtrip_with_non_utf8_keys():
    # keys are raw bytes and may not be valid UTF-8 → must survive via hex
    meta = _meta("sstable/x.sst", b"\xff\x00", b"\xfe\x01")
    m = Manifest.empty().with_added_sstable(meta)
    restored = Manifest.from_json(m.to_json())
    assert restored.seq == m.seq
    assert restored.sstables[0].min_key == b"\xff\x00"
    assert restored.sstables[0].max_key == b"\xfe\x01"
    assert restored.sstables[0].key == "sstable/x.sst"


def test_with_added_sstable_is_immutable():
    base = Manifest.empty()
    new = base.with_added_sstable(_meta("s1", b"a", b"b"))
    # original untouched
    assert base.seq == 0
    assert base.sstables == ()
    # new is a fresh object with seq bumped
    assert new.seq == 1
    assert len(new.sstables) == 1


def test_seq_monotonic_on_chain():
    m = Manifest.empty()
    for i in range(5):
        m = m.with_added_sstable(_meta(f"s{i}", b"a", b"z"))
    assert m.seq == 5
    assert len(m.sstables) == 5
