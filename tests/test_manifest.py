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


# -- Phase 2: created_seq / level / obsolete --------------------------------

def test_added_sstable_stamps_created_seq():
    m = Manifest.empty().with_added_sstable(_meta("s0", b"a", b"z"))
    assert m.sstables[0].created_seq == 1  # == the new manifest seq
    m2 = m.with_added_sstable(_meta("s1", b"a", b"z"))
    assert m2.sstables[1].created_seq == 2


def test_live_by_recency_orders_by_created_seq_desc():
    m = Manifest.empty()
    for i in range(3):
        m = m.with_added_sstable(_meta(f"s{i}", b"a", b"z"))
    order = [s.key for s in m.live_by_recency()]
    assert order == ["s2", "s1", "s0"]  # newest first


def test_level_and_obsolete_json_roundtrip():
    meta = SSTableMeta("s", b"a", b"z", 1, 10, level=2, created_seq=7)
    m = Manifest(seq=7, sstables=(meta,), created_at="t")
    m = m.with_compaction({"s"}, [], now="2026-07-12T00:00:00Z")
    restored = Manifest.from_json(m.to_json())
    assert restored.sstables == ()  # input removed
    assert restored.obsolete[0].key == "s"
    assert restored.obsolete[0].obsolete_at == "2026-07-12T00:00:00Z"


def test_with_compaction_swaps_inputs_for_outputs():
    a = SSTableMeta("a", b"a", b"m", 1, 10, level=0, created_seq=1)
    b = SSTableMeta("b", b"n", b"z", 1, 10, level=0, created_seq=2)
    out = SSTableMeta("out", b"a", b"z", 2, 20, level=1, created_seq=2)
    m = Manifest(seq=2, sstables=(a, b), created_at="t")
    m2 = m.with_compaction({"a", "b"}, [out], now="2026-07-12T00:00:00Z")
    assert {s.key for s in m2.sstables} == {"out"}
    assert {o.key for o in m2.obsolete} == {"a", "b"}
    assert m.sstables == (a, b)  # original untouched (immutability)


def test_with_gc_drops_obsolete_entries():
    a = SSTableMeta("a", b"a", b"m", 1, 10, created_seq=1)
    m = Manifest(seq=1, sstables=(a,), created_at="t")
    m = m.with_compaction({"a"}, [], now="2026-07-12T00:00:00Z")
    assert len(m.obsolete) == 1
    m = m.with_gc({"a"})
    assert m.obsolete == ()
