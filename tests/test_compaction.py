"""Compaction strategies + merge executor. Pure unit tests (no MinIO)."""

from __future__ import annotations

from s3lsm.compaction import (
    LeveledStrategy,
    TieredStrategy,
    merge_entries,
)
from s3lsm.manifest import Manifest, SSTableMeta
from s3lsm.record import TOMBSTONE
from s3lsm.sstable import SSTableReader, encode_sstable


def _reader(items):
    return SSTableReader(encode_sstable(sorted(items), block_size=1 << 20))


def _meta(key, min_k, max_k, level=0, created_seq=0):
    return SSTableMeta(key, min_k, max_k, 1, 100, level=level, created_seq=created_seq)


def _manifest(sstables):
    return Manifest(seq=len(sstables), sstables=tuple(sstables), created_at="t")


# -- strategy planning ------------------------------------------------------

def test_tiered_triggers_at_fanout():
    metas = [_meta(f"s{i}", b"a", b"z", level=0, created_seq=i) for i in range(3)]
    assert TieredStrategy(fanout=4).plan(_manifest(metas)) is None
    metas.append(_meta("s3", b"a", b"z", level=0, created_seq=3))
    job = TieredStrategy(fanout=4).plan(_manifest(metas))
    assert job is not None
    assert len(job.inputs) == 4
    assert job.output_level == 1


def test_leveled_plan_differs_from_tiered():
    # 4 L0 files + one overlapping L1 file. Tiered merges only the L0 group;
    # leveled pulls the overlapping L1 file into the job too → different inputs.
    l0 = [_meta(f"l0_{i}", b"a", b"m", level=0, created_seq=i) for i in range(4)]
    l1 = [_meta("l1_0", b"b", b"c", level=1, created_seq=10)]
    manifest = _manifest(l0 + l1)
    tiered = TieredStrategy(fanout=4).plan(manifest)
    leveled = LeveledStrategy(l0_max=4).plan(manifest)
    assert {m.key for m in tiered.inputs} == {m.key for m in l0}
    assert "l1_0" in {m.key for m in leveled.inputs}
    assert {m.key for m in tiered.inputs} != {m.key for m in leveled.inputs}


# -- merge executor ---------------------------------------------------------

def test_merge_newest_created_seq_wins():
    old = (_meta("old", b"k", b"k", created_seq=1), _reader([(b"k", b"OLD")]))
    new = (_meta("new", b"k", b"k", created_seq=2), _reader([(b"k", b"NEW")]))
    out, stats = merge_entries([old, new], drop_tombstones=False)
    assert dict(out)[b"k"] == b"NEW"
    assert stats.inputs_read == 2  # ⚠ both inputs actually read


def test_merge_output_contains_keys_from_all_inputs():
    a = (_meta("a", b"k1", b"k1", created_seq=1), _reader([(b"k1", b"1")]))
    b = (_meta("b", b"k2", b"k2", created_seq=2), _reader([(b"k2", b"2")]))
    out, stats = merge_entries([a, b], drop_tombstones=False)
    # ⚠ a full-scan-also-correct impl can't fake this: both keys must be present,
    # which is only possible if BOTH inputs were read and merged.
    assert dict(out) == {b"k1": b"1", b"k2": b"2"}
    assert stats.inputs_read == 2
    assert stats.entries_in == 2


def test_full_compaction_drops_tombstone_partial_preserves():
    a = (_meta("a", b"k", b"k", created_seq=1), _reader([(b"k", b"v")]))
    b = (_meta("b", b"k", b"k", created_seq=2), _reader([(b"k", TOMBSTONE)]))
    dropped, s1 = merge_entries([a, b], drop_tombstones=True)
    assert dropped == []  # tombstone shadowed the value and was then dropped
    assert s1.tombstones_dropped == 1
    preserved, s2 = merge_entries([a, b], drop_tombstones=False)
    assert dict(preserved)[b"k"] is TOMBSTONE  # kept when not a full compaction
    assert s2.tombstones_dropped == 0
