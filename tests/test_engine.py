"""Engine integration tests (require MinIO)."""

from __future__ import annotations

from dataclasses import replace

import pytest

from s3lsm.engine import Engine

pytestmark = pytest.mark.integration


def test_put_get_before_flush(engine):
    engine.put("a", "1")
    assert engine.get("a") == b"1"


def test_get_after_flush(engine):
    engine.put("a", "1")
    engine.put("b", "2")
    engine.flush()
    # memtable is now empty; values must come back from the SSTable via manifest
    assert engine.get("a") == b"1"
    assert engine.get("b") == b"2"
    assert engine.get("missing") is None


def test_newest_sstable_wins_across_flushes(engine):
    engine.put("k", "old")
    engine.flush()
    engine.put("k", "new")
    engine.flush()
    # two SSTables both contain "k"; newest → oldest scan must return "new"
    assert engine.get("k") == b"new"


def test_flush_empty_is_noop(engine):
    assert engine.flush() is None


def test_reopen_sees_committed_data(config):
    e1 = Engine.open(config)
    e1.put("persisted", "yes")
    e1.flush()
    # a brand-new Engine over the same bucket/prefix must recover the data
    e2 = Engine.open(config)
    assert e2.get("persisted") == b"yes"


def test_manifest_zone_map_skips_unrelated_sstable(config):
    e = Engine.open(config)
    e.put("aaa", "1")
    e.flush()  # SSTable #1 covers only "aaa"
    e.put("zzz", "2")
    e.flush()  # SSTable #2 covers only "zzz"

    # correctness: both readable, miss returns None across disjoint tables
    assert e.get("aaa") == b"1"
    # ⚠ anti-fraud: with 2 disjoint SSTables, a hit on "aaa" must consult exactly
    # ONE reader — the "zzz" SSTable is pruned by the manifest zone map. If the
    # prune is removed, both readers get consulted and this becomes 2 (red).
    assert e.last_sstables_read == 1

    assert e.get("zzz") == b"2"
    assert e.last_sstables_read == 1

    # a key inside neither SSTable's range must prune BOTH → zero readers loaded
    assert e.get("mmm") is None
    assert e.last_sstables_read == 0


# -- Phase 2: delete / tombstone --------------------------------------------

def test_delete_hides_value_before_flush(engine):
    engine.put("a", "1")
    engine.delete("a")
    assert engine.get("a") is None


def test_tombstone_in_newer_sstable_shadows_older_value(config):
    e = Engine.open(config)
    e.put("k", "v")
    e.flush()  # SSTable #1: k=v
    e.delete("k")
    e.flush()  # SSTable #2: k=tombstone (newer created_seq)
    # newest source wins: the tombstone, not the older value
    assert e.get("k") is None
    # a fresh engine (no memtable) must reach the same verdict via manifest
    assert Engine.open(config).get("k") is None


# -- Phase 2: range scan ----------------------------------------------------

def test_scan_merges_sources_and_skips_tombstones(config):
    e = Engine.open(config)
    e.put("a", "1")
    e.put("b", "2")
    e.flush()
    e.put("c", "3")
    e.delete("b")  # b deleted in a newer source
    assert list(e.scan("a", "z")) == [(b"a", b"1"), (b"c", b"3")]


def test_scan_zone_map_skips_nonoverlapping_sstables(config):
    e = Engine.open(config)
    for k in ("aaa", "mmm", "zzz"):
        e.put(k, k)
        e.flush()  # one disjoint SSTable each
    got = list(e.scan("aa", "ab"))
    assert got == [(b"aaa", b"aaa")]
    # ⚠ only the overlapping SSTable was opened, not all three
    assert e.last_scan_sstables_opened == 1


# -- Phase 2: compaction ----------------------------------------------------

def test_compaction_merges_sstables_and_preserves_data(config):
    cfg = replace(config, compaction_strategy="tiered", tiered_fanout=2)
    e = Engine.open(cfg)
    e.put("a", "1")
    e.flush()
    e.put("b", "2")
    e.flush()
    assert len(e.current_manifest().sstables) == 2

    stats = e.maybe_compact()
    assert stats is not None
    assert stats.inputs_read == 2  # ⚠ both input SSTables really read

    manifest = e.current_manifest()
    assert len(manifest.sstables) == 1  # merged into one
    assert manifest.sstables[0].level == 1
    assert len(manifest.obsolete) == 2  # inputs retired (delayed deletion)
    # data survives the merge, via a fresh engine (no memtable/cache)
    fresh = Engine.open(cfg)
    assert fresh.get("a") == b"1"
    assert fresh.get("b") == b"2"
