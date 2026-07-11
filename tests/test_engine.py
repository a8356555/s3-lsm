"""Engine integration tests (require MinIO)."""

from __future__ import annotations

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
    # both readable; the point is get() must not error crossing disjoint tables
    assert e.get("aaa") == b"1"
    assert e.get("zzz") == b"2"
    assert e.get("mmm") is None
