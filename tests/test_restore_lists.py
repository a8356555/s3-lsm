"""Restore: the obsolete list and the WAL high-water mark.

In-memory model of S3 (tests/crash/faulty_store.py), not MinIO.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from s3lsm import wal
from s3lsm.engine import Engine
from tests.flaky_store import BASE, _open

WAL = replace(BASE, durability="batched_wal")


def test_restore_does_not_bring_back_a_stale_log_object(store, monkeypatch):
    e = _open(WAL)
    e.put("k", "old")
    e.flush()
    snap = e.snapshots()[0].manifest_key
    e.put("k", "new")
    real = wal.retire_all

    def crash(*args):
        raise RuntimeError("crash before the log is deleted")

    monkeypatch.setattr(wal, "retire_all", crash)
    with pytest.raises(RuntimeError):
        e.flush()
    monkeypatch.setattr(wal, "retire_all", real)

    e2 = _open(WAL)
    before = e2.current_manifest().flushed_wal_seq
    e2.restore(snap)
    assert e2.current_manifest().flushed_wal_seq >= before
    assert e2.get("k") == b"old"
    assert _open(WAL).get("k") == b"old"  # reopening must not replay "new"


# -- 5. restore and the obsolete list ---------------------------------------------


def _lists(e: Engine) -> tuple[set[str], set[str]]:
    m = e.current_manifest()
    return {s.key for s in m.sstables}, {o.key for o in m.obsolete}


def test_restore_moves_files_it_drops_to_the_obsolete_list(store):
    e = _open()
    e.put("a", "1")
    e.flush()
    snap = e.snapshots()[0].manifest_key
    e.put("b", "2")
    e.flush()
    e.restore(snap)
    live, obsolete = _lists(e)
    assert set(store.sstables()) == live | obsolete
    assert not live & obsolete
    far = datetime.now(UTC) + timedelta(days=9)
    assert len(e.collect_garbage(grace_seconds=0, now=far)) == 1
    assert set(store.sstables()) == live
    assert _open().get("a") == b"1"


def test_restore_takes_files_that_are_live_again_off_the_obsolete_list(store):
    e = _open()
    e.put("a", "1")
    e.flush()
    e.put("b", "2")
    e.flush()
    snap = e.snapshots()[0].manifest_key
    assert e.maybe_compact()  # both files become obsolete, one merged file is live
    e.restore(snap)  # both files are live again, the merged file is not
    live, obsolete = _lists(e)
    assert len(live) == 2 and len(obsolete) == 1
    assert not live & obsolete
    far = datetime.now(UTC) + timedelta(days=9)
    e.collect_garbage(grace_seconds=0, now=far)
    fresh = _open()
    assert (fresh.get("a"), fresh.get("b")) == (b"1", b"2")
    assert set(store.sstables()) == live
