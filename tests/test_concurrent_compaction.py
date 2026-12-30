"""Two compactions at the same time: the one that finishes last must not undo the other."""

from __future__ import annotations

import s3lsm.engine as engine_module
from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from tests.recording_store import RecordingStore, engine_store

CONFIG = EngineConfig(bucket="mem", prefix="t", tiered_fanout=2)


def _engine(store: RecordingStore) -> Engine:
    with engine_store(store):
        return Engine.open(CONFIG)


def _run_during_merge(monkeypatch, other_work) -> None:
    """Call other_work once, after the next merge and before its commit."""
    real = engine_module.execute_compaction

    def merge_then_other_work(*args, **kwargs):
        monkeypatch.setattr(engine_module, "execute_compaction", real)
        result = real(*args, **kwargs)
        other_work()
        return result

    monkeypatch.setattr(engine_module, "execute_compaction", merge_then_other_work)


def test_late_compaction_does_not_bring_back_a_deleted_key(monkeypatch):
    store = RecordingStore()
    slow, fast = _engine(store), _engine(store)
    for key in ("k", "other"):
        slow.put(key, "v")
        slow.flush()

    def delete_and_compact():
        fast.delete("k")
        fast.flush()
        assert fast.maybe_compact().tombstones_dropped == 1

    _run_during_merge(monkeypatch, delete_and_compact)

    late = slow.maybe_compact()
    reader = _engine(store)
    assert reader.get("k") is None
    assert late is None  # gave up: its inputs were already replaced
    assert reader.get("other") == b"v"
    assert len(reader._manifests.load_current()[0].sstables) == 1


def test_late_compaction_is_dropped_when_the_other_one_left_no_file_at_all(monkeypatch):
    """Found with the TLA+ model (spec/): without a surviving key the other compaction
    writes no file, so only the check on the inputs can notice it."""
    store = RecordingStore()
    slow, fast = _engine(store), _engine(store)
    for value in ("v1", "v2"):
        slow.put("k", value)
        slow.flush()

    def delete_and_compact():
        fast.delete("k")
        fast.flush()
        assert fast.maybe_compact().entries_out == 0

    _run_during_merge(monkeypatch, delete_and_compact)

    late = slow.maybe_compact()
    reader = _engine(store)
    assert reader.get("k") is None
    assert late is None
    assert reader._manifests.load_current()[0].sstables == ()


def test_compaction_still_commits_when_only_a_flush_got_in_between(monkeypatch):
    store = RecordingStore()
    slow, fast = _engine(store), _engine(store)
    for key in ("k", "other"):
        slow.put(key, "v")
        slow.flush()

    def delete_and_flush():
        fast.delete("k")
        fast.flush()

    _run_during_merge(monkeypatch, delete_and_flush)

    assert slow.maybe_compact() is not None
    reader = _engine(store)
    assert reader.get("k") is None
    assert reader.get("other") == b"v"
