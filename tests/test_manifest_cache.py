"""Manifest cache: reuse the body of a known manifest, always read the pointer."""

from __future__ import annotations

from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from tests.recording_store import RecordingStore, engine_store

CONFIG = EngineConfig(bucket="mem", prefix="t")


def _engine(store: RecordingStore) -> Engine:
    with engine_store(store):
        return Engine.open(CONFIG)


def _store_with(key: str, value: str) -> RecordingStore:
    store = RecordingStore()
    e = _engine(store)
    e.put(key, value)
    e.flush()
    return store


def test_repeated_gets_read_the_manifest_once_and_the_pointer_every_time():
    store = _store_with("k", "v")
    reader = _engine(store)
    store.reads.clear()
    for _ in range(5):
        assert reader.get("k") == b"v"
    assert len(store.reads_of("manifest/")) == 1
    assert len(store.reads_of("CURRENT")) == 5


def test_reader_sees_a_commit_from_another_engine():
    store = _store_with("k", "v1")
    reader, writer = _engine(store), _engine(store)
    assert reader.get("k") == b"v1"  # the reader has cached the first manifest
    writer.put("k", "v2")
    writer.flush()
    assert reader.get("k") == b"v2"


def test_own_commit_is_cached():
    store = _store_with("k", "v1")
    e = _engine(store)
    e.put("k", "v2")
    e.flush()
    store.reads.clear()
    assert e.get("k") == b"v2"
    assert store.reads_of("manifest/") == []


def test_cached_manifest_equals_the_stored_one():
    store = _store_with("k", "v1")
    e = _engine(store)
    e.put("j", "v2")
    e.flush()
    assert e.current_manifest() == _engine(store).current_manifest()
