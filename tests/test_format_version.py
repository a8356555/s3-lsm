"""A manifest or pointer from a newer format is refused, not read and rewritten.

Before 2026-12-29 ``format_version`` was written but never checked: a reader ignored the
fields it did not know, and its next commit wrote the manifest back without them.
In-memory store.
"""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from s3lsm import UnsupportedFormat
from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from tests.recording_store import RecordingStore, engine_store

CONFIG = EngineConfig(bucket="mem", prefix="t", tiered_fanout=2)
WAL = replace(CONFIG, durability="batched_wal")


@pytest.fixture
def store():
    s = RecordingStore()
    with engine_store(s):
        engine = Engine.open(CONFIG)
        for value in ("1", "2"):
            engine.put("k", value)
            engine.flush()
        yield s


def _raise_version(store: RecordingStore, part: str) -> None:
    for key, (body, etag) in store.objects.items():
        if part in key:
            doc = {**json.loads(body), "format_version": 99, "new_field": ["k"]}
            store.objects[key] = (json.dumps(doc).encode(), etag)


def _put_and_flush(config: EngineConfig = CONFIG) -> None:
    engine = Engine.open(config)
    engine.put("k", "3")
    engine.flush()


PATHS = {
    "open with the WAL": lambda snap: Engine.open(WAL),
    "get": lambda snap: Engine.open(CONFIG).get("k"),
    "scan": lambda snap: list(Engine.open(CONFIG).scan()),
    "commit": lambda snap: _put_and_flush(),
    "compaction": lambda snap: Engine.open(CONFIG).maybe_compact(),
    "GC": lambda snap: Engine.open(CONFIG).collect_garbage(),
    "restore": lambda snap: Engine.open(CONFIG).restore(snap),
    "branch": lambda snap: Engine.open(CONFIG).branch("dev"),
    "snapshots": lambda snap: Engine.open(CONFIG).snapshots(),
}


@pytest.mark.parametrize("part", ["/manifest/", "/CURRENT"])
@pytest.mark.parametrize("path", PATHS)
def test_a_newer_format_is_refused_and_left_alone(store, path, part):
    snapshot = Engine.open(CONFIG).snapshots()[-1].manifest_key
    _raise_version(store, part)
    before = dict(store.objects)
    with pytest.raises(UnsupportedFormat, match="99"):
        PATHS[path](snapshot)
    # A refused flush has already written its SSTable; nothing else may change.
    assert {k: v for k, v in store.objects.items() if "/sstable/" not in k} == {
        k: v for k, v in before.items() if "/sstable/" not in k
    }
    assert before.items() <= store.objects.items()


def test_restore_refuses_a_snapshot_from_a_newer_format(store):
    engine = Engine.open(CONFIG)
    snapshot = engine.snapshots()[-1].manifest_key
    _raise_version(store, snapshot)
    with pytest.raises(UnsupportedFormat):
        engine.restore(snapshot)
    assert engine.get("k") == b"2"


def test_gc_refuses_when_another_branch_has_a_newer_format(store):
    """GC reads every branch head to learn which files are in use. If it cannot read
    one, it must delete nothing."""
    engine = Engine.open(CONFIG)
    engine.branch("dev")
    assert engine.maybe_compact() is not None
    _raise_version(store, "/CURRENT-dev")
    before = dict(store.objects)
    with pytest.raises(UnsupportedFormat):
        engine.collect_garbage(grace_seconds=0)
    assert store.objects == before


@pytest.mark.parametrize("version", [1, 2])
def test_supported_versions_are_read(store, version):
    for key, (body, etag) in store.objects.items():
        if "/sstable/" not in key:
            doc = {**json.loads(body), "format_version": version}
            store.objects[key] = (json.dumps(doc).encode(), etag)
    assert Engine.open(CONFIG).get("k") == b"2"
