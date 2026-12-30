"""Leveled compaction that cuts its output into files of about a target size (Finding 23).

In-memory store. The crash scan of the same option is in tests/test_crash_property.py.
"""

from __future__ import annotations

import random
from dataclasses import replace

import pytest

from s3lsm.compaction import split_items
from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from s3lsm.record import TOMBSTONE
from s3lsm.sstable import entry_size
from tests.recording_store import RecordingStore, engine_store

SPLIT = EngineConfig(
    bucket="mem",
    prefix="t",
    memtable_flush_threshold_bytes=1 << 30,
    compaction_strategy="leveled",
    leveled_l0_max=1,
    leveled_fanout=2,
    compaction_target_file_bytes=300,
)


@pytest.fixture(autouse=True)
def store():
    s = RecordingStore()
    with engine_store(s):
        yield s


def _compact(engine: Engine, limit: int = 50) -> int:
    """Compact until nothing is due. Fails if that takes more than ``limit`` jobs."""
    for jobs in range(limit):
        if engine.maybe_compact() is None:
            return jobs
    raise AssertionError(f"compaction still busy after {limit} jobs")


def _files(engine: Engine, level: int) -> list:
    tables = engine.current_manifest().sstables
    return sorted((s for s in tables if s.level == level), key=lambda s: s.min_key)


def _assert_levels_are_apart(engine: Engine) -> None:
    for level in {s.level for s in engine.current_manifest().sstables} - {0}:
        files = _files(engine, level)
        for left, right in zip(files, files[1:], strict=False):
            assert left.max_key < right.min_key, f"overlap on level {level}"


def _load(engine: Engine, rows: int, value_bytes: int = 87) -> None:
    for i in range(rows):
        engine.put(f"{i:04d}", bytes(value_bytes))  # 100 bytes per entry by default
    engine.flush()


# -- where the cuts are ------------------------------------------------------------


def _items(sizes: list[int]) -> list[tuple[bytes, bytes]]:
    """One entry per size: 4 bytes of key, 9 bytes of framing, the rest is value."""
    return [(f"{i:04d}".encode(), bytes(n - 13)) for i, n in enumerate(sizes)]


@pytest.mark.parametrize(
    ("sizes", "target", "runs"),
    [
        ([], 100, []),
        ([100] * 6, 0, [6]),  # 0 = off
        ([100] * 6, 200, [2, 2, 2]),
        ([100] * 9, 400, [5, 4]),  # and not 4, 4 and a rest of 1
        ([100] * 2, 10_000, [2]),  # less than half the target
        ([5000], 100, [1]),  # one entry larger than the target
        ([20, 5000, 20, 20, 20], 100, [2, 3]),  # it passes many cuts, but makes one
        ([20, 20, 5000], 100, [3]),
        ([100] * 3, 1, [1, 1, 1]),  # never more files than keys
    ],
)
def test_cuts(sizes, target, runs):
    items = _items(sizes)
    parts = split_items(items, target)
    assert [len(p) for p in parts] == runs
    assert [x for p in parts for x in p] == items


def test_random_cuts_keep_every_entry_and_stay_near_the_target():
    rng = random.Random(1)
    for _ in range(300):
        items = _items([rng.randrange(13, 60) for _ in range(rng.randrange(1, 200))])
        items = [(k, TOMBSTONE if rng.random() < 0.2 else v) for k, v in items]
        target = rng.randrange(100, 2000)
        parts = split_items(items, target)
        assert [x for p in parts for x in p] == items
        sizes = [sum(entry_size(k, v) for k, v in p) for p in parts]
        assert all(p for p in parts)
        if len(sizes) > 1:
            assert max(sizes) <= 1.5 * target + 60
            assert min(sizes) >= target / 1.5 - 60


# -- the option ----------------------------------------------------------------------


def test_off_by_default_one_compaction_writes_one_file():
    assert EngineConfig(bucket="mem").compaction_target_file_bytes == 0
    engine = Engine.open(replace(SPLIT, compaction_target_file_bytes=0))
    _load(engine, 500)
    assert _compact(engine) == 1
    assert len(engine.current_manifest().sstables) == 1


def test_tiered_and_negative_sizes_are_refused():
    with pytest.raises(ValueError, match="needs compaction_strategy='leveled'"):
        EngineConfig(bucket="mem", compaction_target_file_bytes=1000)
    with pytest.raises(ValueError, match="needs compaction_strategy='leveled'"):
        replace(SPLIT, compaction_strategy="tiered")
    with pytest.raises(ValueError, match="negative"):
        replace(SPLIT, compaction_target_file_bytes=-1)


def test_all_outputs_are_committed_in_one_manifest(store):
    engine = Engine.open(replace(SPLIT, leveled_fanout=100))
    _load(engine, 30)
    seq = engine.current_manifest().seq
    assert engine.maybe_compact() is not None
    manifest = engine.current_manifest()
    assert manifest.seq == seq + 1
    assert [s.num_entries for s in _files(engine, 1)] == [3] * 10
    assert {s.created_seq for s in manifest.sstables} == {manifest.seq}
    _assert_levels_are_apart(engine)


def test_a_small_change_rewrites_only_the_file_it_touches():
    engine = Engine.open(replace(SPLIT, leveled_fanout=100))
    _load(engine, 30)
    _compact(engine)
    before = {s.key for s in _files(engine, 1)}
    engine.put("0010", bytes(87))
    engine.flush()
    assert _compact(engine) == 1
    after = {s.key for s in _files(engine, 1)}
    assert len(after) == 10
    assert len(before & after) == 9


def test_output_that_is_empty_leaves_no_file():
    engine = Engine.open(replace(SPLIT, leveled_l0_max=2))
    _load(engine, 30)
    for i in range(30):
        engine.delete(f"{i:04d}")
    engine.flush()
    assert _compact(engine) == 1
    assert engine.current_manifest().sstables == ()
    assert dict(engine.scan()) == {}
    engine.put("a", "1")
    engine.flush()
    _compact(engine)
    assert dict(Engine.open(SPLIT).scan()) == {b"a": b"1"}


def test_a_value_larger_than_the_target_gets_a_file_and_reads_back():
    engine = Engine.open(replace(SPLIT, leveled_fanout=100))
    want = {f"{i}".encode(): bytes([i]) * (5000 if i == 4 else 80) for i in range(10)}
    for k, v in want.items():
        engine.put(k, v)
    engine.flush()
    _compact(engine)
    _assert_levels_are_apart(engine)
    assert len(engine.current_manifest().sstables) > 1
    reader = Engine.open(SPLIT)
    assert dict(reader.scan()) == want
    assert {k: reader.get(k) for k in want} == want


# -- the size limit of a level ---------------------------------------------------------


def test_a_large_merge_settles_in_one_more_job_on_level_2():
    """One merge writes 100 files and level 1 may hold 10. The other 90 go to level 2
    together. With a limit of 10 on every level they would sink to level 10."""
    engine = Engine.open(replace(SPLIT, leveled_fanout=10))
    _load(engine, 300)
    assert _compact(engine) == 2
    assert (len(_files(engine, 1)), len(_files(engine, 2))) == (10, 90)
    _assert_levels_are_apart(engine)
    assert len(dict(Engine.open(SPLIT).scan())) == 300


# -- against a dict --------------------------------------------------------------------


@pytest.mark.parametrize("seed", range(20))
def test_random_runs_equal_a_dict(seed):
    """Puts, deletes, flushes, single compactions, compactions until nothing is due, GC
    and reopened engines in random order. Values are 0 to 900 bytes, the target is 300.
    Fanout 2 or 3 pushes files to level 2 and deeper."""
    rng = random.Random(seed)
    config = replace(SPLIT, leveled_l0_max=rng.randint(1, 3), leveled_fanout=rng.randint(2, 3))
    engine = Engine.open(config)
    truth: dict[bytes, bytes] = {}
    deepest = widest = 0
    for _ in range(150):
        base = rng.randrange(360)
        for _ in range(rng.randrange(1, 40)):
            key = f"{base + rng.randrange(40):04d}".encode()
            if rng.random() < 0.3:
                engine.delete(key)
                truth.pop(key, None)
            else:
                truth[key] = rng.randbytes(rng.choice((0, 5, 20, 60, 60, 900)))
                engine.put(key, truth[key])
        if rng.random() < 0.8:
            engine.flush()
        action = rng.random()
        if action < 0.4:
            engine.maybe_compact()
        elif action < 0.8:
            _compact(engine)
        elif action < 0.9 and engine.current_manifest() is not None:
            engine.collect_garbage(grace_seconds=0)
        if engine.current_manifest() is not None:
            _assert_levels_are_apart(engine)
            levels = [s.level for s in engine.current_manifest().sstables]
            deepest = max([deepest, *levels])
            widest = max([widest, *(levels.count(n) for n in set(levels) - {0})])
        assert dict(engine.scan()) == truth
        lo, hi = sorted(f"{rng.randrange(400):04d}".encode() for _ in range(2))
        part = {k: v for k, v in truth.items() if lo <= k < hi}
        assert dict(engine.scan(lo, hi)) == part
        for key in (f"{rng.randrange(400):04d}".encode() for _ in range(10)):
            assert engine.get(key) == truth.get(key)
    engine.flush()
    _compact(engine)
    reader = Engine.open(config)
    assert dict(reader.scan()) == truth
    for i in range(400):
        key = f"{i:04d}".encode()
        assert reader.get(key) == truth.get(key)
    assert deepest >= 2
    assert widest >= 4
