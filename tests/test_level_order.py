"""Which of two files holds the newer value of a key: the lower level, then the later commit.

Until 2026-12-29 only ``created_seq`` decided. A leveled compaction from level 1 to level 2
gave its output the highest ``created_seq`` of its inputs, which could be higher than that of
a newer file still on level 1. Reads then returned the old value (FINDINGS, Finding 19).
In-memory store.
"""

from __future__ import annotations

import random
from dataclasses import replace

import pytest

import s3lsm.engine as engine_module
from s3lsm.compaction import merge_entries
from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from s3lsm.manifest import SSTableMeta
from s3lsm.sstable import SSTableReader, encode_sstable
from tests.recording_store import RecordingStore, engine_store

LEVELED = EngineConfig(
    bucket="mem",
    prefix="t",
    memtable_flush_threshold_bytes=1 << 30,
    compaction_strategy="leveled",
    leveled_l0_max=1,
    leveled_fanout=2,
)
TIERED = replace(LEVELED, compaction_strategy="tiered", tiered_fanout=2)
SPLIT = replace(LEVELED, compaction_target_file_bytes=200)  # about 10 rows of the random runs


@pytest.fixture(autouse=True)
def store():
    s = RecordingStore()
    with engine_store(s):
        yield s


def _compact(engine: Engine) -> None:
    while engine.maybe_compact() is not None:
        pass


def _flush(engine: Engine, batch: dict[str, str | None]) -> None:
    for key, value in batch.items():
        engine.delete(key) if value is None else engine.put(key, value)
    engine.flush()


def _deepest(engine: Engine) -> int:
    return max((s.level for s in engine.current_manifest().sstables), default=0)


# -- leveled, past level 1 ----------------------------------------------------------


@pytest.mark.parametrize("newest", ["NEW", None], ids=["overwrite", "delete"])
def test_a_push_to_level_2_does_not_hide_a_newer_file_on_level_1(newest):
    engine = Engine.open(LEVELED)
    for batch in (
        {"b": "1", "t": "OLD"},
        {"v": "1"},
        {"w": "1"},
        {"s": "1", "t": newest, "v": "2"},
        {"a": "1", "c": "1"},
    ):
        _flush(engine, batch)
        _compact(engine)
    assert _deepest(engine) == 2
    want = None if newest is None else newest.encode()
    assert engine.get("t") == want
    assert dict(engine.scan()).get(b"t") == want


def _run_random(seed: int, configs: list[EngineConfig], flushes: int = 150) -> int:
    """Random puts and deletes in narrow key windows, compacting after each flush.
    ``configs`` take turns, 10 flushes each. After every flush a scan, and at the end a
    get of every key, must equal a dict. Returns the deepest level reached."""
    rng = random.Random(seed)
    truth: dict[bytes, bytes] = {}
    deepest = 0
    engines = [Engine.open(c) for c in configs]
    for flush in range(flushes):
        engine = engines[flush // 10 % len(engines)]
        base = rng.randrange(960)
        batch: dict[str, str | None] = {}
        for op in range(20):
            batch[f"{base + rng.randrange(40):04d}"] = (
                None if rng.random() < 0.25 else f"{flush}-{op}"
            )
        _flush(engine, batch)
        for key, value in batch.items():
            if value is None:
                truth.pop(key.encode(), None)
            else:
                truth[key.encode()] = value.encode()
        _compact(engine)
        deepest = max(deepest, _deepest(engine))
        assert dict(engine.scan()) == truth, f"seed {seed}, wrong after flush {flush}"
    for i in range(1000):
        key = f"{i:04d}"
        assert engine.get(key) == truth.get(key.encode()), f"seed {seed}, get({key})"
    return deepest


@pytest.mark.parametrize("seed", range(20))
@pytest.mark.parametrize(
    "config", [LEVELED, TIERED, SPLIT], ids=["leveled", "tiered", "leveled, split output"]
)
def test_reads_equal_a_dict_after_many_compactions(config, seed):
    assert _run_random(seed, [config]) >= 2


@pytest.mark.parametrize("seed", range(20))
def test_reads_equal_a_dict_when_the_strategy_changes(seed):
    """The strategy is a config value, so the same bucket can be opened with the other one.
    Tiered leaves overlapping files on level 1 and deeper; leveled has to cope with them."""
    assert _run_random(seed, [TIERED, LEVELED]) >= 2


@pytest.mark.parametrize("seed", range(10))
def test_reads_equal_a_dict_when_the_split_is_turned_on_and_off(seed):
    assert _run_random(seed, [TIERED, SPLIT, LEVELED, SPLIT]) >= 2


def test_leveled_takes_a_whole_chain_of_overlapping_files_that_tiered_left():
    """Level 1 holds k..z with the old k, b..k with the new k, and a..c. Leveled pushes a..c.
    It has to take b..k with it, and because of that also k..z."""
    tiered = Engine.open(TIERED)
    for batch in ({"k": "OLD", "z": "1"}, {"b": "1", "k": "NEW"}, {"a": "1", "c": "1"}):
        for part in batch.items():
            _flush(tiered, dict([part]))
        assert tiered.maybe_compact() is not None
    assert [s.level for s in tiered.current_manifest().sstables] == [1, 1, 1]
    leveled = Engine.open(LEVELED)
    _compact(leveled)
    assert _deepest(leveled) == 2
    assert leveled.get("k") == b"NEW"


def test_merge_prefers_the_lower_level_over_the_higher_created_seq():
    def table(level: int, created_seq: int, value: bytes):
        meta = SSTableMeta("s", b"k", b"k", 1, 1, level=level, created_seq=created_seq)
        return meta, SSTableReader(encode_sstable([(b"k", value)]))

    newer, older = table(1, 4, b"NEW"), table(2, 9, b"OLD")
    for inputs in ([newer, older], [older, newer]):
        assert dict(merge_entries(inputs, drop_tombstones=False)[0]) == {b"k": b"NEW"}


# -- restore and created_seq -----------------------------------------------------------


def test_compaction_is_dropped_when_a_restore_brought_back_older_files(monkeypatch):
    """The merge plans on {c, d} at level 0. A restore then makes the older {a, b} live
    again at level 0. Committing the merge would put c and d below a and b."""
    engine, other = Engine.open(TIERED), Engine.open(TIERED)
    _flush(engine, {"k": "a"})
    _flush(engine, {"k": "b"})
    real = engine_module.execute_compaction

    def during_merge(action):
        def merge(*args, **kwargs):
            monkeypatch.setattr(engine_module, "execute_compaction", real)
            result = real(*args, **kwargs)
            action()
            return result

        monkeypatch.setattr(engine_module, "execute_compaction", merge)

    def flush_two():
        _flush(other, {"k": "c"})
        _flush(other, {"k": "d"})

    during_merge(flush_two)
    assert engine.maybe_compact() is not None  # {a, b} merged, {c, d} stay on level 0
    before = next(
        s.manifest_key for s in engine.snapshots() if s.seq == engine.current_manifest().seq - 1
    )
    during_merge(lambda: other.restore(before))
    late = engine.maybe_compact()
    assert Engine.open(TIERED).get("k") == b"d"
    assert late is None


def test_a_write_after_restoring_a_snapshot_of_a_longer_branch_is_the_newest():
    main = Engine.open(TIERED)
    _flush(main, {"k": "base"})
    dev = main.branch("dev")
    for i in range(5):
        _flush(dev, {"k": f"dev {i}"})
    main.restore(dev.snapshots()[0].manifest_key)
    _flush(main, {"k": "written after the restore"})
    assert main.get("k") == b"written after the restore"
