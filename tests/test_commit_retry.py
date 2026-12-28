"""Commit retry: limited, with growing random waits, and safe when it gives up.

In-memory store. ``time.sleep`` is replaced, so the tests do not wait.
"""

from __future__ import annotations

from dataclasses import replace

import pytest

from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from s3lsm.errors import CommitConflict, S3LSMError
from tests.recording_store import RecordingStore, engine_store

CONFIG = EngineConfig(
    bucket="mem",
    prefix="t",
    commit_max_attempts=6,
    commit_backoff_base_seconds=0.1,
    commit_backoff_max_seconds=0.5,
)


class ContendedStore(RecordingStore):
    """Rejects the next ``conflicts`` pointer swaps, as if another writer won."""

    def __init__(self) -> None:
        super().__init__()
        self.conflicts = 0
        self.rejected = 0

    def put_if_match(self, key: str, body: bytes, etag: str) -> str:
        if self.conflicts > 0:
            self.conflicts -= 1
            self.rejected += 1
            assert self.rejected < 200, "commit retried 200 times without giving up"
            raise CommitConflict(key)
        return super().put_if_match(key, body, etag)


@pytest.fixture
def sleeps(monkeypatch) -> list[float]:
    recorded: list[float] = []
    monkeypatch.setattr("time.sleep", recorded.append)
    return recorded


def _engine(store: ContendedStore, config: EngineConfig = CONFIG) -> Engine:
    with engine_store(store):
        return Engine.open(config)


def _committed_baseline(config: EngineConfig = CONFIG) -> tuple[ContendedStore, Engine]:
    store = ContendedStore()
    e = _engine(store, config)
    e.put("old", "committed")
    e.flush()
    return store, e


def test_commit_gives_up_and_keeps_committed_data_and_memtable(sleeps):
    store, e = _committed_baseline()
    e.put("new", "pending")
    store.conflicts = 10**9

    with pytest.raises(S3LSMError) as info:
        e.flush()
    assert type(info.value).__name__ == "CommitRetriesExhausted"
    assert info.value.attempts == 6
    assert "6 attempts" in str(info.value) and "t/CURRENT" in str(info.value)
    assert store.rejected == 6

    # Committed data is readable, here and from a new engine.
    assert e.get("old") == b"committed"
    assert _engine(store).get("old") == b"committed"
    # The failed batch is still in the MemTable and invisible to others.
    assert e.get("new") == b"pending"
    assert _engine(store).get("new") is None

    store.conflicts = 0  # contention is over: the same batch can be flushed
    e.flush()
    assert _engine(store).get("new") == b"pending"
    assert _engine(store).get("old") == b"committed"


def test_failed_commit_keeps_the_wal(sleeps):
    config = replace(CONFIG, durability="batched_wal")
    store, e = _committed_baseline(config)
    e.put("new", "logged")
    store.conflicts = 10**9
    with pytest.raises(S3LSMError):
        e.flush()
    # A crash after the failed flush: a new engine recovers the batch from the log.
    assert _engine(store, config).get("new") == b"logged"


def test_failed_compaction_commit_keeps_inputs_readable(sleeps):
    config = replace(CONFIG, tiered_fanout=2)
    store, e = _committed_baseline(config)
    e.put("k2", "v2")
    e.flush()
    store.conflicts = 10**9
    with pytest.raises(S3LSMError):
        e.maybe_compact()
    fresh = _engine(store, config)
    assert (fresh.get("old"), fresh.get("k2")) == (b"committed", b"v2")
    assert len(fresh.current_manifest().sstables) == 2


def test_waits_between_attempts_grow_up_to_the_cap(sleeps, monkeypatch):
    monkeypatch.setattr("random.uniform", lambda low, high: high)  # longest wait
    store, e = _committed_baseline()
    e.put("new", "v")
    store.conflicts = 5  # the 6th and last allowed attempt wins
    e.flush()
    assert sleeps == pytest.approx([0.1, 0.2, 0.4, 0.5, 0.5])
    assert _engine(store).get("new") == b"v"


def test_waits_are_random_and_a_first_try_commit_does_not_wait(sleeps):
    store, e = _committed_baseline()
    assert sleeps == []  # no conflict, no wait
    for i in range(20):
        e.put("new", str(i))
        store.conflicts = 1
        e.flush()
    assert len(sleeps) == 20
    assert all(0 <= s <= 0.1 for s in sleeps)
    assert len(set(sleeps)) > 10  # writers must not wake at the same time
