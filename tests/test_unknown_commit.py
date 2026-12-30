"""A pointer swap that fails without an answer: did it take effect?

In-memory model of S3 (tests/crash/faulty_store.py), not MinIO.
"""

from __future__ import annotations

from dataclasses import replace

import pytest

from s3lsm import wal
from s3lsm.engine import Engine
from s3lsm.errors import CommitOutcomeUnknown, VersionConflict
from tests.flaky_store import BASE, _open

WAL = replace(BASE, durability="batched_wal")


def _two_writers(store) -> tuple[Engine, Engine]:
    a, b = _open(), _open()
    a.put("k", "0")
    a.flush()
    return a, b


def _live_tables() -> int:
    return len(_open().current_manifest().sstables)


def test_lost_reply_then_retry_commits_the_data_once(store):
    a, _ = _two_writers(store)
    a.put("k", "from A")
    store.lose_swap_reply = 1
    with pytest.raises(TimeoutError):
        a.flush()
    assert _open().get("k") == b"from A"  # the swap did happen
    a.flush()
    assert _live_tables() == 2
    assert len(store.sstables()) == 2  # the retry wrote no second SSTable
    assert a.flush() is None


def test_lost_reply_then_retry_keeps_another_writers_newer_value(store):
    a, b = _two_writers(store)
    a.put("k", "from A")
    store.lose_swap_reply = 1
    with pytest.raises(TimeoutError):
        a.flush()
    b.put("k", "from B, newer")
    b.flush()
    a.flush()
    assert _open().get("k") == b"from B, newer"
    assert _live_tables() == 3


def test_lost_reply_and_a_failed_check_is_settled_by_a_later_flush(store):
    a, b = _two_writers(store)
    a.put("k", "from A")
    store.lose_swap_reply = 1
    with pytest.raises(TimeoutError):
        a.flush()
    b.put("k", "from B, newer")
    b.flush()
    store.fail_reads = 1
    with pytest.raises(TimeoutError):
        a.flush()  # the check could not read the pointer
    a.flush()
    assert _open().get("k") == b"from B, newer"
    assert _live_tables() == 3


def test_writes_after_a_lost_reply_settle_the_old_commit_first(store):
    a, b = _two_writers(store)
    a.put("k", "from A")
    store.lose_swap_reply = 1
    with pytest.raises(TimeoutError):
        a.flush()
    b.put("k", "from B, newer")
    b.flush()
    a.put("other", "1")  # must not be mixed into the batch whose outcome is unknown
    a.flush()
    fresh = _open()
    assert fresh.get("k") == b"from B, newer"
    assert fresh.get("other") == b"1"


def test_request_that_never_arrived_is_committed_by_the_retry(store):
    a, b = _two_writers(store)
    a.put("k", "from A")
    store.drop_swap = 1
    with pytest.raises(TimeoutError):
        a.flush()
    assert _open().get("k") == b"0"
    b.put("j", "from B")
    b.flush()
    a.flush()
    fresh = _open()
    assert fresh.get("k") == b"from A"
    assert fresh.get("j") == b"from B"


def test_swap_that_arrives_during_the_retry_commits_the_data_once(store):
    a, _ = _two_writers(store)
    a.put("k", "from A")
    store.delay_swap = 1
    with pytest.raises(TimeoutError):
        a.flush()
    store.arrive_before_next_swap = True  # after the retry looked, before its own swap
    a.flush()
    assert _live_tables() == 2
    assert _open().get("k") == b"from A"


def test_swap_that_arrives_after_the_retry_changes_nothing(store):
    a, b = _two_writers(store)
    a.put("k", "from A")
    store.delay_swap = 1
    with pytest.raises(TimeoutError):
        a.flush()
    a.flush()
    b.put("k", "from B, newer")
    b.flush()
    assert store.arrive() == 0
    assert _open().get("k") == b"from B, newer"
    assert _live_tables() == 3


def test_transaction_reported_as_not_committed_stays_so_when_its_swap_arrives(store):
    a, b = _two_writers(store)
    store.delay_swap = 1
    with pytest.raises(CommitOutcomeUnknown):
        with a.transaction() as tx:
            tx.put("k", tx.get("k").decode() + " and A")
    b.put("k", "from B")
    b.flush()
    with pytest.raises(VersionConflict):
        a.flush()
    assert store.arrive() == 0
    assert _open().get("k") == b"from B"


def test_lost_reply_on_the_very_first_commit(store):
    a = _open()
    a.put("k", "first")
    store.lose_swap_reply = 1
    with pytest.raises(TimeoutError):
        a.flush()
    a.flush()
    assert _live_tables() == 1
    assert _open().get("k") == b"first"


def test_lost_reply_with_the_log_on_leaves_nothing_to_replay(store):
    a = _open(WAL)
    a.put("k", "from A")
    store.lose_swap_reply = 1
    with pytest.raises(TimeoutError):
        a.flush()
    a.flush()
    assert _live_tables() == 1
    assert store.list_keys("t/wal") == []


def test_failed_log_cleanup_after_a_commit_does_not_commit_twice(store, monkeypatch):
    a = _open(WAL)
    a.put("k", "v")
    real = wal.retire_all

    def boom(*args):
        raise TimeoutError("list failed")

    monkeypatch.setattr(wal, "retire_all", boom)
    with pytest.raises(TimeoutError):
        a.flush()  # committed, then the cleanup failed
    monkeypatch.setattr(wal, "retire_all", real)
    assert a.flush() is None
    assert _live_tables() == 1
