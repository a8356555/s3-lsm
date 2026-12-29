"""flush(expected_seq=...): commit only if nobody committed since the caller read.

In-memory model of S3 (tests/crash/faulty_store.py), not MinIO.
"""

from __future__ import annotations

from dataclasses import replace

import pytest

from s3lsm import VersionConflict
from tests.flaky_store import BASE, _open


def _seq(e) -> int:
    m = e.current_manifest()
    return m.seq if m is not None else 0


def test_flush_commits_when_the_branch_did_not_move(store):
    e = _open()
    seq = _seq(e)
    assert seq == 0
    e.put("k", "1")
    e.flush(expected_seq=seq)
    assert _open().get("k") == b"1"
    assert _seq(e) == 1


def test_flush_is_rejected_and_the_batch_dropped_when_the_branch_moved(store):
    a, b = _open(), _open()
    seq = _seq(a)
    a.put("k", "from A")
    b.put("other", "from B")  # a different key: the check is per branch, not per key
    b.flush()
    with pytest.raises(VersionConflict) as err:
        a.flush(expected_seq=seq)
    assert (err.value.expected, err.value.actual) == (0, 1)
    assert a.get("k") is None  # the rejected batch is gone from A's memory too
    assert a.flush() is None
    assert _open().get("k") is None
    assert len(store.sstables()) == 2  # the rejected SSTable stays as an orphan


def test_rejected_batch_is_not_replayed_from_the_log(store):
    wal_config = replace(BASE, durability="batched_wal")
    a, b = _open(wal_config), _open()
    seq = _seq(a)
    a.put("k", "from A")
    b.put("k", "from B")
    b.flush()
    with pytest.raises(VersionConflict):
        a.flush(expected_seq=seq)
    assert _open(wal_config).get("k") == b"from B"


def test_lost_reply_then_retry_with_a_version_check_commits_once(store):
    a, b = _open(), _open()
    seq = _seq(a)
    a.put("k", "from A")
    store.lose_swap_reply = 1
    with pytest.raises(TimeoutError):
        a.flush(expected_seq=seq)
    b.put("k", "from B, newer")
    b.flush()
    a.flush()  # the first swap took effect: no VersionConflict, no second commit
    assert _open().get("k") == b"from B, newer"
