"""A put that raised because its log write failed must not come back.

In-memory model of S3 (tests/crash/faulty_store.py), not MinIO.
"""

from __future__ import annotations

from dataclasses import replace

import pytest

from tests.flaky_store import BASE, _open

WAL = replace(BASE, durability="batched_wal")


@pytest.mark.parametrize("batch", [1, 2])
def test_put_that_raised_on_a_failed_log_write_does_not_come_back(store, batch):
    config = replace(WAL, wal_batch_size=batch)
    e = _open(config)
    for i in range(batch - 1):
        e.put(f"ok{i}", "v")
    store.fail_wal_puts = 1
    with pytest.raises(TimeoutError):
        e.put("failed", "v")
    assert e.get("failed") is None
    for i in range(batch):
        e.put(f"later{i}", "v")  # fills and writes the next batch
    reopened = _open(config)  # as after a crash: replays the log
    assert reopened.get("later0") == b"v"
    assert reopened.get("failed") is None
