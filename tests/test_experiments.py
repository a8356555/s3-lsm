"""The key facts of benchmarks/experiments.py, at a smaller size (FINDINGS 14-17).

In-memory model of S3, not MinIO. E2 "before" needs the old commit and is only in
docs/experiments.json.
"""

from __future__ import annotations

from benchmarks.experiments import damaged_data, deletes, lost_updates, wal_batches


def test_e1_version_check_keeps_every_increment_and_rejects_unrelated_writers():
    r = lost_updates(rounds=10)
    assert r["same_key_no_check"]["final"] == {"n": 10}  # 20 increments, 10 lost
    assert r["same_key_with_check"]["final"] == {"n": 20}
    assert r["same_key_with_check"]["rejected_flushes"] == 10
    # Nothing can be lost on unrelated keys, yet the check rejects just as often.
    assert r["unrelated_keys_no_check"]["final"] == {"a": 10, "b": 10}
    assert r["unrelated_keys_with_check"]["final"] == {"a": 10, "b": 10}
    assert r["unrelated_keys_with_check"]["rejected_flushes"] == 10
    assert r["unrelated_keys_with_check"]["orphan_sstables"] == 10
    assert (
        r["same_key_with_check"]["store_requests"] > r["same_key_no_check"]["store_requests"]
    )


def test_e2_every_flipped_byte_is_reported_as_corrupt():
    r = damaged_data()
    size = r["small_file"]["bytes"]
    for flip in r["flips"].values():
        assert flip["outcomes"] == {
            "wrong value": 0,
            "wrong None": 0,
            "error: other": 0,
            "error: CorruptSSTable": size,
            "harmless": 0,
        }
    big = r["default_size_file"]
    assert big["bytes"] == 1_025_186 and big["blocks"] == 243


def test_e3_a_crash_loses_at_most_one_unwritten_batch():
    r = wal_batches(writes=40, batch_sizes=(1, 10, 40))
    rows = {row["wal_batch_size"]: row for row in r["rows"]}
    assert rows[None]["most_acknowledged_writes_lost"] == 40  # no log: everything
    for batch in (1, 10, 40):
        assert rows[batch]["wal_objects"] == 40 // batch
        assert rows[batch]["most_acknowledged_writes_lost"] == batch - 1
    assert rows[1]["wal_bytes"] > rows[40]["wal_bytes"] > 2 * r["key_plus_value_bytes"]


def test_e4_deletes_cost_more_until_a_full_compaction_and_gc():
    r = deletes(n_keys=2000, per_flush=200)
    for stages in r["strategies"].values():
        s = {row["stage"]: row for row in stages}
        loaded, deleted = s["loaded"], s["after the deletes"]
        full, gc = s["after a full compaction"], s["after GC"]
        assert deleted["scan_rows"] == loaded["scan_rows"] // 10
        # A tenth of the rows, but more requests and more bytes than before the deletes.
        assert deleted["scan_requests"] > loaded["scan_requests"]
        assert deleted["scan_bytes"] > loaded["scan_bytes"]
        assert deleted["bucket_bytes"] > loaded["bucket_bytes"]
        assert deleted["tombstones_in_live_sstables"] == r["deleted"]
        assert full["tombstones_in_live_sstables"] == 0
        assert full["scan_bytes"] < loaded["scan_bytes"]
        assert full["bucket_bytes"] > deleted["bucket_bytes"]  # nothing is deleted yet
        assert gc["bytes_obsolete_sstables"] == 0
        assert gc["bucket_bytes"] < loaded["bucket_bytes"]
    tiered = {row["stage"]: row for row in r["strategies"]["tiered"]}
    assert tiered["after normal compaction"]["tombstones_in_live_sstables"] == r["deleted"]
