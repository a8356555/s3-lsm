"""The key facts of benchmarks/experiments.py, at a smaller size (FINDINGS 14-17, 20, 21, 23, 24).

In-memory model of S3, not MinIO. E2 "before" needs the old commit and is only in
docs/experiments.json.
"""

from __future__ import annotations

from benchmarks.experiments import (
    damaged_data,
    deletes,
    file_count,
    key_order,
    lost_updates,
    small_files,
    transactions,
    wal_batches,
)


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
        assert rows[batch]["wal_puts_per_million_writes"] == 1_000_000 // batch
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


def test_e5_small_files_cost_manifest_bytes_and_requests_and_gc_keeps_manifests():
    r = small_files(rows=1000, per_flush=(10, 100, 1000), gets=10)
    assert r == small_files(rows=1000, per_flush=(10, 100, 1000), gets=10)  # reproducible
    cell = {(c["compaction"], c["rows_per_flush"]): c for c in r["cells"]}
    small, one = cell[False, 10]["before_gc"], cell[False, 1000]["before_gc"]
    assert (small["live_sstables"], one["live_sstables"]) == (100, 1)
    # Each manifest lists every live file, so the sum grows with the square of the flushes.
    assert small["manifest_bytes"] > 5 * r["key_plus_value_bytes"] > 100 * one["manifest_bytes"]
    assert small["scan_requests"] > 20 * one["scan_requests"]
    assert small["get_requests_mean"] > 5 * one["get_requests_mean"]
    assert cell[True, 10]["before_gc"]["scan_requests"] < small["scan_requests"] / 5
    for c in r["cells"]:
        before, after = c["before_gc"], c["after_gc"]
        assert after["live_sstables"] == after["sstable_objects"] == before["live_sstables"]
        # GC deletes no manifest. If it deleted a file, it wrote one manifest more.
        written = 1 if c["sstables_deleted_by_gc"] else 0
        assert after["manifest_objects"] == before["manifest_objects"] + written


def test_e6_a_key_order_helps_only_the_question_it_starts_with():
    r = key_order(events=4000, customers=20, per_flush=400)
    assert r == key_order(events=4000, customers=20, per_flush=400)  # reproducible
    cell = {(c["compaction"], c["layout"], c["question"]): c for c in r["cells"]}
    recent, customer = "last 1% of time", "one customer"
    for compaction in (False, True):
        by_time = cell[compaction, "time first", recent]
        by_customer = cell[compaction, "customer first", customer]
        full = cell[compaction, "time first", customer]
        assert by_time["sstables_opened"] == 1
        # Every flush holds every customer: all files are opened, but only partly read.
        assert by_customer["sstables_opened"] == by_customer["live_sstables"] > 1
        assert by_customer["requests"] == full["requests"]
        assert by_time["bytes"] < by_customer["bytes"] < full["bytes"] / 2
        for question in (recent, customer):
            assert cell[compaction, "random id", question]["bytes"] >= full["bytes"]


def test_e7_too_few_files_cost_the_merge_and_too_many_cost_the_manifest():
    args = {"rows": 10_000, "file_counts": (1, 10, 1000), "gets": 5, "changed": 20}
    r = file_count(**args)
    assert r == file_count(**args)  # reproducible
    one, ten, many = r["cells"]
    near = {c["files"]: c["change_neighbouring"] for c in r["cells"]}
    # Too few: 20 changed rows rewrite everything. Too many: the manifest is most of it.
    assert near[1]["bytes_written"] > one["sstable_bytes"] > 5 * near[10]["bytes_written"]
    assert near[1000]["bytes_total"] > 2 * near[10]["bytes_total"]
    assert near[1000]["manifest_bytes_written"] > 0.9 * near[1000]["bytes_written"]
    assert max(one["get_bytes_mean"], ten["get_bytes_mean"]) < many["get_bytes_mean"] / 5
    assert many["get_manifest_bytes_mean"] > 0.9 * many["get_bytes_mean"]
    # Spread changes: splitting saves nothing. Every file in the range is rewritten,
    # also the files without a changed row.
    for c in r["cells"]:
        assert c["change_spread"]["bytes_written"] > 0.95 * one["sstable_bytes"]
    assert many["change_spread"]["files_holding_a_changed_row"] == 20
    assert many["change_spread"]["files_merged"] > 900
    # One file is always a full compaction and drops the tombstones; a partial one cannot.
    assert [c["delete_neighbouring"]["tombstones_left"] for c in r["cells"]] == [0, 20, 20]
    assert r["default_level_limit"] == [
        {
            "files": 1000,
            "compactions_until_nothing_is_due": 3,
            "files_per_level": {"1": 10, "2": 100, "3": 890},
        }
    ]


def test_e8_transactions_keep_the_sum_and_pay_for_other_writers():
    args = {"transfers": 40, "writer_counts": (1, 4)}
    r = transactions(**args)
    assert r == transactions(**args)  # reproducible
    sums = {(c["how"], c["writers"]): c for c in r["sums"]}
    for writers in (1, 2):
        tx = sums["transaction", writers]
        assert tx["sums_by_scan_wrong"] == tx["sums_by_gets_wrong"] == 0
        assert tx["final_sum"] == tx["right_sum"]
        assert sums["small memtable", writers]["sums_by_scan_wrong"] > 0
        assert sums["flush", writers]["sums_by_gets_wrong"] > 0
    # One writer, one flush per transfer: a scan is always right. Two writers lose updates.
    assert sums["flush", 1]["sums_by_scan_wrong"] == 0
    assert sums["flush", 1]["final_sum"] == sums["flush", 1]["right_sum"]
    assert sums["flush", 2]["final_sum"] != sums["flush", 2]["right_sum"]

    cost = {(c["how"], c["writers"], c["compactor"]): c for c in r["writers"]}
    for c in r["writers"]:
        assert c["committed"] == 40 and c["orphan_sstables"] == c["rejected"]
    alone, four = cost["transaction", 1, False], cost["transaction", 4, False]
    assert alone["rejected"] == cost["flush", 4, False]["rejected"] == 0
    # Nobody shares an account, yet more attempts are rejected than committed.
    assert four["rejected"] > four["committed"]
    asked = "requests_per_committed_transfer"
    assert four[asked] > 2 * alone[asked]
    # A compaction changes no data and still rejects an open transaction.
    assert cost["transaction", 1, True]["rejected"] > 0
