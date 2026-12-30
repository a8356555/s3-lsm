"""A3 crash-consistency property scan — deterministic crash at EVERY store-op
boundary, four recovery invariants re-checked against an engine-independent oracle.

See docs/phases/phase-a3-plan.md. The heavy lifting lives in tests/crash/:
- faulty_store.py  : InMemoryStore (S3 CAS model) + FaultyStore (op-count crash) + SimulatedCrash
- invariants.py    : independent store walk + 4 invariant asserts + durable-snapshot oracle
- workloads.py     : >=5 named shapes + hypothesis strategy + the scan driver

These tests are pure in-memory (no MinIO): they run in the default unit selection.
"""

from __future__ import annotations

import pytest
from hypothesis import given, settings

from tests.crash.workloads import (
    LEVELED_WORKLOAD,
    NAMED_WORKLOADS,
    SPLIT_TARGET_BYTES,
    deepest_level,
    scan_all_crash_points,
    scan_lost_replies,
    scan_with_mutation,
    shape,
    workload_strategy,
)


@pytest.mark.parametrize("name", sorted(NAMED_WORKLOADS))
def test_named_workload_survives_crash_at_every_op(name: str) -> None:
    """Every named shape: crash before each of its N ops, recover, 4 invariants hold."""
    report = scan_all_crash_points(NAMED_WORKLOADS[name], durability="none")
    assert report.crash_points_checked == report.total_ops + 1
    assert report.violations == [], report.violations


@pytest.mark.parametrize("name", sorted(NAMED_WORKLOADS))
def test_named_workload_survives_crash_wal(name: str) -> None:
    """Same shapes under batched WAL durability (lower-bound durability oracle)."""
    report = scan_all_crash_points(NAMED_WORKLOADS[name], durability="batched_wal")
    assert report.violations == [], report.violations


@settings(max_examples=40, deadline=None)
@given(workload_strategy())
def test_hypothesis_workloads_survive_crash_at_every_op(workload) -> None:
    """Random put/delete/flush/compact mixes, each exhaustively crash-scanned."""
    report = scan_all_crash_points(workload, durability="none")
    assert report.violations == [], report.violations


def test_total_ops_is_deterministic() -> None:
    """Anti-fraud: the op count of a fixed workload must not drift run-to-run
    (otherwise the crash-point range would be meaningless)."""
    w = NAMED_WORKLOADS["interleaved_put_delete"]
    counts = {scan_all_crash_points(w, durability="none").total_ops for _ in range(3)}
    assert len(counts) == 1, counts


def test_mutation_ordering_is_caught() -> None:
    """TEETH: reorder the commit so CURRENT is swapped BEFORE the manifest object
    is written. A crash in that window leaves CURRENT pointing at a manifest that
    was never PUT -> invariant (4) MUST fire. The scan must go red."""
    from tests.crash.workloads import scan_with_mutation

    report = scan_with_mutation(
        NAMED_WORKLOADS["flushes_trigger_compaction"],
        mutation="current_before_manifest",
    )
    assert report.violations, "ordering mutation was NOT caught — checker has no teeth"


def test_mutation_dropped_tombstone_resurrects_is_caught() -> None:
    """TEETH (I3): force `drop_tombstones=True` on EVERY compaction. On the partial
    compaction in `resurrection_bait`, the tombstone for `k` is dropped while an
    older `k=v2` survives in a non-input L1 SSTable -> `k` resurrects. The oracle
    knows `k` is committed-deleted, so this must surface specifically as I3."""
    from tests.crash.workloads import scan_with_mutation

    report = scan_with_mutation(NAMED_WORKLOADS["resurrection_bait"], "force_drop_tombstones")
    i3 = [v for v in report.violations if v.invariant == "I3"]
    assert i3, f"dropped-tombstone resurrection NOT caught as I3; violations={report.violations}"


def test_i2_assertion_fires_on_uncommitted_visible_state() -> None:
    """TEETH (I2): the single-threaded crash SUT cannot itself surface uncommitted
    data — recovery is CURRENT-anchored and commit writes data-before-pointer, so
    any ordering break shows up as I4/I1 (proved by test_mutation_ordering_is_caught),
    not as silent uncommitted-visible. To prove the I2 branch is not vacuous we feed
    the checker a store whose CURRENT manifest references an orphan SSTable carrying a
    never-committed key; the checker must report I2."""
    from tests.crash.invariants import check_invariants
    from tests.crash.workloads import make_uncommitted_visible_case

    backing, config, snapshot, deleted = make_uncommitted_visible_case()
    violations = check_invariants(backing, config, snapshot, deleted, crash_at=0, exact=True)
    i2 = [v for v in violations if v.invariant == "I2"]
    assert i2, f"I2 assertion did not fire on an uncommitted-visible store; got {violations}"


def test_blind_put_not_caught_single_threaded() -> None:
    """CHARACTERIZATION (spec's M0): replacing the CURRENT CAS (put_if_match) with a
    blind put is INVISIBLE to a single-threaded crash scan — CAS defends concurrency,
    not crash-atomicity. Documented finding; the real teeth is M1 above and the
    concurrency defense is covered by test_concurrent_commit.py."""
    from tests.crash.workloads import scan_with_mutation

    report = scan_with_mutation(
        NAMED_WORKLOADS["flushes_trigger_compaction"],
        mutation="blind_put_current",
    )
    assert report.violations == [], (
        "blind-put unexpectedly caught single-threaded — revisit the M0 finding"
    )


# --------------------------------------------------------------------------- #
# Second fault mode: the op takes effect, the reply is lost, another writer
# commits, the caller retries. Plus teeth for the checks added on 2026-12-29.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("durability", ["none", "batched_wal"])
@pytest.mark.parametrize("name", sorted(NAMED_WORKLOADS))
def test_named_workload_survives_a_lost_reply_at_every_op(name: str, durability: str) -> None:
    """Every named shape: lose the reply of each of its N ops, let another writer
    commit newer values, retry, finish. The final store must equal the model, which
    includes the other writer's values wherever they are the newest commit."""
    report = scan_lost_replies(NAMED_WORKLOADS[name], durability=durability)
    assert report.crash_points_checked == report.total_ops > 0
    assert report.violations == [], report.violations


@settings(max_examples=25, deadline=None)
@given(workload_strategy())
def test_hypothesis_workloads_survive_a_lost_reply_at_every_op(workload) -> None:
    for durability in ("none", "batched_wal"):
        report = scan_lost_replies(workload, durability=durability)
        assert report.violations == [], (durability, report.violations)


def _kinds(report) -> set[str]:
    return {v.invariant for v in report.violations}


def test_mutation_restore_leak_is_caught() -> None:
    """TEETH (I5): the old restore copied the target's obsolete list, so the SSTable
    flushed after the snapshot ended up in no list."""
    report = scan_with_mutation(
        NAMED_WORKLOADS["restore_after_flush"], "restore_copies_target_lists"
    )
    assert "I5" in _kinds(report), report.violations
    assert any("in no list" in v.detail for v in report.violations)


def test_mutation_restore_lowering_wal_seq_is_caught() -> None:
    """TEETH (I6): the old restore copied the target's flushed_wal_seq."""
    report = scan_with_mutation(
        NAMED_WORKLOADS["restore_after_flush"], "restore_copies_target_lists", "batched_wal"
    )
    assert "I6" in _kinds(report), report.violations


def test_mutation_live_file_left_on_the_obsolete_list_is_caught() -> None:
    """TEETH (I5): a restore that leaves live files on the obsolete list is reported.
    The GC step does not delete them, because GC skips every file a branch head lists
    as live; the rule guards against a GC that loses that second check."""
    report = scan_with_mutation(
        NAMED_WORKLOADS["restore_after_compaction"], "restore_keeps_live_files_obsolete"
    )
    assert any("is on the obsolete list" in v.detail for v in report.violations), report.violations


@pytest.mark.parametrize("durability", ["none", "batched_wal"])
def test_mutation_retry_that_commits_again_is_caught(durability: str) -> None:
    """TEETH (lost reply): a retry that does not ask whether the first swap took
    effect commits the batch again, over the other writer's newer value."""
    report = scan_with_mutation(
        NAMED_WORKLOADS["overwrite_same_key"], "retry_commits_again", durability, scan_lost_replies
    )
    lost = [v for v in report.violations if v.invariant == "I1" and "newer" in v.detail]
    assert lost, report.violations


def test_mutation_log_deleted_before_the_memtable_is_cleared_is_caught() -> None:
    """TEETH (lost reply, WAL): with the old order, a lost reply while deleting the
    log leaves the batch in the MemTable and the retry commits it a second time."""
    report = scan_with_mutation(
        NAMED_WORKLOADS["overwrite_same_key"],
        "drop_batch_log_first",
        "batched_wal",
        scan_lost_replies,
    )
    assert "I1" in _kinds(report), report.violations


def test_wal_overlay_catches_a_replayed_stale_log_object() -> None:
    """TEETH (I2/I3 through the log): in lost-reply mode with the WAL on, a restore
    that lowers flushed_wal_seq makes a reopen replay a WAL object that was already
    flushed. The hand-written replay in the checker must show the undone value."""
    report = scan_with_mutation(
        NAMED_WORKLOADS["restore_last"],
        "restore_copies_target_lists",
        "batched_wal",
        scan_lost_replies,
    )
    stale = [v for v in report.violations if v.invariant == "I1" and "b'new'" in v.detail]
    assert stale, report.violations


# --------------------------------------------------------------------------- #
# Leveled compaction down to level 2, and the engine's own reads (Finding 19).
# --------------------------------------------------------------------------- #
def test_leveled_workload_reaches_level_2() -> None:
    assert deepest_level(LEVELED_WORKLOAD, "leveled") == 2
    assert max(deepest_level(w, "tiered") for w in NAMED_WORKLOADS.values()) == 1


@pytest.mark.parametrize("durability", ["none", "batched_wal"])
@pytest.mark.parametrize("scan", [scan_all_crash_points, scan_lost_replies])
def test_leveled_workload_survives_both_faults_at_every_op(scan, durability: str) -> None:
    report = scan(LEVELED_WORKLOAD, durability, strategy="leveled", engine_reads=True)
    assert report.violations == [], report.violations


@pytest.mark.parametrize("scan", [scan_all_crash_points, scan_lost_replies])
@pytest.mark.parametrize("name", sorted(NAMED_WORKLOADS))
def test_engine_reads_equal_the_model_after_a_fault_at_every_op(name: str, scan) -> None:
    report = scan(NAMED_WORKLOADS[name], engine_reads=True)
    assert report.violations == [], report.violations


def test_mutation_order_by_created_seq_only_is_caught() -> None:
    """TEETH: the order the engine used until 2026-12-29. The read order alone gives I7
    (the engine's answer); the merge order also damages the files, which gives I1 or I3."""
    report = scan_with_mutation(
        LEVELED_WORKLOAD, "order_by_created_seq_only", strategy="leveled", engine_reads=True
    )
    assert {"I1", "I3", "I7"} <= _kinds(report), report.violations


# --------------------------------------------------------------------------- #
# Leveled compaction that cuts its output into several files (Finding 23).
# --------------------------------------------------------------------------- #
SPLIT = {
    "strategy": "leveled",
    "engine_reads": True,
    "target_file_bytes": SPLIT_TARGET_BYTES,
}


def test_split_workload_reaches_level_2_and_writes_several_files_per_merge() -> None:
    deepest, outputs = shape(LEVELED_WORKLOAD, "leveled", SPLIT_TARGET_BYTES)
    assert deepest == 2
    assert sum(n > 1 for n in outputs) >= 3, outputs
    assert set(shape(LEVELED_WORKLOAD, "leveled")[1]) == {1}  # off: always one file


@pytest.mark.parametrize("durability", ["none", "batched_wal"])
@pytest.mark.parametrize("scan", [scan_all_crash_points, scan_lost_replies])
def test_split_workload_survives_both_faults_at_every_op(scan, durability: str) -> None:
    report = scan(LEVELED_WORKLOAD, durability, **SPLIT)
    assert report.violations == [], report.violations


def test_mutation_one_commit_per_output_is_caught() -> None:
    """TEETH: with one pointer swap per output file, a crash between two of them loses
    the keys of the files that are not listed yet."""
    report = scan_with_mutation(LEVELED_WORKLOAD, "one_commit_per_output", **SPLIT)
    assert "I1" in _kinds(report), report.violations


# --------------------------------------------------------------------------- #
# Transactions (Finding 24). The workload is also one of the named ones above.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("scan", [scan_all_crash_points, scan_lost_replies])
def test_transactions_with_the_log_and_engine_reads(scan) -> None:
    report = scan(NAMED_WORKLOADS["transactions"], "batched_wal", engine_reads=True)
    assert report.violations == [], report.violations


def test_mutation_one_commit_per_write_of_a_transaction_is_caught() -> None:
    """TEETH: a crash between the two commits shows a transfer that is half done."""
    report = scan_with_mutation(NAMED_WORKLOADS["transactions"], "transaction_as_puts")
    assert "I1" in _kinds(report), report.violations


def test_mutation_unknown_transaction_treated_as_failed_is_caught() -> None:
    """TEETH (lost reply): the second run of the transfer is accepted although the first
    one is committed."""
    with pytest.raises(AssertionError, match="could be run again"):
        scan_with_mutation(
            NAMED_WORKLOADS["transactions"], "settle_by_forgetting", scan=scan_lost_replies
        )
