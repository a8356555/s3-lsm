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
    NAMED_WORKLOADS,
    scan_all_crash_points,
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
