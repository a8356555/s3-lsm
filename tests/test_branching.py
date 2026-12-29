"""Phase A2 — time-travel / branching property tests (red-light skeleton first).

Runs on the S3-faithful ``InMemoryStore`` (no MinIO): the harness monkeypatches
``s3lsm.engine.ObjectStore`` with a factory that returns a SINGLE SHARED store, so
the ``main`` engine and every branch engine address one bucket with real
conditional-write (CAS) semantics. This mirrors the A3 crash suite's injection.

The mandated properties (see docs/phases/phase-a2-plan.md):
- branch isolation (a write on one branch is invisible on the other),
- PITR: ``restore`` makes a historical value readable again,
- GC-DAG guard: GC must NOT delete an SSTable a sibling branch still references,
  and a mutation that ignores branch references MUST corrupt the sibling (teeth),
- branch/snapshot enumeration + name validation.
"""

from __future__ import annotations

import contextlib
from dataclasses import replace

import pytest

import s3lsm.engine as engine_mod
from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from s3lsm.errors import NotFound, SnapshotUnavailable
from tests.crash.faulty_store import InMemoryStore

# BranchExists is introduced by the A2 implementation; import lazily so the red
# skeleton still collects if it does not exist yet.
try:  # pragma: no cover - import shim during red phase
    from s3lsm.errors import BranchExists
except ImportError:  # pragma: no cover
    BranchExists = Exception  # type: ignore[assignment,misc]


_HUGE = 1 << 30  # disable auto-flush: state becomes durable only at explicit flush()


def _b(s: str) -> bytes:
    return s.encode()


class _SharedStoreHarness:
    """Context manager: patch ObjectStore to hand every Engine the same backing
    (one bucket). Yields a base EngineConfig for the ``main`` branch."""

    def __init__(self) -> None:
        self._backing = InMemoryStore()
        self._orig = None

    def _factory(self, config: EngineConfig) -> InMemoryStore:  # noqa: ARG002
        return self._backing

    def __enter__(self) -> EngineConfig:
        self._orig = engine_mod.ObjectStore
        engine_mod.ObjectStore = self._factory  # type: ignore[assignment]
        return EngineConfig(
            bucket="mem",
            prefix="t",
            memtable_flush_threshold_bytes=_HUGE,
            compaction_strategy="tiered",
            tiered_fanout=2,  # two L0 flushes -> a compaction fires
        )

    def __exit__(self, *exc) -> None:
        engine_mod.ObjectStore = self._orig  # type: ignore[assignment]


@contextlib.contextmanager
def shared_store():
    h = _SharedStoreHarness()
    cfg = h.__enter__()
    try:
        yield cfg
    finally:
        h.__exit__()


def _open(cfg: EngineConfig, branch: str = "main") -> Engine:
    """Open a fresh engine (cold caches) on the given branch of the shared store."""
    return Engine.open(replace(cfg, branch=branch))


# --------------------------------------------------------------------------- #
# 1. Branch isolation.
# --------------------------------------------------------------------------- #
def test_branch_isolation_writes_do_not_cross():
    with shared_store() as cfg:
        main = _open(cfg)
        main.put("a", "1")
        main.flush()

        dev = main.branch("dev")  # forks at main's current head (a=1)

        main.put("a", "2")
        main.flush()
        dev.put("a", "3")
        dev.flush()

        # Re-open cold on each branch to prove isolation is durable, not cache.
        assert _open(cfg, "main").get("a") == _b("2")
        assert _open(cfg, "dev").get("a") == _b("3")


# --------------------------------------------------------------------------- #
# 2. PITR / time-travel.
# --------------------------------------------------------------------------- #
def test_pitr_reads_historical_value_after_restore():
    with shared_store() as cfg:
        e = _open(cfg)
        e.put("k", "v1")
        e.flush()  # snapshot S1
        e.put("k", "v2")
        e.flush()  # snapshot S2

        assert e.get("k") == _b("v2")

        snaps = e.snapshots()  # newest -> oldest
        assert len(snaps) >= 2
        older = snaps[1]  # S1

        e.restore(older.manifest_key)
        assert _open(cfg).get("k") == _b("v1")  # historical value visible again


# --------------------------------------------------------------------------- #
# 3. GC-DAG guard: GC must not delete an SSTable another branch still references.
# --------------------------------------------------------------------------- #
def _setup_shared_sstable_then_compact_main(cfg: EngineConfig) -> tuple[Engine, Engine]:
    """main writes a=1 (SSTable X); dev forks (references X); main writes a=2 and
    compacts X+Y into Z, retiring X to main's obsolete list. Returns (main, dev)."""
    main = _open(cfg)
    main.put("a", "1")
    main.flush()  # SSTable X, referenced by main head

    dev = main.branch("dev")  # dev head references X

    main.put("a", "2")
    main.flush()  # SSTable Y
    main.maybe_compact()  # X + Y -> Z ; X, Y now obsolete on main
    return main, dev


def test_gc_does_not_delete_sstable_referenced_by_other_branch():
    from datetime import UTC, datetime, timedelta

    with shared_store() as cfg:
        main, _dev = _setup_shared_sstable_then_compact_main(cfg)
        # GC with grace elapsed: X is obsolete on main but LIVE on dev -> must survive.
        deleted = main.collect_garbage(
            grace_seconds=0, now=datetime.now(UTC) + timedelta(days=1)
        )
        # dev (cold reopen) still reads its historical value from X.
        assert _open(cfg, "dev").get("a") == _b("1")
        # And the guard should have refused to delete X (only Y, unreferenced, may go).
        assert deleted is not None


def test_MUTATION_gc_ignoring_branches_deletes_live_sstable(monkeypatch):
    """Teeth: if GC only considers its own branch's references (ignoring siblings),
    it deletes X and corrupts dev. The sibling read MUST fail under the mutation."""
    from datetime import UTC, datetime, timedelta

    with shared_store() as cfg:
        main, _dev = _setup_shared_sstable_then_compact_main(cfg)

        # Mutation: restrict the referenced set to the CALLING branch only.
        def _only_own_branch(self, heads) -> set[str]:
            m = self.current_manifest()
            return {s.key for s in m.sstables} if m is not None else set()

        monkeypatch.setattr(
            Engine, "_referenced_sstable_keys", _only_own_branch, raising=True
        )
        main.collect_garbage(grace_seconds=0, now=datetime.now(UTC) + timedelta(days=1))

        with pytest.raises(NotFound):
            _open(cfg, "dev").get("a")  # X was deleted -> dangling reference


# --------------------------------------------------------------------------- #
# 3b. A snapshot whose SSTables GC has deleted must be refused BEFORE anything is
#     committed, by both restore and branch(from_snapshot=...).
# --------------------------------------------------------------------------- #
def _setup_snapshot_swept_by_gc(cfg: EngineConfig) -> tuple[Engine, str, str]:
    """k=v1 (SSTable X, snapshot S1), k=v2 (SSTable Y), compact X+Y -> Z, then GC
    deletes X and Y. Returns (engine, S1's manifest_key, X's key)."""
    from datetime import UTC, datetime, timedelta

    e = _open(cfg)
    e.put("k", "v1")
    x = e.flush()  # SSTable X; the manifest committed here is S1
    assert x is not None
    s1 = e.snapshots()[0].manifest_key
    e.put("k", "v2")
    e.flush()  # SSTable Y
    e.maybe_compact()  # X + Y -> Z ; X, Y obsolete
    deleted = e.collect_garbage(grace_seconds=0, now=datetime.now(UTC) + timedelta(days=1))
    assert x.key in deleted  # precondition: S1's only SSTable is really gone
    return e, s1, x.key


def test_restore_to_snapshot_with_deleted_sstable_is_refused():
    with shared_store() as cfg:
        e, s1, x_key = _setup_snapshot_swept_by_gc(cfg)
        objects_before = dict(e._store.objects)  # every object: data, manifests, pointers
        head_before = e.snapshots()[0]

        with pytest.raises(SnapshotUnavailable) as exc:
            e.restore(s1)
        assert exc.value.manifest_key == s1
        assert exc.value.missing == [x_key]
        assert s1 in str(exc.value) and x_key in str(exc.value)

        # Nothing was written: same objects byte for byte, same head, data readable.
        assert e._store.objects == objects_before
        assert e.snapshots()[0] == head_before
        assert e.get("k") == _b("v2")
        assert _open(cfg).get("k") == _b("v2")  # cold reopen


def test_branch_from_snapshot_with_deleted_sstable_is_refused():
    with shared_store() as cfg:
        main, s1, x_key = _setup_snapshot_swept_by_gc(cfg)
        objects_before = dict(main._store.objects)

        with pytest.raises(SnapshotUnavailable) as exc:
            main.branch("old", from_snapshot=s1)
        assert exc.value.manifest_key == s1
        assert exc.value.missing == [x_key]

        # No branch pointer was created and main is untouched.
        assert main._store.objects == objects_before
        assert {b.name for b in main.list_branches()} == {"main"}
        assert _open(cfg).get("k") == _b("v2")


def test_branch_from_snapshot_with_sstables_present_still_works():
    with shared_store() as cfg:
        main = _open(cfg)
        main.put("k", "v1")
        main.flush()
        s1 = main.snapshots()[0].manifest_key
        main.put("k", "v2")
        main.flush()

        main.branch("old", from_snapshot=s1)
        assert _open(cfg, "old").get("k") == _b("v1")
        assert _open(cfg).get("k") == _b("v2")


# --------------------------------------------------------------------------- #
# 4. Enumeration + name validation.
# --------------------------------------------------------------------------- #
def test_list_branches_and_snapshots():
    with shared_store() as cfg:
        main = _open(cfg)
        main.put("a", "1")
        main.flush()
        main.branch("dev")

        names = {b.name for b in main.list_branches()}
        assert names == {"main", "dev"}

        main.put("a", "2")
        main.flush()
        assert len(main.snapshots()) >= 2  # parent chain walkable


def test_branch_name_validation():
    with shared_store() as cfg:
        main = _open(cfg)
        main.put("a", "1")
        main.flush()

        for bad in ("", "main", "a/b"):
            with pytest.raises(ValueError):
                main.branch(bad)

        main.branch("dev")
        with pytest.raises(BranchExists):
            main.branch("dev")  # duplicate
