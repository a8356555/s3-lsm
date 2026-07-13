"""Workloads, the durable-snapshot oracle, and the exhaustive crash-scan driver.

A workload is an ordered list of steps:
    ("put", key, value) | ("del", key) | ("flush",) | ("compact",) | ("gc",)

``scan_all_crash_points`` measures ``total_ops`` from a no-crash instrumented run,
records a durable snapshot at every committed ``flush`` boundary, then re-runs the
workload once per crash point ``k in range(total_ops + 1)``, recovers, and checks
the four invariants. Auto-flush is disabled so state becomes durable ONLY at an
explicit ``flush`` — that is what makes the durability frontier deterministic.
"""

from __future__ import annotations

import contextlib
import json
import uuid
from dataclasses import dataclass, field

from hypothesis import strategies as st

import s3lsm.engine as engine_mod
from s3lsm import manifest as manifest_mod
from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from s3lsm.errors import CommitConflict
from s3lsm.record import TOMBSTONE

from .faulty_store import FaultyStore, InMemoryStore, SimulatedCrash
from .invariants import Violation, check_invariants

Step = tuple  # ("put", k, v) | ("del", k) | ("flush",) | ("compact",) | ("gc",)

_HUGE = 1 << 30  # memtable flush threshold -> auto-flush never fires


# --------------------------------------------------------------------------- #
# Store injection: hand the engine a preset store instead of a real ObjectStore.
# The engine/manifest/wal/compaction code is unmodified — only the class it
# constructs is swapped for the duration of a scan.
# --------------------------------------------------------------------------- #
_QUEUE: list[FaultyStore] = []


def _factory(config: EngineConfig) -> FaultyStore:  # noqa: ARG001 - signature parity
    return _QUEUE.pop(0)


@contextlib.contextmanager
def _patched():
    orig = engine_mod.ObjectStore
    engine_mod.ObjectStore = _factory
    try:
        yield
    finally:
        engine_mod.ObjectStore = orig
        _QUEUE.clear()


def _make_config(durability: str) -> EngineConfig:
    return EngineConfig(
        bucket="mem",
        prefix="t",
        memtable_flush_threshold_bytes=_HUGE,
        compaction_strategy="tiered",
        tiered_fanout=2,  # small -> `compact` steps actually merge
        durability=durability,
        wal_batch_size=1,
    )


# --------------------------------------------------------------------------- #
# Logical model (the oracle) — pure, engine-independent.
# --------------------------------------------------------------------------- #
class LogicalModel:
    """Tracks the durable live state as flushes commit. ``pending`` mirrors the
    memtable; a ``flush`` folds it into ``committed`` (put sets, delete shadows)."""

    def __init__(self) -> None:
        self.committed: dict[bytes, bytes] = {}
        self.pending: dict[bytes, object] = {}  # value bytes | TOMBSTONE

    def apply(self, step: Step) -> None:
        kind = step[0]
        if kind == "put":
            self.pending[step[1].encode()] = step[2]
        elif kind == "del":
            self.pending[step[1].encode()] = TOMBSTONE
        elif kind == "flush":
            for k, v in self.pending.items():
                if v is TOMBSTONE:
                    self.committed.pop(k, None)
                else:
                    self.committed[k] = v  # type: ignore[assignment]
            self.pending.clear()
        # compact / gc: no change to the durable live set

    def snapshot(self) -> dict[bytes, bytes]:
        return dict(self.committed)


def _apply_step(engine: Engine, step: Step) -> None:
    kind = step[0]
    if kind == "put":
        engine.put(step[1], step[2])
    elif kind == "del":
        engine.delete(step[1])
    elif kind == "flush":
        engine.flush()
    elif kind == "compact":
        engine.maybe_compact()
    elif kind == "gc":
        engine.collect_garbage(grace_seconds=0)
    else:  # pragma: no cover - guarded by strategy/named workloads
        raise ValueError(f"unknown step {step!r}")


# --------------------------------------------------------------------------- #
# Instrumentation + one crash run.
# --------------------------------------------------------------------------- #
def _swap_indices(op_log: list[tuple[str, str]], current_key: str) -> list[int]:
    """op-log indices of CURRENT-swaps (the atomic commit points)."""
    writes = ("put_if_absent", "put_if_match", "put")  # 'put' == the M0 blind-put mutation
    return [i for i, (method, key) in enumerate(op_log) if key == current_key and method in writes]


def _instrument(workload: list[Step], config: EngineConfig) -> tuple[int, list[tuple[int, dict]]]:
    """No-crash run: returns (total_ops, [(boundary, snapshot), ...]).

    A ``boundary`` is the op count at which a commit's CURRENT-swap completes — read
    from the op-log, NOT the op count after ``flush()`` returns (which in WAL mode
    also covers the post-commit WAL retire, making the frontier look later than it is).
    """
    backing = InMemoryStore()
    recorder = FaultyStore(backing, crash_at=None)
    _QUEUE[:] = [recorder]
    engine = Engine.open(config)
    logical = LogicalModel()
    boundaries: list[tuple[int, dict]] = [(0, {})]  # nothing durable before the first commit
    prev_swaps = 0
    for step in workload:
        _apply_step(engine, step)
        logical.apply(step)
        swaps = _swap_indices(recorder.op_log, config.current_key)
        if len(swaps) > prev_swaps:  # this step committed (flush / compact / gc)
            commit_op_index = swaps[-1]  # 0-based op index of the CURRENT-swap
            boundaries.append((commit_op_index + 1, logical.snapshot()))
            prev_swaps = len(swaps)
    return recorder.op_count, boundaries


def _run_one(workload: list[Step], config: EngineConfig, crash_at: int) -> InMemoryStore:
    """Run the workload crashing before op ``crash_at``, then recover. Returns the
    backing store (the durable medium) for the invariant checker to walk."""
    backing = InMemoryStore()
    victim = FaultyStore(backing, crash_at=crash_at)
    recover = FaultyStore(backing, crash_at=None)
    _QUEUE[:] = [victim, recover]
    with contextlib.suppress(SimulatedCrash):
        engine = Engine.open(config)  # crash may fire during open (e.g. crash_at=0)
        for step in workload:
            with contextlib.suppress(SimulatedCrash):
                _apply_step(engine, step)
                continue
            break  # crashed mid-step; stop driving the dead engine
    Engine.open(config)  # recovery reopen (never crashes)
    return backing


def _durable_snapshot(boundaries: list[tuple[int, dict]], crash_at: int) -> dict[bytes, bytes]:
    snap: dict[bytes, bytes] = {}
    for boundary, s in boundaries:
        if boundary <= crash_at:
            snap = s
        else:
            break
    return snap


# --------------------------------------------------------------------------- #
# Public scan API.
# --------------------------------------------------------------------------- #
@dataclass
class ScanReport:
    total_ops: int
    crash_points_checked: int
    violations: list[Violation] = field(default_factory=list)


def scan_all_crash_points(workload: list[Step], durability: str = "none") -> ScanReport:
    config = _make_config(durability)
    exact = durability == "none"
    with _patched():
        total_ops, boundaries = _instrument(workload, config)
        violations: list[Violation] = []
        for k in range(total_ops + 1):
            backing = _run_one(workload, config, k)
            snapshot = _durable_snapshot(boundaries, k)
            violations.extend(check_invariants(backing, config, snapshot, k, exact=exact))
    return ScanReport(total_ops, total_ops + 1, violations)


# --------------------------------------------------------------------------- #
# Mutations (anti-fraud teeth). Replace ManifestStore.commit with a buggy variant
# for the duration of a scan; the checker must (M1) or must-not (M0) catch it.
# --------------------------------------------------------------------------- #
def _commit_current_before_manifest(self, apply_fn):  # noqa: ANN001
    """M1 BUG: swap CURRENT to point at the manifest BEFORE writing the manifest
    object. A crash in that window leaves CURRENT dangling -> invariant I4."""
    while True:
        self.commit_attempts += 1
        current = self.load_current()
        base = current[0] if current is not None else manifest_mod.Manifest.empty()
        new = apply_fn(base)
        manifest_key = self._config.key("manifest", f"{new.seq:020d}-{uuid.uuid4().hex[:8]}.json")
        pointer = json.dumps(
            {"format_version": 2, "manifest_key": manifest_key, "seq": new.seq}
        ).encode()
        try:
            if current is None:
                self._store.put_if_absent(self._config.current_key, pointer)
            else:
                self._store.put_if_match(self._config.current_key, pointer, current[1])
        except CommitConflict:
            continue
        self._store.put_if_absent(manifest_key, new.to_json())  # manifest written LAST (bug)
        return new


def _commit_blind_put_current(self, apply_fn):  # noqa: ANN001
    """M0 BUG (spec's named mutation): replace the CURRENT CAS with a blind put.
    Single-threaded this is indistinguishable from the CAS -> the crash scan does
    NOT catch it (CAS defends concurrency, not crash-atomicity)."""
    while True:
        self.commit_attempts += 1
        current = self.load_current()
        base = current[0] if current is not None else manifest_mod.Manifest.empty()
        new = apply_fn(base)
        manifest_key = self._config.key("manifest", f"{new.seq:020d}-{uuid.uuid4().hex[:8]}.json")
        self._store.put_if_absent(manifest_key, new.to_json())
        pointer = json.dumps(
            {"format_version": 2, "manifest_key": manifest_key, "seq": new.seq}
        ).encode()
        self._store.put(self._config.current_key, pointer)  # BLIND put, no CAS
        return new


_MUTATIONS = {
    "current_before_manifest": _commit_current_before_manifest,
    "blind_put_current": _commit_blind_put_current,
}


def scan_with_mutation(workload: list[Step], mutation: str) -> ScanReport:
    orig = manifest_mod.ManifestStore.commit
    manifest_mod.ManifestStore.commit = _MUTATIONS[mutation]
    try:
        return scan_all_crash_points(workload, durability="none")
    finally:
        manifest_mod.ManifestStore.commit = orig


# --------------------------------------------------------------------------- #
# Named workloads — >=5 shapes, each exhaustively crash-scanned.
# --------------------------------------------------------------------------- #
def _b(s: str) -> bytes:
    return s.encode()


NAMED_WORKLOADS: dict[str, list[Step]] = {
    # 1. Plain durability: puts then a flush.
    "put_only": [("put", "a", _b("1")), ("put", "b", _b("2")), ("flush",)],
    # 2. Delete-then-reput on the same key (resurrection bait) across two flushes.
    "delete_then_reput": [
        ("put", "k", _b("v1")), ("flush",),
        ("del", "k"), ("flush",),
        ("put", "k", _b("v2")), ("flush",),
    ],
    # 3. Interleaved put/delete over a small key space, multiple flushes.
    "interleaved_put_delete": [
        ("put", "a", _b("1")), ("put", "b", _b("2")), ("del", "a"), ("flush",),
        ("put", "c", _b("3")), ("del", "b"), ("put", "a", _b("9")), ("flush",),
    ],
    # 4. Enough flushes to trip tiered compaction (fanout=2), then compact.
    "flushes_trigger_compaction": [
        ("put", "a", _b("1")), ("flush",),
        ("put", "b", _b("2")), ("flush",),
        ("compact",),
        ("put", "c", _b("3")), ("flush",),
        ("put", "d", _b("4")), ("flush",),
        ("compact",),
    ],
    # 5. Compaction that drops a tombstone (full compaction), then GC the obsolete.
    "compact_then_gc": [
        ("put", "x", _b("1")), ("flush",),
        ("del", "x"), ("flush",),
        ("compact",),
        ("gc",),
        ("put", "y", _b("2")), ("flush",),
    ],
    # 6. Overwrite the same key repeatedly across flushes (newest-wins stress).
    "overwrite_same_key": [
        ("put", "k", _b("1")), ("flush",),
        ("put", "k", _b("2")), ("flush",),
        ("put", "k", _b("3")), ("flush",),
        ("compact",),
    ],
}


# --------------------------------------------------------------------------- #
# Hypothesis strategy — random put/delete/flush/compact mixes.
# --------------------------------------------------------------------------- #
_KEYS = ["a", "b", "c", "d", "e"]


def workload_strategy() -> st.SearchStrategy[list[Step]]:
    put = st.tuples(
        st.just("put"), st.sampled_from(_KEYS), st.binary(min_size=1, max_size=4)
    )
    delete = st.tuples(st.just("del"), st.sampled_from(_KEYS))
    flush = st.just(("flush",))
    compact = st.just(("compact",))
    step = st.one_of(
        put, put, delete, flush, flush, compact  # weight puts/flushes so scans are meaty
    )
    return st.lists(step, min_size=1, max_size=16)
