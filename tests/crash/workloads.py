"""Workloads, the durable-snapshot oracle, and the exhaustive crash-scan driver.

A workload is an ordered list of steps:
    ("put", key, value) | ("del", key) | ("flush",) | ("compact",) | ("gc",)
    | ("snap",) | ("restore",) | ("transfer", src, dst, amount)

``transfer`` is a transaction: read two numbers, move ``amount`` from one to the other.
Running it twice moves the amount twice, so a repeated commit shows up in the values.

``snap`` remembers the current manifest; ``restore`` rewinds the branch to it (a no-op
if nothing was remembered).

``scan_lost_replies`` is a second fault mode. The op takes effect, the caller gets an
error, another writer commits newer values, and the caller retries the step. The
workload then runs to its end and the same invariants are checked.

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
from dataclasses import dataclass, field, replace

from hypothesis import strategies as st

import s3lsm.engine as engine_mod
from s3lsm import manifest as manifest_mod
from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from s3lsm.errors import CommitConflict, CommitOutcomeUnknown, VersionConflict
from s3lsm.record import TOMBSTONE
from s3lsm.sstable import encode_sstable

from .faulty_store import FaultyStore, InMemoryStore, ReplyLost, SimulatedCrash
from .invariants import Violation, check_invariants

Step = tuple  # ("put", k, v) | ("del", k) | ("flush",) | ("compact",) | ("gc",) | ("snap",) ...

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


def _make_config(
    durability: str, strategy: str = "tiered", target_file_bytes: int = 0
) -> EngineConfig:
    return EngineConfig(
        bucket="mem",
        prefix="t",
        memtable_flush_threshold_bytes=_HUGE,
        compaction_strategy=strategy,
        tiered_fanout=2,  # small -> `compact` steps actually merge
        leveled_l0_max=1,  # small -> `compact` steps push files to level 2
        leveled_fanout=2,
        compaction_target_file_bytes=target_file_bytes,
        durability=durability,
        wal_batch_size=1,
    )


# --------------------------------------------------------------------------- #
# Logical model (the oracle) — pure, engine-independent.
# --------------------------------------------------------------------------- #
class LogicalModel:
    """Tracks the durable live state as flushes commit. ``pending`` mirrors the
    memtable; a ``flush`` folds it into ``committed`` (put sets, delete shadows).
    ``deleted`` records keys whose newest committed op is a delete — a committed
    tombstone — so the checker can tell an I3 resurrection from an I2 phantom."""

    def __init__(self) -> None:
        self.committed: dict[bytes, bytes] = {}
        self.deleted: set[bytes] = set()
        self.pending: dict[bytes, object] = {}  # value bytes | TOMBSTONE
        self.saved: tuple[dict[bytes, bytes], set[bytes]] | None = None  # by "snap"

    def apply(self, step: Step, ctx: dict | None = None) -> None:
        kind = step[0]
        if kind == "snap":  # the engine has a snapshot only once something is committed
            self.saved = self.snapshot() if (ctx or {}).get("snap") else None
        elif kind == "restore" and self.saved is not None:
            was_visible = set(self.committed) | self.deleted
            self.committed, self.deleted = dict(self.saved[0]), set(self.saved[1])
            self.deleted |= was_visible - set(self.committed)  # undone keys count as deleted
        if kind == "put":
            self.pending[step[1].encode()] = step[2]
        elif kind == "del":
            self.pending[step[1].encode()] = TOMBSTONE
        elif kind == "flush":
            for k, v in self.pending.items():
                if v is TOMBSTONE:
                    self.committed.pop(k, None)
                    self.deleted.add(k)
                else:
                    self.committed[k] = v  # type: ignore[assignment]
                    self.deleted.discard(k)  # a re-put un-deletes
            self.pending.clear()
        elif kind == "transfer":
            self.apply(("flush",))  # a transaction first commits what was buffered
            src, dst = step[1].encode(), step[2].encode()
            for key, change in ((src, -step[3]), (dst, step[3])):
                self.committed[key] = b"%d" % (int(self.committed.get(key, b"0")) + change)
                self.deleted.discard(key)
        # compact / gc: no change to the durable live set

    def other_writer_committed(self, values: dict[bytes, bytes]) -> None:
        """Another engine committed these values; they are newer than ``committed``."""
        self.committed.update(values)
        self.deleted -= set(values)

    def after_reopen(self) -> tuple[dict[bytes, bytes], set[bytes]]:
        """Committed state with the pending writes on top: what a reopen shows when
        every acknowledged write is in the log (WAL on, batch size 1)."""
        live, deleted = self.snapshot()
        for k, v in self.pending.items():
            if v is TOMBSTONE:
                live.pop(k, None)
                deleted.add(k)
            else:
                live[k] = v  # type: ignore[assignment]
                deleted.discard(k)
        return live, deleted

    def snapshot(self) -> tuple[dict[bytes, bytes], set[bytes]]:
        return dict(self.committed), set(self.deleted)


def _apply_step(engine: Engine, step: Step, ctx: dict | None = None) -> None:
    kind = step[0]
    ctx = ctx if ctx is not None else {}
    if kind == "snap":
        current = engine._manifests.load_current()
        ctx["snap"] = current[2] if current is not None else None
        return
    if kind == "restore":
        if ctx.get("snap"):
            engine.restore(ctx["snap"])
        return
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
    elif kind == "transfer":
        _, src, dst, amount = step
        with engine.transaction() as tx:
            a, b = int(tx.get(src) or 0), int(tx.get(dst) or 0)
            tx.put(src, str(a - amount))
            tx.put(dst, str(b + amount))
    else:  # pragma: no cover - guarded by strategy/named workloads
        raise ValueError(f"unknown step {step!r}")


# --------------------------------------------------------------------------- #
# Instrumentation + one crash run.
# --------------------------------------------------------------------------- #
def _swap_indices(op_log: list[tuple[str, str]], current_key: str) -> list[int]:
    """op-log indices of CURRENT-swaps (the atomic commit points)."""
    writes = ("put_if_absent", "put_if_match", "put")  # 'put' == the M0 blind-put mutation
    return [i for i, (method, key) in enumerate(op_log) if key == current_key and method in writes]


def deepest_level(workload: list[Step], strategy: str) -> int:
    """The deepest level that a run without a fault puts a file on."""
    return shape(workload, strategy)[0]


def shape(workload: list[Step], strategy: str, target_file_bytes: int = 0) -> tuple[int, list[int]]:
    """A run without a fault: the deepest level, and the output files of each compaction."""
    config = _make_config("none", strategy, target_file_bytes)
    deepest = 0
    outputs: list[int] = []
    with _patched():
        _QUEUE[:] = [FaultyStore(InMemoryStore())]
        engine = Engine.open(config)
        ctx: dict = {}
        for step in workload:
            before = engine.last_compaction_stats
            _apply_step(engine, step, ctx)
            manifest = engine.current_manifest()
            levels = [s.level for s in manifest.sstables] if manifest else []
            deepest = max([deepest, *levels])
            if engine.last_compaction_stats is not before:
                outputs.append(sum(s.created_seq == manifest.seq for s in manifest.sstables))
    return deepest, outputs


_Boundary = tuple[int, dict, set]  # (op-count boundary, committed live, committed-deleted)


def _instrument(workload: list[Step], config: EngineConfig) -> tuple[int, list[_Boundary]]:
    """No-crash run: returns (total_ops, [(boundary, committed, deleted), ...]).

    A ``boundary`` is the op count at which a commit's CURRENT-swap completes — read
    from the op-log, NOT the op count after ``flush()`` returns (which in WAL mode
    also covers the post-commit WAL retire, making the frontier look later than it is).
    """
    backing = InMemoryStore()
    recorder = FaultyStore(backing, crash_at=None)
    _QUEUE[:] = [recorder]
    engine = Engine.open(config)
    logical = LogicalModel()
    ctx: dict = {}
    boundaries: list[_Boundary] = [(0, {}, set())]  # nothing durable before the first commit
    prev_swaps = 0
    for step in workload:
        _apply_step(engine, step, ctx)
        swaps = _swap_indices(recorder.op_log, config.current_key)
        if step[0] == "transfer" and logical.pending:  # two commits: the flush comes first
            logical.apply(("flush",))
            boundaries.append((swaps[prev_swaps] + 1, *logical.snapshot()))
        logical.apply(step, ctx)
        if len(swaps) > prev_swaps:  # this step committed (flush / compact / gc)
            commit_op_index = swaps[-1]  # 0-based op index of the CURRENT-swap
            committed, deleted = logical.snapshot()
            boundaries.append((commit_op_index + 1, committed, deleted))
            prev_swaps = len(swaps)
    return recorder.op_count, boundaries


def _run_one(workload: list[Step], config: EngineConfig, crash_at: int) -> InMemoryStore:
    """Run the workload crashing before op ``crash_at``, then recover. Returns the
    backing store (the durable medium) for the invariant checker to walk."""
    backing = InMemoryStore()
    victim = FaultyStore(backing, crash_at=crash_at)
    recover = FaultyStore(backing, crash_at=None)
    _QUEUE[:] = [victim, recover]
    ctx: dict = {}
    with contextlib.suppress(SimulatedCrash):
        engine = Engine.open(config)  # crash may fire during open (e.g. crash_at=0)
        for step in workload:
            # A crash at the swap of a transaction arrives as CommitOutcomeUnknown.
            with contextlib.suppress(SimulatedCrash, CommitOutcomeUnknown):
                _apply_step(engine, step, ctx)
                continue
            break  # crashed mid-step; stop driving the dead engine
    Engine.open(config)  # recovery reopen (never crashes)
    return backing


def _durable_snapshot(
    boundaries: list[_Boundary], crash_at: int
) -> tuple[dict[bytes, bytes], set[bytes]]:
    committed: dict[bytes, bytes] = {}
    deleted: set[bytes] = set()
    for boundary, c, d in boundaries:
        if boundary <= crash_at:
            committed, deleted = c, d
        else:
            break
    return committed, deleted


# --------------------------------------------------------------------------- #
# Public scan API.
# --------------------------------------------------------------------------- #
@dataclass
class ScanReport:
    total_ops: int
    crash_points_checked: int
    violations: list[Violation] = field(default_factory=list)


def _check_engine_reads(
    backing: InMemoryStore,
    config: EngineConfig,
    live: dict[bytes, bytes],
    deleted: set[bytes],
    k: int,
    *,
    exact: bool,
) -> list[Violation]:
    """I7: what the engine itself answers, by scan and by get, equals the model. The
    other rules read the store without the engine, so they cannot see a wrong read."""
    _QUEUE[:] = [FaultyStore(backing)]
    engine = Engine.open(config)
    scanned = dict(engine.scan())
    keys = live.keys() | deleted | scanned.keys() if exact else live.keys()
    return [
        Violation("I7", k, f"{how} of {key!r}: want {live.get(key)!r} got {got!r}")
        for key in sorted(keys)
        for how, got in (("scan", scanned.get(key)), ("get", engine.get(key)))
        if got != live.get(key)
    ]


def scan_all_crash_points(
    workload: list[Step],
    durability: str = "none",
    strategy: str = "tiered",
    engine_reads: bool = False,
    target_file_bytes: int = 0,
) -> ScanReport:
    config = _make_config(durability, strategy, target_file_bytes)
    exact = durability == "none"
    with _patched():
        total_ops, boundaries = _instrument(workload, config)
        violations: list[Violation] = []
        for k in range(total_ops + 1):
            backing = _run_one(workload, config, k)
            snapshot, deleted = _durable_snapshot(boundaries, k)
            violations.extend(
                check_invariants(backing, config, snapshot, deleted, k, exact=exact)
            )
            if engine_reads:
                plain = replace(config, durability="none")  # committed data only, no replay
                violations.extend(
                    _check_engine_reads(backing, plain, snapshot, deleted, k, exact=exact)
                )
    return ScanReport(total_ops, total_ops + 1, violations)


# --------------------------------------------------------------------------- #
# Second fault mode: the op takes effect, the reply is lost, the caller retries.
# --------------------------------------------------------------------------- #
OTHER_VALUE = b"newer, from the other writer"


def _settle_transfer(engine: Engine, step: Step, error: Exception) -> bool:
    """Is the transfer that raised ``error`` committed? Asked the way a caller would."""
    if not isinstance(error, CommitOutcomeUnknown):
        return False
    try:
        _apply_step(engine, step)
        raise AssertionError("a transfer with an unknown outcome could be run again")
    except CommitOutcomeUnknown:
        pass
    try:
        engine.flush()
    except VersionConflict:
        return False
    return True


def _run_lost_reply(
    workload: list[Step], config: EngineConfig, lose_at: int
) -> tuple[InMemoryStore, LogicalModel]:
    """Run the whole workload on one engine. The reply of op ``lose_at`` is lost. Before
    the engine retries that step, a second engine commits ``OTHER_VALUE`` for every key
    the first one has pending, plus one key of its own. Returns the store and the
    model of what must be visible at the end.

    The model needs one fact about the faulted step: did the pointer swap of a
    ``flush`` complete before the reply was lost? It is read from the store's op-log,
    not from the engine. If yes, the batch was committed BEFORE the other writer, so
    the other writer's values are newer and the retry must not commit the batch again.
    If no, the retry commits it AFTER the other writer and wins (last commit wins).

    For a ``transfer`` the other writer also changes both numbers. If the outcome is
    unknown, the caller first runs the transfer again at once, which must be refused, and
    then does what the error says."""
    backing = InMemoryStore()
    store = FaultyStore(backing, lose_reply_at=lose_at)
    model = LogicalModel()
    ctx: dict = {}

    accounts = {k.encode() for s in workload if s[0] == "transfer" for k in s[1:3]}

    def other_writer(keys: set[bytes]) -> None:
        _QUEUE[:] = [FaultyStore(backing)]
        other = Engine.open(replace(config, durability="none"))
        values = {
            k: b"1000" if k in accounts else OTHER_VALUE for k in sorted(keys | {b"other"})
        }
        for k, v in values.items():
            other.put(k, v)
        other.flush()
        model.other_writer_committed(values)

    _QUEUE[:] = [store]
    try:
        engine = Engine.open(config)
    except ReplyLost:
        other_writer(set())
        _QUEUE[:] = [store]
        engine = Engine.open(config)
    for step in workload:
        swaps = len(_swap_indices(store.op_log, config.current_key))
        try:
            _apply_step(engine, step, ctx)
        except (ReplyLost, CommitOutcomeUnknown) as e:
            if step[0] == "transfer":
                done = len(_swap_indices(store.op_log, config.current_key)) - swaps
                flushes = 1 if model.pending else 0  # its first swap, if there is one
                if flushes and done:
                    model.apply(("flush",))
                landed = done > flushes
                if landed:
                    model.apply(step, ctx)
                other_writer(set(model.pending) | accounts)
                if _settle_transfer(engine, step, e):
                    assert landed
                    continue
                assert not landed, f"committed, but the caller got {e!r}"
                _apply_step(engine, step, ctx)
                model.apply(step, ctx)
                continue
            pending = set(model.pending)
            landed = len(_swap_indices(store.op_log, config.current_key)) > swaps
            if step[0] == "flush" and landed:
                model.apply(step, ctx)
            other_writer(pending)
            _apply_step(engine, step, ctx)  # the retry
            if step[0] == "flush" and landed:
                continue
        model.apply(step, ctx)
    return backing, model


def scan_lost_replies(
    workload: list[Step],
    durability: str = "none",
    strategy: str = "tiered",
    engine_reads: bool = False,
    target_file_bytes: int = 0,
) -> ScanReport:
    """Lose the reply of every storage op in turn (one per run), let another writer
    commit, retry, finish the workload, then check the invariants on the final store.
    The comparison is exact in both modes: without the WAL against the committed
    state, with it against the committed state plus the logged writes."""
    config = _make_config(durability, strategy, target_file_bytes)
    with_wal = durability != "none"
    with _patched():
        total_ops, _ = _instrument(workload, config)
        violations: list[Violation] = []
        for k in range(total_ops):
            backing, model = _run_lost_reply(workload, config, k)
            live, deleted = model.after_reopen() if with_wal else model.snapshot()
            violations.extend(
                check_invariants(backing, config, live, deleted, k, exact=True, with_wal=with_wal)
            )
            if engine_reads:
                violations.extend(
                    _check_engine_reads(backing, config, live, deleted, k, exact=True)
                )
    return ScanReport(total_ops, total_ops, violations)


# --------------------------------------------------------------------------- #
# Mutations (anti-fraud teeth). Replace ManifestStore.commit with a buggy variant
# for the duration of a scan; the checker must (M1) or must-not (M0) catch it.
# --------------------------------------------------------------------------- #
def _commit_current_before_manifest(self, apply_fn, unconfirmed=None):  # noqa: ANN001, ARG001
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


def _commit_blind_put_current(self, apply_fn, unconfirmed=None):  # noqa: ANN001, ARG001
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


_COMMIT_MUTATIONS = {
    "current_before_manifest": _commit_current_before_manifest,
    "blind_put_current": _commit_blind_put_current,
}


# The bugs fixed on 2026-12-29, put back one at a time (FINDINGS, Finding 18).
def _restore_copies_target_lists(self, target):  # noqa: ANN001
    """M4 + M5: restore copies the target's obsolete list and flushed_wal_seq."""
    return replace(
        self,
        seq=self.seq + 1,
        sstables=target.sstables,
        obsolete=target.obsolete,
        flushed_wal_seq=target.flushed_wal_seq,
    )


def _restore_keeps_live_files_obsolete(self, target):  # noqa: ANN001
    """M6: files that are live again after a restore stay on the obsolete list."""
    now = manifest_mod._now_iso()
    live = {s.key for s in target.sstables}
    dropped = [manifest_mod.ObsoleteEntry(s.key, now) for s in self.sstables if s.key not in live]
    return replace(
        self, seq=self.seq + 1, sstables=target.sstables, obsolete=(*self.obsolete, *dropped)
    )


def _drop_batch_log_first(self):  # noqa: ANN001
    """M8: delete the WAL before the MemTable is cleared (the order before the fix)."""
    self._unconfirmed = None
    if self._wal is not None:
        engine_mod.wal.retire_all(self._store, self._config)
        self._wal.drop_pending()
    self._memtable = engine_mod.MemTable()


def _one_commit_per_output(self):  # noqa: ANN001
    """M10: a compaction with several output files commits them one after the other."""
    manifest = self.current_manifest()
    job = self._strategy.plan(manifest) if manifest is not None else None
    if job is None:
        return None
    inputs = {m.key for m in job.inputs}
    drop = inputs == {s.key for s in manifest.sstables}
    outputs, stats = engine_mod.execute_compaction(
        job, self._store, self._config, drop_tombstones=drop
    )
    self._manifests.commit(lambda base: base.with_compaction(inputs, outputs[:1]))
    for o in outputs[1:]:
        self._manifests.commit(lambda base, o=o: base.with_compaction(set(), [o]))
    return stats


def _settle_by_forgetting(self) -> None:
    """M11: a transaction whose outcome is unknown is treated as failed."""
    self._refuse_in_transaction()
    self._unconfirmed = None


@contextlib.contextmanager
def _transaction_as_puts(self):
    """M12: no buffer. Each write of the block is a commit of its own."""
    self.flush()

    class Direct:
        get = staticmethod(self.get)

        @staticmethod
        def put(key, value) -> None:  # noqa: ANN001
            self.put(key, value)
            self.flush()

    yield Direct


_ATTR_MUTATIONS = {
    "settle_by_forgetting": (Engine, "_refuse_write"),
    "transaction_as_puts": (Engine, "transaction"),
    "restore_copies_target_lists": (manifest_mod.Manifest, "with_restored"),
    "restore_keeps_live_files_obsolete": (manifest_mod.Manifest, "with_restored"),
    # M7: never ask whether an unconfirmed swap took effect; just commit again.
    "retry_commits_again": (manifest_mod.ManifestStore, "_find_landed"),
    "drop_batch_log_first": (Engine, "_drop_batch"),
    "order_by_created_seq_only": (manifest_mod.SSTableMeta, "recency"),
    "one_commit_per_output": (Engine, "maybe_compact"),
}
_ATTR_REPLACEMENTS = {
    "settle_by_forgetting": _settle_by_forgetting,
    "transaction_as_puts": _transaction_as_puts,
    "restore_copies_target_lists": _restore_copies_target_lists,
    "restore_keeps_live_files_obsolete": _restore_keeps_live_files_obsolete,
    "retry_commits_again": lambda self, unconfirmed, current: None,
    "drop_batch_log_first": _drop_batch_log_first,
    # M9: the level does not count (Finding 19).
    "order_by_created_seq_only": property(lambda self: (0, self.created_seq)),
    "one_commit_per_output": _one_commit_per_output,
}


@contextlib.contextmanager
def _mutation_patch(mutation: str):
    """Monkeypatch the SUT for the duration of a scan; test-side only, src/ untouched."""
    if mutation in _COMMIT_MUTATIONS:
        orig = manifest_mod.ManifestStore.commit
        manifest_mod.ManifestStore.commit = _COMMIT_MUTATIONS[mutation]
        try:
            yield
        finally:
            manifest_mod.ManifestStore.commit = orig
    elif mutation in _ATTR_MUTATIONS:
        owner, name = _ATTR_MUTATIONS[mutation]
        orig = getattr(owner, name)
        setattr(owner, name, _ATTR_REPLACEMENTS[mutation])
        try:
            yield
        finally:
            setattr(owner, name, orig)
    elif mutation == "force_drop_tombstones":
        # M3 BUG: drop tombstones on EVERY compaction (only a full compaction may
        # legitimately drop them). On a partial compaction this deletes a tombstone
        # while an older value for the key survives in a non-input SSTable -> the
        # key resurrects as a live value (invariant I3).
        orig = engine_mod.execute_compaction

        def _forced(job, store, config, *, drop_tombstones):  # noqa: ANN001, ARG001
            return orig(job, store, config, drop_tombstones=True)

        engine_mod.execute_compaction = _forced
        try:
            yield
        finally:
            engine_mod.execute_compaction = orig
    else:  # pragma: no cover - guarded by callers
        raise KeyError(mutation)


def scan_with_mutation(
    workload: list[Step],
    mutation: str,
    durability: str = "none",
    scan=scan_all_crash_points,
    **scan_options,
) -> ScanReport:
    with _mutation_patch(mutation):
        return scan(workload, durability=durability, **scan_options)


def make_uncommitted_visible_case() -> tuple[InMemoryStore, EngineConfig, dict, set]:
    """Build a store whose CURRENT manifest references an orphan SSTable carrying a
    never-committed key ('ghost'), modelling a recovery that surfaced un-committed
    content. Returns (backing, config, snapshot, deleted) for a direct
    ``check_invariants`` call — used to prove the I2 assertion is not vacuous (the
    SUT itself cannot reach this state single-threaded; see the I2 characterization)."""
    config = _make_config("none")
    backing = InMemoryStore()
    with _patched():
        _QUEUE[:] = [FaultyStore(backing, crash_at=None)]
        engine = Engine.open(config)
        engine.put("a", "1")
        engine.flush()
        manifest = engine.current_manifest()

    ghost_blob = encode_sstable([(b"ghost", b"x")], config.block_size)
    ghost_key = config.key("sstable", "ghost.sst")
    backing.put(ghost_key, ghost_blob)
    ghost_meta = manifest_mod.SSTableMeta(
        key=ghost_key, min_key=b"ghost", max_key=b"ghost",
        num_entries=1, size_bytes=len(ghost_blob), level=0,
    )
    spliced = manifest.with_added_sstable(ghost_meta)
    manifest_key = config.key("manifest", "spliced.json")
    backing.put(manifest_key, spliced.to_json())
    pointer = json.dumps(
        {"format_version": 2, "manifest_key": manifest_key, "seq": spliced.seq}
    ).encode()
    backing.put(config.current_key, pointer)
    return backing, config, {b"a": b"1"}, set()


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
    # 7. Resurrection bait: a tombstone (in L0) shadows an older value that lives in
    #    a non-input L1 SSTable, then a PARTIAL compaction runs. Correct engine keeps
    #    the tombstone (k stays deleted); the M3 mutation drops it -> k resurrects (I3).
    "resurrection_bait": [
        ("put", "k", _b("v1")), ("flush",),   # A seq1 L0
        ("put", "k", _b("v2")), ("flush",),   # B seq2 L0  -> full compaction next
        ("compact",),                          # A,B -> C seq2 L1 {k:v2}
        ("del", "k"), ("flush",),             # D seq3 L0 {k:tombstone}
        ("put", "z", _b("1")), ("flush",),    # E seq4 L0  -> L0={D,E}
        ("compact",),                          # PARTIAL: inputs {D,E}, C(L1) not input
        ("put", "w", _b("9")), ("flush",),    # trailing ops so a resurrection persists
    ],                                         #   across many post-compaction crash points
    # 8. Restore over a later flush: the flushed SSTable stops being live and must
    #    reach the obsolete list; with the WAL on, flushed_wal_seq must not go back.
    "restore_after_flush": [
        ("put", "k", _b("old")), ("flush",),
        ("snap",),
        ("put", "k", _b("new")), ("put", "j", _b("1")), ("flush",),
        ("restore",),
        ("put", "m", _b("1")), ("flush",),
    ],
    # 9. Restore to a point before a compaction: the compacted inputs are live again
    #    and must leave the obsolete list. (GC would still spare them: it never
    #    deletes a file that a branch head lists as live.)
    "restore_after_compaction": [
        ("put", "a", _b("1")), ("flush",),
        ("put", "b", _b("2")), ("flush",),
        ("snap",),
        ("compact",),
        ("del", "a"), ("flush",),
        ("restore",),
        ("gc",),
        ("put", "c", _b("3")), ("flush",),
    ],
    # 10. Restore as the last step. No later flush cleans the log, so a WAL object
    #     that a failed cleanup left behind is still there when the engine reopens.
    "restore_last": [
        ("put", "k", _b("old")), ("flush",),
        ("snap",),
        ("put", "k", _b("new")), ("flush",),
        ("restore",),
    ],
    # 11. Transactions, with and without buffered writes before them: a buffered write to
    #     one of the two accounts, a compaction, a GC and a delete in between.
    "transactions": [
        ("put", "a", _b("100")), ("put", "b", _b("100")), ("flush",),
        ("transfer", "a", "b", 30),
        ("put", "a", _b("170")), ("put", "x", _b("1")), ("transfer", "b", "a", 5),
        ("compact",),
        ("del", "b"), ("transfer", "a", "b", 7),
        ("gc",),
        ("transfer", "a", "b", 1),
    ],
}

# Run with strategy="leveled" (level 0 holds 1 file, deeper levels 2). The other
# workloads never leave level 1, so they cannot show a wrong order between levels.
LEVELED_WORKLOAD: list[Step] = [
    # The old t and u end up on level 2 (file b..u).
    ("put", "b", _b("1")), ("put", "t", _b("old")), ("put", "u", _b("old")), ("flush",),
    ("compact",),
    ("put", "v", _b("1")), ("flush",), ("compact",),
    ("put", "w", _b("1")), ("flush",), ("compact",), ("compact",),
    # Newer: t overwritten, u deleted. Merged into the level 1 file s..v.
    ("put", "s", _b("1")), ("put", "t", _b("new")), ("del", "u"), ("put", "v", _b("2")),
    ("flush",), ("compact",),
    # The file a..c is pushed onto b..u on level 2 and must not outrank s..v.
    ("put", "a", _b("1")), ("put", "c", _b("1")), ("flush",), ("compact",), ("compact",),
    # The file s..v is pushed onto a..u, which merges both versions of t and u.
    ("put", "x", _b("1")), ("flush",), ("compact",), ("compact",),
    ("gc",),
]

# Run the same steps also with this target size: an entry is 10 to 13 bytes, so a merge
# writes a file for about every two keys.
SPLIT_TARGET_BYTES = 24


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
        # weight puts/flushes so scans are meaty
        put, put, put, delete, flush, flush, flush, compact,
        st.just(("snap",)), st.just(("restore",)),
    )
    return st.lists(step, min_size=1, max_size=16)
