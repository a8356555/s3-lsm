"""Engine — put/get/delete/scan/flush + compaction + GC orchestration.

Write path:  put/delete → MemTable (+ optional WAL) → flush → SSTable → CAS commit.
Read path:   MemTable → live SSTables newest first (lower level first), first source wins
             (a tombstone wins as "deleted"). Range scan merges the same sources.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import UTC, datetime

from . import wal
from .cache import ReaderCache
from .compaction import (
    CompactionStats,
    LeveledStrategy,
    TieredStrategy,
    execute_compaction,
)
from .config import EngineConfig
from .errors import StaleCompaction, VersionConflict
from .manifest import BranchHead, Manifest, ManifestStore, SnapshotInfo, SSTableMeta
from .memtable import MemTable
from .record import Lookup
from .sstable import SSTableReader, encode_sstable
from .store import ObjectStore

_ISO = "%Y-%m-%dT%H:%M:%SZ"
_log = logging.getLogger("s3lsm.engine")

# Conservative default GC grace: an object obsoleted by compaction is not deleted
# until it has been unreferenced for at least this long, bounding how stale a
# concurrent reader's manifest may be. See ADR-0003. Overridable per call.
DEFAULT_GC_GRACE_SECONDS = 3600  # 1 hour


def _as_bytes(x: str | bytes) -> bytes:
    if isinstance(x, bytes):
        return x
    if isinstance(x, str):
        return x.encode("utf-8")
    raise TypeError(f"expected str or bytes, got {type(x).__name__}")


def _now_iso() -> str:
    return datetime.now(UTC).strftime(_ISO)


def _validate_branch_name(name: str) -> None:
    """Branch names must be non-empty, not the reserved base ``main``, and free of
    ``/`` (which would break the object-key layout). Boundary validation, A2."""
    if not name:
        raise ValueError("branch name must be non-empty")
    if name == "main":
        raise ValueError("'main' is the reserved base branch name")
    if "/" in name:
        raise ValueError(f"branch name may not contain '/': {name!r}")


class Engine:
    def __init__(self, config: EngineConfig) -> None:
        self._config = config
        self._store = ObjectStore(config)
        self._manifests = ManifestStore(self._store, config)
        self._memtable = MemTable()
        self._reader_cache = ReaderCache(config.sstable_metadata_cache_bytes)
        self._wal: wal.WalWriter | None = None  # set in open() when durability on
        self._strategy = (
            LeveledStrategy(
                config.leveled_l0_max,
                config.leveled_fanout,
                split_output=config.compaction_target_file_bytes > 0,
            )
            if config.compaction_strategy == "leveled"
            else TieredStrategy(config.tiered_fanout)
        )
        # Observable counters / stats (mutation-tested):
        self.last_sstables_read = 0  # get(): readers consulted after zone-map prune
        self.last_scan_sstables_opened = 0  # scan(): readers opened after overlap prune
        self.last_compaction_stats: CompactionStats | None = None
        # Crash-injection seam: called after the SSTable PUT, before manifest commit.
        self.on_after_sstable_put: Callable[[], None] = lambda: None
        # A flush whose pointer swap failed without an answer (timeout, ...):
        # (SSTable, WAL high-water, expected_seq, {manifest key: seq} of the swaps
        # tried). The next put, delete or flush settles it before anything else.
        self._unconfirmed: tuple[SSTableMeta, int | None, int | None, dict[str, int]] | None = None

    @classmethod
    def open(cls, config: EngineConfig) -> Engine:
        engine = cls(config)
        engine._store.ensure_bucket()
        if config.durability == "batched_wal":
            # Replay live WAL objects (crash recovery). The committed
            # flushed_wal_seq guards against replaying an already-superseded WAL
            # object (resurrection guard, ADR-0004). Replay BEFORE constructing
            # the writer so replayed data isn't mistaken for a fresh batch.
            current = engine._manifests.load_current()
            floor = current[0].flushed_wal_seq if current is not None else -1
            for op, key, value in wal.replay(engine._store, config, floor):
                if op == "put":
                    engine._memtable.put(key, value)  # type: ignore[arg-type]
                elif op == "del":
                    engine._memtable.delete(key)
            engine._wal = wal.WalWriter(engine._store, config, floor_seq=floor)
        return engine

    # -- write path ---------------------------------------------------------
    def put(self, key: str | bytes, value: str | bytes) -> None:
        k, v = _as_bytes(key), _as_bytes(value)
        if self._unconfirmed is not None:
            self.flush()
        if self._wal is not None:
            self._wal.append("put", k, v)
        self._memtable.put(k, v)
        self._maybe_auto_flush()

    def delete(self, key: str | bytes) -> None:
        k = _as_bytes(key)
        if self._unconfirmed is not None:
            self.flush()
        if self._wal is not None:
            self._wal.append("del", k, None)
        self._memtable.delete(k)
        self._maybe_auto_flush()

    def _maybe_auto_flush(self) -> None:
        if self._memtable.size_bytes >= self._config.memtable_flush_threshold_bytes:
            self.flush()

    def flush(self, expected_seq: int | None = None) -> SSTableMeta | None:
        """Flush the MemTable (values AND tombstones) to a new SSTable and commit.
        No-op (None) if the MemTable is empty.

        ``expected_seq`` is an optional version check: commit only if the branch is
        still at that manifest seq (0 = nothing committed yet), else drop the batch
        and raise ``VersionConflict``. Read the seq before the values it guards.

        If the pointer swap fails without an answer, the error is raised and the
        batch is kept. The next call first checks whether that swap took effect and
        commits again only if it did not."""
        if self._unconfirmed is not None:
            meta, wal_hw, expected_seq, tried = self._unconfirmed
            return self._commit_flush(meta, wal_hw, expected_seq, tried)
        items = self._memtable.sorted_items()
        if not items:
            return None

        blob = encode_sstable(items, self._config.block_size)
        sst_key = self._config.key("sstable", f"{uuid.uuid4().hex}.sst")
        self._store.put_if_absent(sst_key, blob)  # immutable, unique key

        # Crash-injection seam: a crash here leaves an orphan SSTable that no
        # manifest references. With WAL on, the batch is still recoverable.
        self.on_after_sstable_put()

        reader = SSTableReader(blob)
        meta = SSTableMeta(
            key=sst_key,
            min_key=reader.min_key,
            max_key=reader.max_key,
            num_entries=reader.num_entries,
            size_bytes=len(blob),
            level=0,  # created_seq stamped by with_added_sstable
        )
        # Record the WAL high-water made durable by this flush so a later replay
        # rejects any surviving WAL object at or below it (resurrection guard).
        wal_hw = self._wal.last_written_seq if self._wal is not None else None
        return self._commit_flush(meta, wal_hw, expected_seq, {})

    def _commit_flush(
        self, meta: SSTableMeta, wal_hw: int | None, expected_seq: int | None, tried: dict[str, int]
    ) -> SSTableMeta:
        def add(base: Manifest) -> Manifest:
            if expected_seq is not None and base.seq != expected_seq:
                raise VersionConflict(expected_seq, base.seq)
            return base.with_added_sstable(meta, flushed_wal_seq=wal_hw)

        try:
            self._manifests.commit(add, tried)
        except VersionConflict:
            self._drop_batch()
            raise
        except Exception:
            self._unconfirmed = (meta, wal_hw, expected_seq, tried) if tried else None
            raise
        self._drop_batch()
        return meta

    def _drop_batch(self) -> None:
        """The batch is committed (or rejected): forget it, then retire the WAL.
        The MemTable goes first, so that a failed WAL cleanup cannot make the next
        flush commit the same batch again. Deleting the WAL at once is safe: nothing
        reads it except open(), which skips objects at or below flushed_wal_seq."""
        self._unconfirmed = None
        self._memtable = MemTable()
        if self._wal is not None:
            self._wal.drop_pending()
            wal.retire_all(self._store, self._config)

    # -- read path ----------------------------------------------------------
    def get(self, key: str | bytes) -> bytes | None:
        k = _as_bytes(key)
        # Readers consulted after the manifest-level zone-map prune (mutation-tested).
        self.last_sstables_read = 0

        mv = self._memtable.lookup(k)
        if mv is not None:  # memtable is newest; a tombstone here means deleted
            return mv if isinstance(mv, bytes) else None

        current = self._manifests.load_current()
        if current is None:
            return None
        for meta in current[0].live_by_recency():
            if k < meta.min_key or k > meta.max_key:
                continue  # manifest-level zone-map prune (skip whole SSTable)
            self.last_sstables_read += 1
            r = self._reader_for(meta).lookup(k)
            if r is not None:  # first (newest) source wins
                return r if isinstance(r, bytes) else None
        return None

    def scan(
        self, start: str | bytes | None = None, end: str | bytes | None = None
    ) -> Iterator[tuple[bytes, bytes]]:
        """Yield (key, value) for start <= key < end, merged newest-wins across
        MemTable + live SSTables, tombstones skipped. SSTables not overlapping
        [start,end) are never opened (``last_scan_sstables_opened`` proves it)."""
        s = _as_bytes(start) if start is not None else None
        e = _as_bytes(end) if end is not None else None
        self.last_scan_sstables_opened = 0

        merged: dict[bytes, Lookup] = {}
        # MemTable is newest — setdefault means newer sources are never overwritten.
        for k, v in self._memtable.sorted_items():
            if self._in_range(k, s, e):
                merged.setdefault(k, v)

        current = self._manifests.load_current()
        if current is not None:
            for meta in current[0].live_by_recency():
                if not self._overlaps(meta, s, e):
                    continue
                self.last_scan_sstables_opened += 1
                for k, v in self._reader_for(meta).scan(s, e):
                    merged.setdefault(k, v)

        for k in sorted(merged):
            v = merged[k]
            if isinstance(v, bytes):  # skip tombstones
                yield k, v

    @staticmethod
    def _in_range(k: bytes, s: bytes | None, e: bytes | None) -> bool:
        return (s is None or k >= s) and (e is None or k < e)

    @staticmethod
    def _overlaps(meta: SSTableMeta, s: bytes | None, e: bytes | None) -> bool:
        if s is not None and meta.max_key < s:
            return False
        if e is not None and meta.min_key >= e:
            return False
        return True

    # -- compaction & GC ----------------------------------------------------
    def maybe_compact(self) -> CompactionStats | None:
        """Run one compaction job if the strategy wants one; else None.

        Also None if another commit replaced the job's inputs during the merge, or
        added a file other than a flush (another compaction, a restore). The
        merged object then stays in the bucket as an orphan (ADR-0003). It is not
        deleted here: a swap that succeeded but whose reply was lost looks the same,
        and then the object is live."""
        current = self._manifests.load_current()
        if current is None:
            return None
        manifest = current[0]
        job = self._strategy.plan(manifest)
        if job is None:
            return None

        input_keys = {m.key for m in job.inputs}
        # Safe tombstone drop only on a FULL compaction (no older version can
        # survive in a non-input SSTable). Conservative rule, ADR-0003.
        drop = input_keys == {s.key for s in manifest.sstables}
        outputs, stats = execute_compaction(
            job, self._store, self._config, drop_tombstones=drop
        )
        now = _now_iso()
        try:
            self._manifests.commit(
                lambda base: base.with_compaction(input_keys, outputs, now, planned_on=manifest)
            )
        except StaleCompaction as e:
            _log.info("compaction dropped: %s", e)
            return None
        for k in input_keys:  # inputs are obsolete now; drop cached readers
            self._reader_cache.discard(k)
        self.last_compaction_stats = stats
        return stats

    def collect_garbage(
        self, grace_seconds: float = DEFAULT_GC_GRACE_SECONDS, now: datetime | None = None
    ) -> list[str]:
        """Delete obsolete objects older than the grace window, then commit the
        pruned obsolete list. Clock injectable for deterministic tests (ADR-0003).

        The default grace is non-zero on purpose: with ``grace_seconds=0`` an
        object is deleted the instant it is unreferenced, so a concurrent reader
        still holding the pre-compaction manifest gets a NotFound. That is a
        legitimate mode (single-writer, or reader lifetime ~ 0) but a footgun as a
        default, so it is warned about explicitly."""
        if grace_seconds == 0:
            _log.warning(
                "collect_garbage(grace_seconds=0): deleting obsolete objects "
                "immediately — no protection for concurrent readers holding an "
                "older manifest"
            )
        current = self._manifests.load_current()
        if current is None:
            return []
        now = now or datetime.now(UTC)
        # A2 deep water: an object obsolete on THIS branch may still be a live
        # SSTable on another branch. Reference is a DAG-of-branches question now,
        # not a single-manifest one — never delete anything a branch head still
        # references (ADR-0005 Decision 2, Option A). Removing this guard silently
        # corrupts sibling branches (proved by test_MUTATION_gc_ignoring_branches).
        heads = self._head_manifests()
        referenced = self._referenced_sstable_keys(heads)
        # Each branch lists when IT stopped using a file. A reader of another
        # branch may still hold that file, so the grace counts from the latest time.
        unused_since: dict[str, str] = {}
        for m in (current[0], *heads):
            for o in m.obsolete:
                unused_since[o.key] = max(unused_since.get(o.key, ""), o.obsolete_at)
        deletable = [
            o.key
            for o in current[0].obsolete
            if o.key not in referenced
            and (
                now - datetime.strptime(unused_since[o.key], _ISO).replace(tzinfo=UTC)
            ).total_seconds()
            >= grace_seconds
        ]
        for k in deletable:
            self._store.delete(k)
        if deletable:
            self._manifests.commit(lambda base: base.with_gc(set(deletable)))
        return deletable

    # -- A2 branching (control plane; thin wrappers over ManifestStore) ------
    def branch(self, name: str, from_snapshot: str | None = None) -> Engine:
        """Fork a new branch ``name`` at ``from_snapshot`` (a manifest_key; default
        = this engine's current head) and return an Engine bound to it. The fork is
        a single small pointer PUT — no data is copied (ADR-0005). Raises
        ``ValueError`` for an invalid name, ``BranchExists`` for a duplicate, and
        ``SnapshotUnavailable`` if ``from_snapshot`` lists an SSTable that no longer
        exists (nothing is written in that case)."""
        _validate_branch_name(name)
        if from_snapshot is not None:
            source_key = from_snapshot
            seq = self._manifests.load_snapshot(from_snapshot).seq
        else:
            current = self._manifests.load_current()
            if current is None:
                raise ValueError("cannot branch: nothing committed on this branch yet")
            _manifest, _etag, source_key = current
            seq = _manifest.seq
        self._manifests.create_branch_pointer(name, source_key, seq)
        return Engine.open(replace(self._config, branch=name))

    def restore(self, snapshot: str) -> None:
        """Rewind this branch's visible state to ``snapshot`` (a manifest_key) via a
        forward CAS commit (PITR). History is preserved (ADR-0005). Raises
        ``SnapshotUnavailable``, before committing, if the snapshot lists an SSTable
        that no longer exists."""
        self._manifests.restore(snapshot)

    def list_branches(self) -> list[BranchHead]:
        """Every branch pointer in the store (name, seq, manifest_key)."""
        return self._manifests.list_branch_heads()

    def snapshots(self) -> list[SnapshotInfo]:
        """This branch's history newest → oldest (walks parent_manifest_key)."""
        return self._manifests.snapshots()

    def _head_manifests(self) -> list[Manifest]:
        """The manifest each branch pointer names right now."""
        return [
            Manifest.from_json(self._store.get(head.manifest_key))
            for head in self._manifests.list_branch_heads()
        ]

    def _referenced_sstable_keys(self, heads: list[Manifest]) -> set[str]:
        """Union of live SSTable keys across ALL branch heads — the set GC must
        never delete from (ADR-0005 Decision 2, Option A)."""
        return {s.key for m in heads for s in m.sstables}

    # -- helpers ------------------------------------------------------------
    def current_manifest(self) -> Manifest | None:
        current = self._manifests.load_current()
        return current[0] if current is not None else None

    def _reader_for(self, meta: SSTableMeta) -> SSTableReader:
        """Reader with the SSTable's index and bloom filter loaded; it fetches data
        blocks with range requests when a lookup or scan needs them."""
        cached = self._reader_cache.get(meta.key)
        if cached is not None:
            return cached

        def read_range(offset: int, length: int) -> bytes:
            return self._store.get_range(meta.key, offset, length)

        reader = SSTableReader.open_ranged(read_range, meta.size_bytes)
        self._reader_cache.add(meta.key, reader)
        return reader
