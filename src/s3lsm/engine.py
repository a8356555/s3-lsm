"""Engine — put/get/delete/scan/flush + compaction + GC orchestration.

Write path:  put/delete → MemTable (+ optional WAL) → flush → SSTable → CAS commit.
Read path:   MemTable → live SSTables by descending created_seq, first source wins
             (a tombstone wins as "deleted"). Range scan merges the same sources.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime

from . import wal
from .compaction import (
    CompactionStats,
    LeveledStrategy,
    TieredStrategy,
    execute_compaction,
)
from .config import EngineConfig
from .manifest import Manifest, ManifestStore, SSTableMeta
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


class Engine:
    def __init__(self, config: EngineConfig) -> None:
        self._config = config
        self._store = ObjectStore(config)
        self._manifests = ManifestStore(self._store, config)
        self._memtable = MemTable()
        self._reader_cache: dict[str, SSTableReader] = {}
        self._wal: wal.WalWriter | None = None  # set in open() when durability on
        self._strategy = (
            LeveledStrategy(config.leveled_l0_max, config.leveled_fanout)
            if config.compaction_strategy == "leveled"
            else TieredStrategy(config.tiered_fanout)
        )
        # Observable counters / stats (mutation-tested):
        self.last_sstables_read = 0  # get(): readers consulted after zone-map prune
        self.last_scan_sstables_opened = 0  # scan(): readers opened after overlap prune
        self.last_compaction_stats: CompactionStats | None = None
        # Crash-injection seam: called after the SSTable PUT, before manifest commit.
        self.on_after_sstable_put: Callable[[], None] = lambda: None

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
        if self._wal is not None:
            self._wal.append("put", k, v)
        self._memtable.put(k, v)
        self._maybe_auto_flush()

    def delete(self, key: str | bytes) -> None:
        k = _as_bytes(key)
        if self._wal is not None:
            self._wal.append("del", k, None)
        self._memtable.delete(k)
        self._maybe_auto_flush()

    def _maybe_auto_flush(self) -> None:
        if self._memtable.size_bytes >= self._config.memtable_flush_threshold_bytes:
            self.flush()

    def flush(self) -> SSTableMeta | None:
        """Flush the MemTable (values AND tombstones) to a new SSTable and commit.
        No-op (None) if the MemTable is empty."""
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
        self._manifests.commit(
            lambda base: base.with_added_sstable(meta, flushed_wal_seq=wal_hw)
        )

        # Data is now durable in a committed SSTable → retire the WAL. Safe to
        # delete immediately: nothing reads the WAL except open() (ADR-0004).
        if self._wal is not None:
            wal.retire_all(self._store, self._config)
            self._wal.drop_pending()

        self._memtable = MemTable()
        return meta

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
            r = self._reader_for(meta.key).lookup(k)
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
                for k, v in self._reader_for(meta.key).scan(s, e):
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
        """Run one compaction job if the strategy wants one; else None."""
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
        self._manifests.commit(lambda base: base.with_compaction(input_keys, outputs, now))
        for k in input_keys:  # inputs are obsolete now; drop cached readers
            self._reader_cache.pop(k, None)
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
        deletable = [
            o.key
            for o in current[0].obsolete
            if (now - datetime.strptime(o.obsolete_at, _ISO).replace(tzinfo=UTC)).total_seconds()
            >= grace_seconds
        ]
        for k in deletable:
            self._store.delete(k)
        if deletable:
            self._manifests.commit(lambda base: base.with_gc(set(deletable)))
        return deletable

    # -- helpers ------------------------------------------------------------
    def current_manifest(self) -> Manifest | None:
        current = self._manifests.load_current()
        return current[0] if current is not None else None

    def _reader_for(self, sst_key: str) -> SSTableReader:
        cached = self._reader_cache.get(sst_key)
        if cached is not None:
            return cached
        reader = SSTableReader(self._store.get(sst_key))
        self._reader_cache[sst_key] = reader
        return reader
