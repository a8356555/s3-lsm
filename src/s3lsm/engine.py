"""Engine — the put/get/flush orchestration (walking skeleton).

Write path:  put → MemTable → flush → SSTable object → manifest CAS commit.
Read path:   MemTable (unflushed) → live SSTables newest→oldest, first hit wins.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable

from .config import EngineConfig
from .manifest import ManifestStore, SSTableMeta
from .memtable import MemTable
from .sstable import SSTableReader, encode_sstable
from .store import ObjectStore


def _as_bytes(x: str | bytes) -> bytes:
    if isinstance(x, bytes):
        return x
    if isinstance(x, str):
        return x.encode("utf-8")
    raise TypeError(f"expected str or bytes, got {type(x).__name__}")


class Engine:
    def __init__(self, config: EngineConfig) -> None:
        self._config = config
        self._store = ObjectStore(config)
        self._manifests = ManifestStore(self._store, config)
        self._memtable = MemTable()
        # Read cache for SSTable blobs (immutable objects → safe to cache).
        self._reader_cache: dict[str, SSTableReader] = {}
        # SSTable readers consulted by the last get() (see get() for details).
        self.last_sstables_read = 0
        # Crash-injection seam. Default no-op; ONLY tests replace it. Called
        # after the SSTable object is durably PUT but before the manifest commit.
        self.on_after_sstable_put: Callable[[], None] = lambda: None

    @classmethod
    def open(cls, config: EngineConfig) -> Engine:
        engine = cls(config)
        engine._store.ensure_bucket()
        return engine

    # -- write path ---------------------------------------------------------
    def put(self, key: str | bytes, value: str | bytes) -> None:
        self._memtable.put(_as_bytes(key), _as_bytes(value))
        if self._memtable.size_bytes >= self._config.memtable_flush_threshold_bytes:
            self.flush()

    def flush(self) -> SSTableMeta | None:
        """Flush the MemTable to a new SSTable object and commit it. No-op (None)
        if the MemTable is empty.
        """
        items = self._memtable.sorted_items()
        if not items:
            return None

        blob = encode_sstable(items, self._config.block_size)
        sst_key = self._config.key("sstable", f"{uuid.uuid4().hex}.sst")
        self._store.put_if_absent(sst_key, blob)  # immutable, unique key

        # Crash-injection seam: a crash here leaves an orphan SSTable that no
        # manifest references — exactly the recovery scenario Phase 1 must handle.
        self.on_after_sstable_put()

        reader = SSTableReader(blob)
        meta = SSTableMeta(
            key=sst_key,
            min_key=reader.min_key,
            max_key=reader.max_key,
            num_entries=reader.num_entries,
            size_bytes=len(blob),
        )
        self._manifests.commit(lambda base: base.with_added_sstable(meta))
        self._memtable = MemTable()
        return meta

    # -- read path ----------------------------------------------------------
    def get(self, key: str | bytes) -> bytes | None:
        k = _as_bytes(key)
        # SSTable readers actually consulted by the last get() — 0 means every
        # candidate was pruned by the manifest-level zone map. Mirrors
        # SSTableReader.last_blocks_scanned; the engine test asserts on it so the
        # manifest prune cannot be silently removed (mutation-tested).
        self.last_sstables_read = 0

        hit = self._memtable.get(k)
        if hit is not None:
            return hit

        current = self._manifests.load_current()
        if current is None:
            return None
        manifest = current[0]
        # newest → oldest; first hit wins (no tombstones/compaction in Phase 1)
        for meta in reversed(manifest.sstables):
            if k < meta.min_key or k > meta.max_key:
                continue  # manifest-level zone-map prune (skip whole SSTable)
            reader = self._reader_for(meta.key)
            self.last_sstables_read += 1
            value = reader.get(k)
            if value is not None:
                return value
        return None

    def _reader_for(self, sst_key: str) -> SSTableReader:
        cached = self._reader_cache.get(sst_key)
        if cached is not None:
            return cached
        reader = SSTableReader(self._store.get(sst_key))
        self._reader_cache[sst_key] = reader
        return reader
