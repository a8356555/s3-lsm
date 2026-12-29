"""Batched write-ahead log on object storage (ADR-0004).

Per-write objects are ruinously expensive on S3 (request price + latency), so a
WAL here is a *batch* of mutations written as one immutable object. The
trade-off: durability granularity = the batch window.

Lifecycle (opt-in via ``EngineConfig.durability == "batched_wal"``):
- ``put``/``delete`` append to the current batch; a full batch (``wal_batch_size``
  ops) is written as one WAL object.
- ``Engine.open`` replays live WAL objects into the MemTable (crash recovery).
- ``Engine.flush`` retires (deletes) WAL objects after the SSTable is committed —
  safe because the WAL is only ever read at ``open``; no live reader holds it,
  unlike SSTables (contrast the delayed deletion of SSTables in ADR-0003).
"""

from __future__ import annotations

import json
import logging
import uuid

from .config import EngineConfig
from .store import ObjectStore

_log = logging.getLogger("s3lsm.wal")

# One replayable operation: ("put", key, value) or ("del", key, None).
WalOp = tuple[str, bytes, bytes | None]


def _wal_prefix(config: EngineConfig) -> str:
    return config.key("wal")


class WalWriter:
    def __init__(
        self, store: ObjectStore, config: EngineConfig, floor_seq: int = -1
    ) -> None:
        self._store = store
        self._config = config
        self._batch: list[WalOp] = []
        # The next WAL seq must exceed BOTH any existing WAL object and the
        # committed flushed-WAL high-water (``floor_seq``). Reusing a seq <=
        # floor_seq would make a legitimate future WAL object look superseded and
        # be dropped on replay — so seq is strictly monotonic across restarts.
        existing = store.list_keys(_wal_prefix(config))
        self._seq = max(floor_seq, max((_seq_of(k) for k in existing), default=-1)) + 1

    @property
    def last_written_seq(self) -> int:
        """Highest WAL seq written so far (-1 if none)."""
        return self._seq - 1

    def append(self, op: str, key: bytes, value: bytes | None) -> None:
        self._batch.append((op, key, value))
        if len(self._batch) >= self._config.wal_batch_size:
            try:
                self.flush_batch()
            except Exception:
                # The caller's put raises, so this op must not ride along in a later
                # batch. If the write did reach the store, replay still returns it.
                self._batch.pop()
                raise

    def flush_batch(self) -> str | None:
        """Write the pending batch as one WAL object. Returns its key, or None."""
        if not self._batch:
            return None
        ops = [
            [op, key.hex(), (value.hex() if value is not None else None)]
            for op, key, value in self._batch
        ]
        wal_key = self._config.key("wal", f"{self._seq:020d}-{uuid.uuid4().hex[:8]}.json")
        self._store.put_if_absent(wal_key, json.dumps({"ops": ops}).encode())
        self._seq += 1
        self._batch = []
        return wal_key

    def drop_pending(self) -> None:
        """Discard the in-memory batch (its data is now durable in an SSTable)."""
        self._batch = []


def _seq_of(key: str) -> int:
    # keys look like ".../wal/00000000000000000003-ab12cd.json"
    stem = key.rsplit("/", 1)[-1]
    return int(stem.split("-", 1)[0])


def replay(
    store: ObjectStore, config: EngineConfig, flushed_wal_seq: int = -1
) -> list[WalOp]:
    """Return ops from live WAL objects, ordered by WAL sequence.

    Resurrection guard: a WAL object with seq <= ``flushed_wal_seq`` is already
    durable in a committed SSTable (it should have been retired). Replaying it
    could resurrect data an SSTable has since superseded, so it is skipped and
    logged. In normal operation no such object exists; this makes correctness
    robust against a stray/tampered WAL object rather than reliant on the
    implicit "retire deleted it" contract (ADR-0004).
    """
    keys = sorted(store.list_keys(_wal_prefix(config)), key=_seq_of)
    ops: list[WalOp] = []
    for k in keys:
        if _seq_of(k) <= flushed_wal_seq:
            _log.warning(
                "skipping superseded WAL object %s (seq <= flushed_wal_seq=%d)",
                k,
                flushed_wal_seq,
            )
            continue
        doc = json.loads(store.get(k))
        for op, key_hex, val_hex in doc["ops"]:
            value = bytes.fromhex(val_hex) if val_hex is not None else None
            ops.append((op, bytes.fromhex(key_hex), value))
    return ops


def retire_all(store: ObjectStore, config: EngineConfig) -> list[str]:
    """Delete every WAL object (its data is now durable in a committed SSTable).

    Sorted for a stable, contract-consistent deletion order (matches replay).
    """
    keys = sorted(store.list_keys(_wal_prefix(config)), key=_seq_of)
    for k in keys:
        store.delete(k)
    return keys
