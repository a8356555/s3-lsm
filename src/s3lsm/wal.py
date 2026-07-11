"""Batched write-ahead log on object storage (ADR-0004).

Per-write objects are ruinously expensive on S3 (request price + latency), so a
WAL here is a *batch* of mutations written as one immutable object. This is the
Turbopuffer-style trade-off: durability granularity = the batch window.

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
import uuid

from .config import EngineConfig
from .store import ObjectStore

# One replayable operation: ("put", key, value) or ("del", key, None).
WalOp = tuple[str, bytes, bytes | None]


def _wal_prefix(config: EngineConfig) -> str:
    return config.key("wal")


class WalWriter:
    def __init__(self, store: ObjectStore, config: EngineConfig) -> None:
        self._store = store
        self._config = config
        self._batch: list[WalOp] = []
        # Continue the sequence past any WAL objects already present so ordering
        # survives an engine restart.
        existing = store.list_keys(_wal_prefix(config))
        self._seq = (max((_seq_of(k) for k in existing), default=-1)) + 1

    def append(self, op: str, key: bytes, value: bytes | None) -> None:
        self._batch.append((op, key, value))
        if len(self._batch) >= self._config.wal_batch_size:
            self.flush_batch()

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


def replay(store: ObjectStore, config: EngineConfig) -> list[WalOp]:
    """Return all ops from live WAL objects, ordered by WAL sequence."""
    keys = sorted(store.list_keys(_wal_prefix(config)), key=_seq_of)
    ops: list[WalOp] = []
    for k in keys:
        doc = json.loads(store.get(k))
        for op, key_hex, val_hex in doc["ops"]:
            value = bytes.fromhex(val_hex) if val_hex is not None else None
            ops.append((op, bytes.fromhex(key_hex), value))
    return ops


def retire_all(store: ObjectStore, config: EngineConfig) -> list[str]:
    """Delete every WAL object (its data is now durable in a committed SSTable)."""
    keys = store.list_keys(_wal_prefix(config))
    for k in keys:
        store.delete(k)
    return keys
