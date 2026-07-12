"""Manifest — the list of live SSTables + the CAS commit protocol.

The commit protocol is the heart of the engine: write an immutable, uniquely
named manifest object, then swap a mutable ``CURRENT`` pointer to it with a
conditional write (``If-None-Match`` to bootstrap, ``If-Match`` to advance).
See ADR-0002 for the loop.

Phase 2 adds:
- ``SSTableMeta.level`` and ``SSTableMeta.created_seq`` (recency rank; see
  docs/phases/phase-2-plan.md §0 — read path scans by descending created_seq),
- ``Manifest.obsolete``: objects removed by compaction but not yet deleted
  (delayed deletion, ADR-0003),
- ``with_compaction`` / ``with_gc`` transforms, reusing the same CAS commit loop.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from .config import EngineConfig
from .errors import CommitConflict
from .store import ObjectStore

_FORMAT_VERSION = 2


def _now_iso() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class SSTableMeta:
    key: str
    min_key: bytes
    max_key: bytes
    num_entries: int
    size_bytes: int
    level: int = 0
    created_seq: int = 0  # recency rank; higher = newer (see phase-2-plan §0)

    def to_dict(self) -> dict:
        return {
            "key": self.key,
            "min_key": self.min_key.hex(),
            "max_key": self.max_key.hex(),
            "num_entries": self.num_entries,
            "size_bytes": self.size_bytes,
            "level": self.level,
            "created_seq": self.created_seq,
        }

    @staticmethod
    def from_dict(d: dict) -> SSTableMeta:
        return SSTableMeta(
            key=d["key"],
            min_key=bytes.fromhex(d["min_key"]),
            max_key=bytes.fromhex(d["max_key"]),
            num_entries=d["num_entries"],
            size_bytes=d["size_bytes"],
            level=d.get("level", 0),
            created_seq=d.get("created_seq", 0),
        )


@dataclass(frozen=True)
class ObsoleteEntry:
    key: str
    obsolete_at: str  # iso8601 — when the object left the live set

    def to_dict(self) -> dict:
        return {"key": self.key, "obsolete_at": self.obsolete_at}

    @staticmethod
    def from_dict(d: dict) -> ObsoleteEntry:
        return ObsoleteEntry(key=d["key"], obsolete_at=d["obsolete_at"])


@dataclass(frozen=True)
class Manifest:
    seq: int
    sstables: tuple[SSTableMeta, ...]
    created_at: str
    obsolete: tuple[ObsoleteEntry, ...] = ()
    # Highest WAL sequence whose data is now durable in a committed SSTable. WAL
    # objects with seq <= this are superseded and MUST NOT be replayed (that is
    # the only thing standing between a stray/old WAL object and a resurrection —
    # see wal.replay and ADR-0004). -1 == nothing flushed yet.
    flushed_wal_seq: int = -1

    @staticmethod
    def empty() -> Manifest:
        return Manifest(seq=0, sstables=(), created_at=_now_iso())

    def with_added_sstable(
        self, meta: SSTableMeta, flushed_wal_seq: int | None = None
    ) -> Manifest:
        """Append a flushed SSTable, stamping created_seq = the new seq (newest).

        ``flushed_wal_seq`` records the WAL high-water made durable by this flush;
        when None the previous value is preserved.
        """
        new_seq = self.seq + 1
        stamped = replace(meta, created_seq=new_seq)
        return replace(
            self,
            seq=new_seq,
            sstables=(*self.sstables, stamped),
            created_at=_now_iso(),
            flushed_wal_seq=(
                self.flushed_wal_seq if flushed_wal_seq is None else flushed_wal_seq
            ),
        )

    def with_compaction(
        self, input_keys: set[str], outputs: list[SSTableMeta], now: str | None = None
    ) -> Manifest:
        """Swap input SSTables for compaction outputs; inputs go to ``obsolete``.

        Outputs keep the created_seq the executor stamped (max of the inputs) so
        they do not wrongly shadow fresher data in non-input SSTables.
        """
        now = now or _now_iso()
        remaining = [s for s in self.sstables if s.key not in input_keys]
        new_obsolete = (
            *self.obsolete,
            *(ObsoleteEntry(k, now) for k in input_keys),
        )
        return replace(
            self,
            seq=self.seq + 1,
            sstables=(*remaining, *outputs),
            obsolete=new_obsolete,
            created_at=now,
        )

    def with_gc(self, deleted_keys: set[str]) -> Manifest:
        """Drop obsolete entries whose objects have been physically deleted."""
        kept = tuple(o for o in self.obsolete if o.key not in deleted_keys)
        return replace(self, seq=self.seq + 1, obsolete=kept, created_at=_now_iso())

    def live_by_recency(self) -> list[SSTableMeta]:
        """Live SSTables newest → oldest (descending created_seq)."""
        return sorted(self.sstables, key=lambda s: (s.created_seq, s.key), reverse=True)

    def to_json(self) -> bytes:
        doc = {
            "format_version": _FORMAT_VERSION,
            "seq": self.seq,
            "created_at": self.created_at,
            "sstables": [s.to_dict() for s in self.sstables],
            "obsolete": [o.to_dict() for o in self.obsolete],
            "flushed_wal_seq": self.flushed_wal_seq,
        }
        return json.dumps(doc, indent=2).encode()

    @staticmethod
    def from_json(blob: bytes) -> Manifest:
        doc = json.loads(blob)
        return Manifest(
            seq=doc["seq"],
            sstables=tuple(SSTableMeta.from_dict(s) for s in doc["sstables"]),
            created_at=doc["created_at"],
            obsolete=tuple(ObsoleteEntry.from_dict(o) for o in doc.get("obsolete", [])),
            flushed_wal_seq=doc.get("flushed_wal_seq", -1),
        )


class ManifestStore:
    def __init__(self, store: ObjectStore, config: EngineConfig) -> None:
        self._store = store
        self._config = config
        # Cumulative CAS attempts across all commits — the concurrency test reads
        # this to prove a conflict+retry actually happened (anti-fraud).
        self.commit_attempts = 0

    def load_current(self) -> tuple[Manifest, str] | None:
        """Return (manifest, current_pointer_etag) or None if uninitialised."""
        pointer = self._store.try_get_with_etag(self._config.current_key)
        if pointer is None:
            return None
        doc, etag = pointer
        manifest_key = json.loads(doc)["manifest_key"]
        manifest = Manifest.from_json(self._store.get(manifest_key))
        return manifest, etag

    def commit(self, apply_fn: Callable[[Manifest], Manifest]) -> Manifest:
        """Optimistic CAS commit. ``apply_fn`` is pure and re-applied on every
        retry so a losing writer rebases onto the winner's manifest.
        """
        while True:
            self.commit_attempts += 1
            current = self.load_current()
            base = current[0] if current is not None else Manifest.empty()
            new = apply_fn(base)

            manifest_key = self._config.key(
                "manifest", f"{new.seq:020d}-{uuid.uuid4().hex[:8]}.json"
            )
            # Unique key ⇒ put_if_absent can never legitimately collide; using it
            # (not plain put) turns any astronomically-unlikely uuid clash into a
            # loud conflict rather than a silent overwrite.
            self._store.put_if_absent(manifest_key, new.to_json())

            pointer = json.dumps(
                {
                    "format_version": _FORMAT_VERSION,
                    "manifest_key": manifest_key,
                    "seq": new.seq,
                }
            ).encode()
            try:
                if current is None:
                    self._store.put_if_absent(self._config.current_key, pointer)
                else:
                    self._store.put_if_match(
                        self._config.current_key, pointer, current[1]
                    )
                return new
            except CommitConflict:
                # Someone advanced CURRENT first. Our manifest object is now an
                # orphan (cleanup deferred, ADR-0003). Rebase and retry.
                continue
