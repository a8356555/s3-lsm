"""Manifest — the list of live SSTables + the CAS commit protocol.

The commit protocol is the heart of the engine: write an immutable, uniquely
named manifest object, then swap a mutable ``CURRENT`` pointer to it with a
conditional write (``If-None-Match`` to bootstrap, ``If-Match`` to advance).
See ADR-0002 for why unique-key manifests + a mutable pointer, and
docs/phases/phase-1-plan.md §3.5 for the loop.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timezone

from .config import EngineConfig
from .errors import CommitConflict
from .store import ObjectStore

_FORMAT_VERSION = 1


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class SSTableMeta:
    key: str
    min_key: bytes
    max_key: bytes
    num_entries: int
    size_bytes: int

    def to_dict(self) -> dict:
        return {
            "key": self.key,
            "min_key": self.min_key.hex(),
            "max_key": self.max_key.hex(),
            "num_entries": self.num_entries,
            "size_bytes": self.size_bytes,
        }

    @staticmethod
    def from_dict(d: dict) -> "SSTableMeta":
        return SSTableMeta(
            key=d["key"],
            min_key=bytes.fromhex(d["min_key"]),
            max_key=bytes.fromhex(d["max_key"]),
            num_entries=d["num_entries"],
            size_bytes=d["size_bytes"],
        )


@dataclass(frozen=True)
class Manifest:
    seq: int
    sstables: tuple[SSTableMeta, ...]
    created_at: str

    @staticmethod
    def empty() -> "Manifest":
        return Manifest(seq=0, sstables=(), created_at=_now_iso())

    def with_added_sstable(self, meta: SSTableMeta) -> "Manifest":
        """Return a NEW manifest with ``meta`` appended and seq bumped.

        Does not mutate self (immutability rule). ``sstables`` stays ordered
        oldest → newest; the read path scans it in reverse.
        """
        return replace(
            self,
            seq=self.seq + 1,
            sstables=(*self.sstables, meta),
            created_at=_now_iso(),
        )

    def to_json(self) -> bytes:
        doc = {
            "format_version": _FORMAT_VERSION,
            "seq": self.seq,
            "created_at": self.created_at,
            "sstables": [s.to_dict() for s in self.sstables],
        }
        return json.dumps(doc, indent=2).encode()

    @staticmethod
    def from_json(blob: bytes) -> "Manifest":
        doc = json.loads(blob)
        return Manifest(
            seq=doc["seq"],
            sstables=tuple(SSTableMeta.from_dict(s) for s in doc["sstables"]),
            created_at=doc["created_at"],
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
