"""Manifest — the list of live SSTables + the CAS commit protocol.

The commit protocol is the heart of the engine: write an immutable, uniquely
named manifest object, then swap a mutable ``CURRENT`` pointer to it with a
conditional write (``If-None-Match`` to bootstrap, ``If-Match`` to advance).
See ADR-0002 for the loop.

Phase 2 adds:
- ``SSTableMeta.level`` and ``SSTableMeta.created_seq`` (together the
  recency rank, ``SSTableMeta.recency``; see docs/phases/phase-2-plan.md §0),
- ``Manifest.obsolete``: objects removed by compaction but not yet deleted
  (delayed deletion, ADR-0003),
- ``with_compaction`` / ``with_gc`` transforms, reusing the same CAS commit loop.
"""

from __future__ import annotations

import json
import random
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from .config import EngineConfig
from .errors import (
    BranchExists,
    CommitConflict,
    CommitRetriesExhausted,
    SnapshotUnavailable,
    StaleCompaction,
    UnsupportedFormat,
)
from .store import ObjectStore

_FORMAT_VERSION = 2


def _load_doc(blob: bytes) -> dict:
    """Parse a manifest or a pointer; refuse a format newer than this code writes."""
    doc = json.loads(blob)
    version = doc.get("format_version", 1)
    if version > _FORMAT_VERSION:
        raise UnsupportedFormat(
            f"format_version {version}; this code supports up to {_FORMAT_VERSION}"
        )
    return doc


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
    created_seq: int = 0  # higher = newer, among files of one level

    @property
    def recency(self) -> tuple[int, int]:
        """Sort key; of two files with the same key, the higher one has the newer value.
        A lower level is newer; inside a level, a higher created_seq is newer. Reads and
        merges both use it (phase-2-plan §0 says why it holds)."""
        return (-self.level, self.created_seq)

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
    # A2 branching: the manifest object this one was committed on top of (the
    # history spine walked by snapshots()/restore). None at genesis. Stamped by
    # ManifestStore.commit, not by the with_* transforms. See ADR-0005.
    parent_manifest_key: str | None = None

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
        self,
        input_keys: set[str],
        outputs: list[SSTableMeta],
        now: str | None = None,
        planned_on: Manifest | None = None,
    ) -> Manifest:
        """Swap input SSTables for compaction outputs; inputs go to ``obsolete``.

        Outputs get created_seq = the new seq, like a flush: they hold data that came
        from the level above, so they are the newest files of their level. They cannot
        hide newer data on a lower level, because the level counts first.

        Raises ``StaleCompaction`` if any input is no longer live, or if a file is live
        now that ``planned_on`` did not list and that is not a later flush. A restore can
        bring back such a file, older than the inputs but on their level; the output,
        one level down, would then rank below it. ``commit`` calls this again on every
        retry, so the check always runs on the manifest that the pointer swap is
        conditional on.
        """
        gone = input_keys - {s.key for s in self.sstables}
        if gone:
            raise StaleCompaction(f"inputs no longer live: {', '.join(sorted(gone))}")
        if planned_on is not None:
            planned = {s.key for s in planned_on.sstables}
            for s in self.sstables:
                later_flush = s.level == 0 and s.created_seq > planned_on.seq
                if s.key not in planned and not later_flush:
                    raise StaleCompaction(f"live file unknown to the plan: {s.key}")
        now = now or _now_iso()
        remaining = [s for s in self.sstables if s.key not in input_keys]
        new_obsolete = (
            *self.obsolete,
            *(ObsoleteEntry(k, now) for k in input_keys),
        )
        return replace(
            self,
            seq=self.seq + 1,
            sstables=(*remaining, *(replace(s, created_seq=self.seq + 1) for s in outputs)),
            obsolete=new_obsolete,
            created_at=now,
        )

    def with_gc(self, deleted_keys: set[str]) -> Manifest:
        """Drop obsolete entries whose objects have been physically deleted."""
        kept = tuple(o for o in self.obsolete if o.key not in deleted_keys)
        return replace(self, seq=self.seq + 1, obsolete=kept, created_at=_now_iso())

    def with_restored(self, target: Manifest) -> Manifest:
        """Rewind visible state to ``target``'s live set (A2 PITR / restore).

        Adopts target's ``sstables`` but keeps a forward-only ``seq`` so manifest keys
        stay monotonic and lineage is preserved — a rewind of visible state, not of
        history. ADR-0005. ``seq`` also passes the target's: a snapshot of a longer
        branch holds files with a higher created_seq, and later flushes must rank above.

        Files that stop being live here join the obsolete list, so GC can find them;
        files live in the target leave it. ``flushed_wal_seq`` never goes back: a
        lower value would let ``open`` replay a WAL object that was already flushed.
        """
        now = _now_iso()
        live = {s.key for s in target.sstables}
        dropped = {s.key: ObsoleteEntry(s.key, now) for s in self.sstables if s.key not in live}
        known = {o.key: o for o in (*target.obsolete, *self.obsolete) if o.key not in live}
        return replace(
            self,
            seq=max(self.seq, target.seq) + 1,
            sstables=target.sstables,
            obsolete=tuple({**known, **dropped}.values()),
            flushed_wal_seq=max(self.flushed_wal_seq, target.flushed_wal_seq),
            created_at=now,
        )

    def live_by_recency(self) -> list[SSTableMeta]:
        """Live SSTables newest → oldest (see ``SSTableMeta.recency``)."""
        return sorted(self.sstables, key=lambda s: (s.recency, s.key), reverse=True)

    def to_json(self) -> bytes:
        doc = {
            "format_version": _FORMAT_VERSION,
            "seq": self.seq,
            "created_at": self.created_at,
            "sstables": [s.to_dict() for s in self.sstables],
            "obsolete": [o.to_dict() for o in self.obsolete],
            "flushed_wal_seq": self.flushed_wal_seq,
            "parent_manifest_key": self.parent_manifest_key,
        }
        return json.dumps(doc, indent=2).encode()

    @staticmethod
    def from_json(blob: bytes) -> Manifest:
        doc = _load_doc(blob)
        return Manifest(
            seq=doc["seq"],
            sstables=tuple(SSTableMeta.from_dict(s) for s in doc["sstables"]),
            created_at=doc["created_at"],
            obsolete=tuple(ObsoleteEntry.from_dict(o) for o in doc.get("obsolete", [])),
            flushed_wal_seq=doc.get("flushed_wal_seq", -1),
            parent_manifest_key=doc.get("parent_manifest_key"),
        )


@dataclass(frozen=True)
class BranchHead:
    """Where a branch pointer currently points (A2 branching)."""

    name: str  # "main" for the base branch, else the branch name
    seq: int
    manifest_key: str


@dataclass(frozen=True)
class SnapshotInfo:
    """One point on a branch's history spine (walked via parent_manifest_key)."""

    seq: int
    manifest_key: str
    created_at: str


class ManifestStore:
    def __init__(self, store: ObjectStore, config: EngineConfig) -> None:
        self._store = store
        self._config = config
        # Cumulative CAS attempts across all commits — the concurrency test reads
        # this to prove a conflict+retry actually happened (anti-fraud).
        self.commit_attempts = 0
        # The last manifest this store loaded or committed, as (key, manifest).
        # Safe to reuse: a manifest object never changes and its key is unique.
        # Which key is current is never cached; load_current reads it every time.
        self._cached: tuple[str, Manifest] | None = None

    def load_current(self) -> tuple[Manifest, str, str] | None:
        """Return (manifest, current_pointer_etag, manifest_key) or None.

        ``manifest_key`` (3rd element, added for A2) is the object the branch
        pointer currently names — commit() stamps it as the new manifest's parent.

        Reads the pointer on every call, so a new commit by any writer is seen. The
        manifest body is fetched only if the pointer names one not cached here.
        """
        pointer = self._store.try_get_with_etag(self._config.current_key)
        if pointer is None:
            return None
        doc, etag = pointer
        manifest_key = _load_doc(doc)["manifest_key"]
        if self._cached is not None and self._cached[0] == manifest_key:
            return self._cached[1], etag, manifest_key
        manifest = Manifest.from_json(self._store.get(manifest_key))
        self._cached = (manifest_key, manifest)
        return manifest, etag, manifest_key

    def commit(
        self,
        apply_fn: Callable[[Manifest], Manifest],
        unconfirmed: dict[str, int] | None = None,
    ) -> Manifest:
        """Optimistic CAS commit. ``apply_fn`` is pure and re-applied on every
        retry so a losing writer rebases onto the winner's manifest.

        Waits a random, growing time after each lost swap and raises
        ``CommitRetriesExhausted`` after ``commit_max_attempts`` of them.

        ``unconfirmed`` (manifest key -> seq) names earlier swaps of this same
        change that failed with an error other than a lost race, so nobody knows
        whether they took effect. If one of them is the current manifest or an
        ancestor of it, it did: that manifest is returned and nothing is committed
        again. A swap that fails that way in this call is added to the dict.
        """
        max_attempts = self._config.commit_max_attempts
        for attempt in range(1, max_attempts + 1):
            if attempt > 1:
                self._back_off(failed_attempts=attempt - 1)
            self.commit_attempts += 1
            current = self.load_current()
            if unconfirmed and (landed := self._find_landed(unconfirmed, current)):
                return landed
            base = current[0] if current is not None else Manifest.empty()
            # A2: link the new manifest to the one it rebased onto (history spine).
            new = replace(apply_fn(base), parent_manifest_key=current[2] if current else None)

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
                self._cached = (manifest_key, new)
                return new
            except CommitConflict:
                # Someone advanced CURRENT first. Our manifest object is now an
                # orphan (cleanup deferred, ADR-0003). Rebase and retry.
                continue
            except Exception:
                # Timeout, lost connection, ...: the swap may have taken effect.
                if unconfirmed is not None:
                    unconfirmed[manifest_key] = new.seq
                raise
        raise CommitRetriesExhausted(self._config.current_key, max_attempts)

    def _find_landed(
        self, unconfirmed: dict[str, int], current: tuple[Manifest, str, str] | None
    ) -> Manifest | None:
        """The manifest of an unconfirmed swap that is current or an ancestor of
        current, else None. Every commit raises seq, so the walk can stop at the
        lowest unconfirmed seq. One GET per commit made since by other writers."""
        if current is None:
            return None
        manifest, _etag, key = current
        lowest = min(unconfirmed.values())
        while key not in unconfirmed:
            key = manifest.parent_manifest_key
            if key is None or manifest.seq <= lowest:
                return None
            manifest = Manifest.from_json(self._store.get(key))
        return manifest

    def _back_off(self, failed_attempts: int) -> None:
        """Sleep a random time (full jitter), so that writers that lost the same
        race do not all retry at the same moment."""
        longest = min(
            self._config.commit_backoff_max_seconds,
            self._config.commit_backoff_base_seconds * 2 ** (failed_attempts - 1),
        )
        time.sleep(random.uniform(0, longest))

    # -- A2 branching: pointer operations over the same immutable manifests ----
    def create_branch_pointer(
        self, name: str, source_manifest_key: str, seq: int
    ) -> None:
        """Create ``CURRENT-<name>`` pointing at an existing manifest (redirect
        fork, ADR-0005). ``put_if_absent`` makes a name clash a loud BranchExists.
        No data is copied — the new branch shares every physical object with its
        source until it writes."""
        branch_key = self._config.key(f"CURRENT-{name}")
        pointer = json.dumps(
            {
                "format_version": _FORMAT_VERSION,
                "manifest_key": source_manifest_key,
                "seq": seq,
            }
        ).encode()
        try:
            self._store.put_if_absent(branch_key, pointer)
        except CommitConflict as e:
            raise BranchExists(name) from e

    def load_snapshot(self, manifest_key: str) -> Manifest:
        """Load a historical manifest and check that every SSTable it lists is
        still in the store; raise ``SnapshotUnavailable`` naming the missing ones.

        GC protects only branch heads, so an older snapshot's SSTables may be gone
        (ADR-0005). One LIST of the SSTable prefix, no SSTable is downloaded. The
        check is not atomic with the commit that follows it: a GC that deletes
        between the two is not detected (ADR-0005, known limitations)."""
        manifest = Manifest.from_json(self._store.get(manifest_key))
        present = set(self._store.list_keys(self._config.key("sstable") + "/"))
        missing = sorted(s.key for s in manifest.sstables if s.key not in present)
        if missing:
            raise SnapshotUnavailable(manifest_key, manifest.seq, missing)
        return manifest

    def restore(self, target_manifest_key: str) -> Manifest:
        """Rewind this store's branch to ``target_manifest_key``'s live set via a
        forward CAS commit (PITR). History is preserved (ADR-0005). Raises
        ``SnapshotUnavailable``, before committing, if the target lists an SSTable
        that no longer exists."""
        target = self.load_snapshot(target_manifest_key)
        return self.commit(lambda base: base.with_restored(target))

    def list_branch_heads(self) -> list[BranchHead]:
        """Every branch pointer in the store, as (name, seq, manifest_key)."""
        prefix = self._config.branch_pointer_prefix
        heads: list[BranchHead] = []
        for key in self._store.list_keys(prefix):
            pointer = self._store.try_get_with_etag(key)
            if pointer is None:  # raced deletion; skip
                continue
            doc = _load_doc(pointer[0])
            heads.append(
                BranchHead(
                    name=self._branch_name_from_key(key),
                    seq=doc["seq"],
                    manifest_key=doc["manifest_key"],
                )
            )
        return heads

    def snapshots(self) -> list[SnapshotInfo]:
        """This branch's history, newest → oldest, walking parent_manifest_key."""
        current = self.load_current()
        if current is None:
            return []
        manifest, _etag, manifest_key = current
        out: list[SnapshotInfo] = []
        key: str | None = manifest_key
        while key is not None:
            out.append(SnapshotInfo(manifest.seq, key, manifest.created_at))
            parent = manifest.parent_manifest_key
            if parent is None:
                break
            manifest = Manifest.from_json(self._store.get(parent))
            key = parent
        return out

    def _branch_name_from_key(self, key: str) -> str:
        suffix = key[len(self._config.branch_pointer_prefix):]
        return "main" if suffix == "" else suffix.lstrip("-")
