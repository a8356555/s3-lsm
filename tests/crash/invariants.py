"""Engine-independent recovery-invariant checker + the durable-snapshot oracle.

Independence (anti-self-certification, see phase-a3-plan.md):
- The recovered state is rebuilt by walking the store directly: read CURRENT,
  parse the manifest JSON **by hand** (not ``Manifest.from_json``), decode SSTable
  bytes with ``SSTableReader`` (the byte-format codec, separately unit-tested) and
  do the newest-wins recency merge + tombstone resolution **here**, not via
  ``Engine.get``.
- It is compared against a durable snapshot computed purely from the workload +
  the FaultyStore op-log — the engine never certifies itself.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from s3lsm.config import EngineConfig
from s3lsm.errors import CorruptSSTable
from s3lsm.sstable import SSTableReader

from .faulty_store import InMemoryStore


@dataclass(frozen=True)
class Violation:
    invariant: str  # "I1" | "I2" | "I3" | "I4" | "I5" | "I6"
    crash_at: int
    detail: str


@dataclass
class RecoveredState:
    # key -> value, tombstones resolved out
    live: dict[bytes, bytes] = field(default_factory=dict)
    # keys whose newest committed op is a delete
    tombstoned: set[bytes] = field(default_factory=set)
    # I4 structural problems found while walking (dangling / corrupt refs)
    structural: list[str] = field(default_factory=list)
    # the current manifest, parsed by hand (None if nothing is committed)
    manifest_doc: dict | None = None


def _wal_seq(key: str) -> int:
    return int(key.rsplit("/", 1)[-1].split("-", 1)[0])


def overlay_wal(backing: InMemoryStore, config: EngineConfig, state: RecoveredState) -> None:
    """Apply what a reopen would replay from the log, parsed by hand: every WAL
    object above the current manifest's ``flushed_wal_seq``, in sequence order."""
    floor = (state.manifest_doc or {}).get("flushed_wal_seq", -1)
    for key in sorted(backing.list_keys(config.key("wal")), key=lambda k: (_wal_seq(k), k)):
        if _wal_seq(key) <= floor:
            continue
        for op, key_hex, val_hex in json.loads(backing.get(key))["ops"]:
            k = bytes.fromhex(key_hex)
            if op == "put":
                state.live[k] = bytes.fromhex(val_hex)
                state.tombstoned.discard(k)
            else:
                state.live.pop(k, None)
                state.tombstoned.add(k)


def check_lists_and_history(backing: InMemoryStore, doc: dict) -> list[tuple[str, str]]:
    """Two rules about the manifest's lists, checked over the whole history of the
    branch (walked through ``parent_manifest_key``, parsed by hand).

    I5 — no leak and no trap: an SSTable that some earlier manifest listed as live,
    that is not live now and still exists, must be on the obsolete list (else GC
    never deletes it). And no live SSTable may be on the obsolete list (else GC
    deletes it).
    I6 — ``flushed_wal_seq`` never decreases from a manifest to its child (else a
    reopen replays a WAL object that was already flushed).
    """
    found: list[tuple[str, str]] = []
    live = {s["key"] for s in doc["sstables"]}
    obsolete = {o["key"] for o in doc.get("obsolete", [])}
    for key in sorted(live & obsolete):
        found.append(("I5", f"live SSTable {key!r} is on the obsolete list"))
    ever_live: set[str] = set()
    child = doc
    while child.get("parent_manifest_key") is not None:
        parent = json.loads(backing.get(child["parent_manifest_key"]))
        ever_live.update(s["key"] for s in parent["sstables"])
        if child.get("flushed_wal_seq", -1) < parent.get("flushed_wal_seq", -1):
            found.append(
                (
                    "I6",
                    f"flushed_wal_seq went back from {parent['flushed_wal_seq']} "
                    f"(seq {parent['seq']}) to {child['flushed_wal_seq']} (seq {child['seq']})",
                )
            )
        child = parent
    for key in sorted(ever_live - live - obsolete):
        if backing.try_get_with_etag(key) is not None:
            found.append(("I5", f"SSTable {key!r} was live, is in no list now, and still exists"))
    return found


def walk_recovered_state(backing: InMemoryStore, config: EngineConfig) -> RecoveredState:
    """Independent store walk: CURRENT -> manifest -> live SSTables -> merged state.

    Records I4 structural problems (dangling/corrupt refs) rather than raising, so a
    single crash point yields a full violation list.
    """
    state = RecoveredState()
    pointer = backing.try_get_with_etag(config.current_key)
    if pointer is None:
        return state  # nothing committed yet — an empty, self-consistent store

    try:
        manifest_key = json.loads(pointer[0])["manifest_key"]
    except (ValueError, KeyError) as e:
        state.structural.append(f"CURRENT pointer unparseable: {e!r}")
        return state

    manifest_blob = backing.try_get_with_etag(manifest_key)
    if manifest_blob is None:
        state.structural.append(f"CURRENT references missing manifest object {manifest_key!r}")
        return state

    try:
        doc = json.loads(manifest_blob[0])
        entries = [
            (s["key"], (-int(s["level"]), int(s["created_seq"]))) for s in doc["sstables"]
        ]
    except (ValueError, KeyError) as e:
        state.structural.append(f"manifest {manifest_key!r} unparseable: {e!r}")
        return state
    state.manifest_doc = doc

    # Merge oldest -> newest so later writes win: the deepest level first, inside a level
    # the lowest created_seq first. Until 2026-12-29 this walk sorted by created_seq
    # alone, the same wrong rule as the engine, so it could not have seen Finding 19.
    merged: dict[bytes, object] = {}
    for sst_key, _rank in sorted(entries, key=lambda e: (e[1], e[0])):
        blob = backing.try_get_with_etag(sst_key)
        if blob is None:
            state.structural.append(f"manifest references missing SSTable {sst_key!r}")
            continue
        try:
            reader = SSTableReader(blob[0])
        except CorruptSSTable as e:
            state.structural.append(f"manifest references corrupt SSTable {sst_key!r}: {e}")
            continue
        for k, v in reader.items():
            merged[k] = v  # bytes | TOMBSTONE ; the newer file overwrites

    for k, v in merged.items():
        if isinstance(v, bytes):
            state.live[k] = v
        else:  # TOMBSTONE
            state.tombstoned.add(k)
    return state


def check_invariants(
    backing: InMemoryStore,
    config: EngineConfig,
    snapshot: dict[bytes, bytes],
    deleted: set[bytes],
    crash_at: int,
    *,
    exact: bool,
    with_wal: bool = False,
) -> list[Violation]:
    """Assert the recovery invariants for a single crash point.

    I5 and I6 (lists and history) are described at ``check_lists_and_history``.
    ``with_wal=True`` first applies the log the way a reopen would (``overlay_wal``), so
    ``snapshot`` must then include the acknowledged writes that are only in the log.

    ``snapshot`` = durable live state the oracle guarantees; ``deleted`` = keys
    whose newest committed op is a delete (committed tombstones). ``exact=True``
    (durability="none") demands ``recovered.live == snapshot``; ``exact=False``
    (WAL) checks the lower bound + structure only.

    A recovered live key that is NOT in ``snapshot`` is classified:
    - in ``deleted``  -> I3 (a committed-deleted key resurrected),
    - otherwise       -> I2 (a never-committed key made visible).
    """
    state = walk_recovered_state(backing, config)
    violations: list[Violation] = []
    if state.manifest_doc is not None:
        for invariant, detail in check_lists_and_history(backing, state.manifest_doc):
            violations.append(Violation(invariant, crash_at, detail))
    if with_wal:
        overlay_wal(backing, config, state)

    # I4 — manifest self-consistency (structural; found during the walk).
    for detail in state.structural:
        violations.append(Violation("I4", crash_at, detail))

    # I1 — every committed key present with the committed value.
    for k, v in snapshot.items():
        got = state.live.get(k)
        if got != v:
            violations.append(
                Violation("I1", crash_at, f"committed key {k!r} lost/wrong: want {v!r} got {got!r}")
            )

    if exact:
        for k, v in state.live.items():
            if k in snapshot:
                continue  # accounted for by I1
            if k in deleted:
                violations.append(
                    Violation("I3", crash_at, f"deleted key {k!r} resurrected as live {v!r}")
                )
            else:
                violations.append(
                    Violation("I2", crash_at, f"uncommitted key {k!r}={v!r} visible after recovery")
                )
    return violations
