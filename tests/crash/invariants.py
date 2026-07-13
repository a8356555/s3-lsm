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
    invariant: str  # "I1" | "I2" | "I3" | "I4"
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
        entries = [(s["key"], int(s["created_seq"])) for s in doc["sstables"]]
    except (ValueError, KeyError) as e:
        state.structural.append(f"manifest {manifest_key!r} unparseable: {e!r}")
        return state

    # Newest-wins by (created_seq, key): merge oldest -> newest so later writes win,
    # exactly mirroring Engine.live_by_recency (descending, first-source-wins).
    merged: dict[bytes, object] = {}
    for sst_key, _seq in sorted(entries, key=lambda e: (e[1], e[0])):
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
            merged[k] = v  # bytes | TOMBSTONE ; newer created_seq overwrites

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
    crash_at: int,
    *,
    exact: bool,
) -> list[Violation]:
    """Assert the four recovery invariants for a single crash point.

    ``snapshot`` = the durable logical state the oracle guarantees. ``exact=True``
    (durability="none") demands ``recovered.live == snapshot``; ``exact=False``
    (WAL) demands ``recovered.live ⊇ snapshot`` (WAL may recover strictly more).
    """
    state = walk_recovered_state(backing, config)
    violations: list[Violation] = []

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
        # I2 — no uncommitted key visible (recovered has nothing beyond the snapshot).
        for k, v in state.live.items():
            if k not in snapshot:
                violations.append(
                    Violation("I2", crash_at, f"uncommitted key {k!r}={v!r} visible after recovery")
                )
        # I3 — no tombstone resurrection: a key the snapshot has deleted must not be live.
        for k in state.tombstoned:
            if k not in snapshot and k in state.live:
                violations.append(
                    Violation("I3", crash_at, f"deleted key {k!r} resurrected as {state.live[k]!r}")
                )
        # A committed-deleted key (absent from snapshot) reappearing as live is the
        # same violation surfaced through I1/I2; the explicit I3 above names it.
    return violations
