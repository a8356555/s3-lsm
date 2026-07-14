# Phase A2 — Time-travel / branching (immutable-manifest "free lunch")

> Spike goal (from `docs/portfolio/06-future-spikes-specs.md §A2`): prove that
> immutable manifests + a mutable `CURRENT` pointer already give Neon-style
> branch / PITR "almost free", and that the one real cost — GC over a reference
> **DAG** instead of a single manifest — is a small, additive guard, not a rewrite.
>
> Branch semantics and the GC reference model are decided in **ADR-0005**
> (proposal; `TODO(Alan)` on both decision lines). This plan implements ADR-0005's
> leanings (redirect branches + protect-all-branch-heads GC).

## Thesis

> "A branch is a pointer. Two branches share every physical object until one
> writes. The only thing that stops being free is answering 'is this object still
> referenced?' — which goes from reading one manifest to unioning the live set of
> every branch. I implement that guard in ~30 lines and prove that removing it
> silently corrupts a sibling branch."

## Interface contracts (locked)

### `config.py`

```python
@dataclass(frozen=True)
class EngineConfig:
    ...
    branch: str = "main"                 # which branch this engine operates on

    @property
    def current_key(self) -> str:
        # main -> "<prefix>/CURRENT"  (UNCHANGED — existing tests + A3 crash suite
        #                              keep using exactly this key)
        # else -> "<prefix>/CURRENT-<branch>"
    @property
    def branch_pointer_prefix(self) -> str:
        return self.key("CURRENT")       # list_keys(this) enumerates all branches
```

`branch="main"` MUST map to the pre-existing `CURRENT` key verbatim (backward
compatibility is a hard constraint — the A3 crash suite and all integration tests
address `<prefix>/CURRENT`).

### `manifest.py`

```python
@dataclass(frozen=True)
class Manifest:
    ...
    parent_manifest_key: str | None = None   # the manifest this one was committed on
                                             # top of; None at genesis. History spine
                                             # for snapshots()/restore.

    def with_restored(self, target: "Manifest") -> "Manifest":
        # returns a manifest with target's live set (sstables/obsolete/flushed_wal_seq)
        # but seq = self.seq + 1  (forward-only rewind of visible state; keeps lineage)

# to_json/from_json gain "parent_manifest_key" (optional on read; default None)
```

```python
class ManifestStore:
    def load_current(self) -> tuple[Manifest, str, str] | None:
        # (manifest, current_pointer_etag, manifest_key)   # manifest_key is NEW (3rd)
    def commit(self, apply_fn) -> Manifest:
        # UNCHANGED protocol; additionally stamps new.parent_manifest_key = the
        # manifest_key it rebased onto (None if bootstrapping).
    # -- branch pointer ops (new; all go through CAS/conditional writes) --
    def create_branch_pointer(self, name: str, source_manifest_key: str, seq: int) -> None:
        # put_if_absent(CURRENT-<name>) -> raises BranchExists if the branch exists
    def restore(self, target_manifest_key: str) -> Manifest:
        # commit(with_restored(load(target)))  on THIS store's branch
    def list_branch_heads(self) -> list[BranchHead]:  # name, seq, manifest_key
    def snapshots(self) -> list[SnapshotInfo]:         # walk parent chain from head
```

### `engine.py` (thin wrappers — no protocol logic here)

```python
class Engine:
    def branch(self, name: str, from_snapshot: str | None = None) -> "Engine":
        # from_snapshot = a manifest_key (default = this engine's current head).
        # Creates CURRENT-<name> pointing at it; returns an Engine bound to <name>.
    def restore(self, snapshot: str) -> None:      # snapshot = a manifest_key
    def list_branches(self) -> list[BranchHead]:
    def snapshots(self) -> list[SnapshotInfo]:     # newest -> oldest on this branch
```

### GC change (the deep water — additive, `engine.collect_garbage`)

```
referenced = _referenced_sstable_keys()          # ⋃ head(b).sstables[].key over CURRENT*
deletable  = [o.key for o in obsolete
              if grace_elapsed(o) and o.key not in referenced]   # <-- new clause
```

`_referenced_sstable_keys()`: `list_keys(branch_pointer_prefix)` → for each pointer,
load its manifest → union of `sstables[].key`. Compaction merge executor and the
CAS commit loop are **untouched** (ADR-0005 Decision 2, Option A).

### Errors

`errors.BranchExists(name)` — raised by `create_branch_pointer` on a name clash.

## Test injection (mirrors A3, `tests/test_branching.py`)

Non-integration: monkeypatch `s3lsm.engine.ObjectStore` with a factory returning a
**single shared** `InMemoryStore` (one bucket, S3-faithful conditional writes), so
`main` + branch engines see the same backing dict. Runs green without MinIO (the
port-9000/MinIO integration path is environment-gated and unchanged by A2).

## Task list

1. [plan] this doc + ADR-0005 proposal + **red-light** `tests/test_branching.py` → commit
2. `config.branch` + branch-aware `current_key` / `branch_pointer_prefix`
3. `manifest.parent_manifest_key` + (de)serialise + `with_restored`; `load_current`
   3-tuple; `commit` stamps parent
4. `ManifestStore` branch pointer ops + `restore` + `list_branch_heads` + `snapshots`;
   `errors.BranchExists`
5. `Engine.branch/restore/list_branches/snapshots` wrappers
6. GC DAG guard in `collect_garbage`
7. Green the branch suite; **re-run A3 crash suite + full non-integration suite —
   MUST be unchanged**
8. Mutation self-check: GC ignores branch refs → mis-delete test goes red (paste output)
9. FINDINGS-A2 skeleton (numbers from real runs; interpretation `TODO(Alan)`)

## Mandated tests (red first)

| Test | Property | Teeth |
|------|----------|-------|
| `test_branch_isolation_writes_do_not_cross` | fork `dev` from `main`; divergent writes on each; each reads only its own | pointer independence + shared-base COW |
| `test_pitr_reads_historical_value_after_restore` | put v1/flush (S1), put v2/flush (S2), `restore(S1)` → get == v1 | time-travel read |
| `test_gc_does_not_delete_sstable_referenced_by_other_branch` | `dev` forked before `main` compacts+GCs the shared SSTable → `dev` still reads the old value | GC-DAG guard is load-bearing |
| `test_MUTATION_gc_ignoring_branches_deletes_live_sstable` | with GC restricted to the calling branch, the above scenario **must fail** (sibling read raises / wrong) | proves the guard has teeth |
| `test_list_branches_and_snapshots` | branches enumerated; parent chain walkable | history spine exists |
| `test_branch_name_validation` | reserved/empty/`/`-containing names rejected; duplicate → `BranchExists` | boundary validation |

## DoD

- Branch suite green on InMemoryStore; A3 crash suite (20) + full non-integration
  suite unchanged (paste both before/after counts).
- GC-ignores-branches mutation proven to make a test red (pasted output); reverted → green.
- Actual GC/compaction-critical diff LOC pasted; confirm ≤ 200 (kill clause).
- FINDINGS-A2 interpretation + ADR-0005 decision lines left `TODO(Alan)`.

## Non-goals

- Real-S3 / MinIO branch runs (env-gated; the property lives on the faithful
  in-memory model, exactly as A3 argued).
- PITR retention horizon / deep time-travel past a swept compaction (ADR-0005
  Decision 2 Option B; `TODO(Alan)`).
- Per-branch WAL streams (`durability="batched_wal"` × branch) — flagged, not built.
- Concurrent cross-branch GC races (single-writer per branch assumed, as elsewhere).
