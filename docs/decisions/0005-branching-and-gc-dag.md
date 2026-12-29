# ADR-0005: Time-travel / branching — branch semantics & GC over the reference DAG

> Status: **Accepted** — Decision 1 Option A and Decision 2 Option A, as implemented in Phase A2 (status set 2026-12-27 to match the code)
> Date: 2026-07-14 · Relates to: ADR-0002 (manifest commit protocol), ADR-0003 (orphan/obsolete cleanup)

## Thesis under test

> "Immutable manifests + immutable SSTables + a mutable `CURRENT` pointer already
> give us branch / point-in-time-restore for *almost free* — a branch is
> just another pointer, and diverging branches share physical objects until they
> write. The one place it is *not* free is GC: 'is this object still referenced?'
> stops being a single-manifest question and becomes a walk over every branch."

This ADR records the two design choices that decision hinges on: **(1) branch
semantics** (how a branch relates to its base) and **(2) the GC reference model**
(how the sweeper decides an object is dead once more than one pointer exists).

---

## Decision 1 — Branch semantics

### Options

**A. Redirect / pointer-fork (git-style).** A branch `b` is a second
mutable pointer `CURRENT-b` initialised to the *same manifest object* the source
snapshot points at. Because manifests and SSTables are immutable, both branches
read the identical physical objects until one of them commits; a write on `b`
CAS-swaps only `CURRENT-b` to a *new* manifest, leaving other branches untouched.
Divergence is copy-on-write **at the manifest/SSTable granularity, for free** —
no data is copied at branch time.
- Pros: O(1) branch (one small pointer PUT); zero data duplication; isolation is a
  direct consequence of pointer independence + immutability (nothing new to
  enforce on the write path); PITR falls out (restore = repoint / re-commit an old
  manifest's content).
- Cons: shared physical objects mean GC must reason about *all* pointers
  (Decision 2 — the real cost); unbounded branches ⇒ unbounded retention unless a
  horizon is set.

**B. Copy-on-write with eager manifest copy.** Branch time copies the manifest (not
data) and rewrites keys under a branch-scoped prefix; deeper isolation of the
namespace.
- Pros: each branch's objects live under its own prefix ⇒ GC per-prefix is simple.
- Cons: copying SSTable *objects* per branch defeats the "free lunch"; or, if only
  the manifest is copied, we are back to shared SSTables and Decision 2 anyway —
  strictly more code for no isolation win.

**C. Full physical copy (snapshot = new bucket/prefix, deep copy).** Trivially
correct GC (branches share nothing).
- Pros: no shared-reference GC problem at all.
- Cons: branch cost = O(dataset); this is exactly the thing the thesis claims we
  *don't* need to pay. A non-starter for the "free branch" claim.

### Leaning

**Option A (redirect / pointer-fork).** It is the only option that actually
demonstrates the thesis (free branch, shared objects). The main branch keeps the
existing `CURRENT` key verbatim, so every current test and the A3 crash suite are
byte-for-byte unaffected; named branches get `CURRENT-{name}`.

`restore(snapshot)` under Option A = commit a *new* manifest whose content equals
the target snapshot's (seq bumped, `parent_manifest_key` = current head) and
CAS-swap the branch pointer. Forward-only seq keeps manifest keys monotonic and
preserves lineage (you can restore, then restore the restore). This is a rewind of
*visible state* without destroying history — a deliberate choice over a
destructive pointer-rewind.

### Reversal conditions

- Branch namespaces must be hard-isolated (multi-tenant, security) → move to B/C.
- Retention/GC over shared objects proves too subtle in production → C.

### Decision 1 rationale

**Accepted: Option A, pointer fork.** `ManifestStore.create_branch_pointer` writes one
`CURRENT-<name>` object that names an existing manifest, and copies nothing
(`src/s3lsm/manifest.py`). It fits because manifests and SSTables are never
modified, so two pointers can share them, and `commit` only swaps the pointer of
its own branch. `restore` commits the old content as a new manifest, so history is
kept. The cost is that all branches share one prefix: GC must read every branch
head (Decision 2), and WAL with branches is untested. Change to B or C if branches
must be isolated at the storage level.

---

## Decision 2 — GC reference model (the deep water)

Today (ADR-0003) GC is single-manifest: `collect_garbage` deletes objects on the
*current* manifest's `obsolete` list once older than the grace window. With one
pointer, "unreferenced by CURRENT" is the whole truth. With branches it is a
**lie**: an SSTable retired to `obsolete` on `main` (compaction rewrote it) may
still be a **live** SSTable in `CURRENT-dev`'s manifest. Deleting it corrupts
`dev`. "Is this object dead?" becomes: *is it referenced by ANY branch's live set?*

### Options

**A. Live-set union over all branch heads (chosen default).** GC computes
`referenced = ⋃ {s.key for s in head(b).sstables}` across every `CURRENT*` pointer,
and refuses to delete any key in `referenced`. Additive guard on the existing
sweeper; compaction and the CAS commit loop are **untouched**.
- Pros: smallest correct change; directly kills the mis-delete hazard the spec's
  mutation targets; no per-object refcount state to keep consistent.
- Cons: protects only what a branch *head* currently references. It does **not**
  protect arbitrarily-deep historical snapshots (a compaction input that no head
  lists but an old snapshot in some parent-chain still names). Deep PITR past a
  compaction is therefore best-effort under Option A (see horizon below).

**B. Reachability closure over the full manifest DAG.** `referenced` = transitive
closure of SSTable keys over *every* manifest reachable by walking
`parent_manifest_key` from every branch head — i.e. protect all of history.
- Pros: any historical snapshot is always restorable; strongest PITR.
- Cons: compaction inputs are named by the *pre-compaction* manifest, which lives
  forever in the parent chain ⇒ GC can essentially **never reclaim** compaction
  inputs. Storage grows monotonically. A **retention
  horizon** (PITR window) would bound this; without one, Option B = "never GC anything historical".

**C. Explicit reference counting per object.** Maintain a refcount object per
SSTable, inc on manifest reference, dec on obsolete; delete at zero.
- Pros: O(1) GC decision; no scan.
- Cons: a second mutable structure that must stay consistent with manifests under
  CAS + crashes — reintroduces exactly the atomicity problem the immutable-manifest
  design removed. High risk for a spike.

### Leaning

**Option A as the Phase-A2 default**, with the **retention-horizon** knob
(Option B bounded by a PITR window) recorded as the follow-on decision. Rationale:
A is the minimal change that makes *branch isolation* correct (the mandated killer
property), it leaves the commit/compaction protocol untouched, and it makes the
cost of "deep time-travel past a compaction" explicit rather than silently
unbounded. With a horizon (e.g. "restorable for 7 days"), GC would
protect `heads ∪ (snapshots newer than horizon)` — a bounded version of B that
is a strict superset of A. That horizon is a product decision, not a spike one.

### Estimated blast radius (kill-clause check, spec §A2: >200 LOC rewrite of
### compaction/GC ⇒ stop & return to backlog)

Counted against the *pre-implementation* estimate; actuals pasted in FINDINGS-A2.

| Area | Change | Est. LOC |
|------|--------|---------:|
| `compaction.py` (merge executor, strategies) | **none** — wrapped, not rewritten | 0 |
| `engine.collect_garbage` | compute `referenced`, add one filter clause | ~6 |
| new helper `_referenced_sstable_keys()` + list-all-branch-pointers | additive | ~22 |
| **GC/compaction-critical total** | | **~28** |
| `manifest.py` `parent_manifest_key` field + (de)serialise + `with_restored` | additive | ~14 |
| `ManifestStore` parent threading + branch pointer ops | additive | ~55 |
| `Engine` thin wrappers `branch/restore/list_branches/snapshots` | additive | ~35 |
| `config.branch` + `current_key` branch-aware | additive | ~8 |

**GC/compaction rewrite ≈ 28 LOC ≪ 200 ⇒ kill clause NOT triggered; implement.**
If the *actual* GC/compaction-critical diff exceeds 200 LOC, stop and return to
backlog per the spec. (Total src addition ~140 LOC, mostly additive plumbing.)

### Reversal conditions

- Deep PITR past compactions becomes a hard requirement → adopt B + retention horizon.
- GC scan cost over many branches shows up in FINDINGS → move to C (refcounts).
- Branch count grows unbounded in practice → enforce a horizon / branch TTL.

### Decision 2 rationale

**Accepted: Option A, protect the SSTables of every branch head.**
`Engine._head_manifests` reads the head manifest of each `CURRENT*` pointer,
`_referenced_sstable_keys` collects their live SSTables, and `collect_garbage` skips
those keys (`src/s3lsm/engine.py`). Since 2026-12-29 the same head manifests also set
where the grace window starts: at the latest time any branch stopped using the file
(ADR-0003). With the guard
removed, another branch gets `NotFound` on its next read
(`tests/test_branching.py`). No retention horizon is built. Snapshots older than a
head are not protected, so a snapshot can be read only until GC deletes its
SSTables. Protecting all history (Option B) would mean compaction inputs are never
reclaimed, and the repo has no storage measurement to size a horizon with. Add a
horizon when restore to a fixed age becomes a requirement.

---

## Consequences / known limitations

- **PITR depth**: under Option A, a snapshot whose SSTables a compaction has retired
  and GC has swept can no longer be read. `restore` and `branch(from_snapshot=…)`
  check this before writing: they list the SSTable prefix once and raise
  `SnapshotUnavailable`, naming the snapshot and the missing SSTables
  (`ManifestStore.load_snapshot`, `src/s3lsm/manifest.py`; tested on the in-memory
  store only). The check is not atomic with the commit. A GC in another process
  that read the branch heads before the restore committed can still delete an
  SSTable the restored head needs, and the failure then shows up as `NotFound` on a
  later read, as before. Closing that window needs a retention horizon or a GC that
  re-reads branch heads before each delete; neither is built. The restorable window
  is not measured.
- **WAL × restore** (changed 2026-12-29): restore used to take the target snapshot's
  `flushed_wal_seq`, so the value could move back. A WAL object that an earlier crash
  had left behind was then replayed at the next open and brought the undone value
  back. `Manifest.with_restored` now keeps the higher of the two values. Tested on the
  in-memory store: `tests/test_restore_lists.py`, and rule ⑥ of the crash scan in
  workloads that restore with the WAL on (FINDINGS, Findings 9 and 18).
- **WAL × branch**: all branches share one WAL prefix and `flush` deletes every WAL
  object under it. Per-branch WAL streams are not built, and the WAL with more than
  one branch is not tested.
- **Restore of another branch's snapshot** (changed 2026-12-29): the snapshot's files can
  have a higher `created_seq` than this branch's `seq`. Later flushes then ranked below
  them and stayed hidden. `Manifest.with_restored` now moves `seq` past the snapshot's.
- **Restore during a compaction** (changed 2026-12-29): the restore can bring back files
  that the compaction's plan did not know. The compaction is then dropped when it commits
  (`Manifest.with_compaction`; the reason is in docs/phases/phase-2-plan.md §0).
- **Restore and the obsolete list** (changed 2026-12-29): restore used to copy the
  target's obsolete list. Files that were live before the restore and not after it
  were then in no list and never deleted. They now join the obsolete list with the
  time of the restore, and files that are live again leave it. Restoring to a
  snapshot from before a GC puts the files that GC deleted back on the list; the
  next GC deletes them again, which is a request for an object that is not there
  (read from the code; no test covers it).
- **Restore keeps unflushed writes**: writes in the MemTable and in the WAL are not
  part of a snapshot. They survive a restore and the next flush commits them.
- **Branch of a branch**: falls out of Option A (a branch's head is just a manifest
  key); tested lightly, not exhaustively.
