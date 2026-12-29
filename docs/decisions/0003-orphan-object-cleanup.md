# ADR-0003: Cleanup of orphaned objects (lost commits & future compaction)

> Status: **Accepted** — Option A for compaction inputs, as implemented (status set 2026-12-27 to match the code)
> Date: 2026-07-11 (updated 2026-07-12) · Relates to: Phase 2 compaction

## Implemented in Phase 2 (current behaviour)

Option A (delayed GC by grace window) is what the code now does:
- Compaction moves input SSTable keys to `Manifest.obsolete` with an
  `obsolete_at` timestamp; the objects are **not** deleted on the commit path.
- `Engine.collect_garbage(grace_seconds, now=…)` deletes obsolete objects older
  than the grace window and commits the pruned obsolete list. The clock is
  injectable so the delay is deterministically testable (`test_gc.py`).
- **Tombstone GC rule:** a tombstone is dropped during compaction only on a
  **full** compaction (inputs == all live SSTables), where no older shadowed
  value can survive elsewhere. Partial compactions preserve tombstones. This is
  the strictly-safe rule (never wrong, occasionally keeps a tombstone longer);
  optimising it is future work.
- **Grace default (verifier hardening 2026-07-12):** `collect_garbage`'s default
  grace is **non-zero** (`DEFAULT_GC_GRACE_SECONDS = 3600`), a conservative upper
  bound on how stale a concurrent reader's manifest may be. `grace_seconds=0`
  (delete immediately) remains available but emits an explicit warning, because a
  zero default is a footgun: a second engine holding a pre-compaction manifest
  would get `NotFound` the instant the writer GCs. Single-writer use is unaffected.

## Context

Object storage has no atomic rename and objects are immutable, so "replace" is
"write new + swap pointer + eventually delete old". Two sources of dead objects:

1. **Lost commits (already happens in Phase 1):** a writer that loses the CURRENT
   CAS race has already written a manifest object (and a flush wrote an SSTable)
   that nothing references.
2. **Compaction (Phase 2):** rewriting N SSTables into one leaves the N inputs
   dead — but a reader holding an older CURRENT/manifest may still be fetching
   them. Deleting eagerly would break in-flight reads.

Phase 1 deliberately does **not** clean up (orphans accumulate); the crash test
asserts an orphan exists and is unreferenced.

## Options

**A. Delayed / GC-by-age:** never delete on the commit path; a separate sweeper
deletes objects that are (a) unreferenced by CURRENT and (b) older than a grace
window longer than the max reader lifetime.
- Pros: safe for in-flight readers; simple commit path.
- Cons: needs a grace-period parameter; transient extra storage cost.

**B. Reference-counted / mark-and-sweep from the manifest set:** track live
objects across recent manifests; delete when refcount hits zero and no manifest
in the retention set references them.
- Pros: tighter storage; explicit.
- Cons: more state; still needs a reader-grace assumption to be safe.

**C. Rely on bucket lifecycle policy (TTL on a prefix):** push expiry to S3.
- Pros: zero engine code.
- Cons: coarse; can delete objects a slow reader still needs; not portable to MinIO parity.

## Leaning

Option A (delayed GC by age) as the Phase 2 default — it is the safest against the "reader holds an old manifest"
hazard. The grace window is an argument of `collect_garbage`; its storage
cost was not measured. Objects orphaned by lost commits are not swept.

## Reversal conditions

- Storage cost of orphans becomes material (FINDINGS cost model) → move to B.
- A hard bound on reader lifetime can be enforced → shrink grace window.

## Decision

**Accepted: Option A, delayed deletion by a grace window, for compaction inputs
only.**

- **What the code does.** Compaction moves its inputs to `Manifest.obsolete` with a
  timestamp. Since 2026-12-29 a restore does the same for every SSTable that was
  live before it and is not live after it; before that, such files were in no list
  and were never deleted. `Engine.collect_garbage` deletes entries older than
  `grace_seconds` (3600 by default) that no branch head still lists
  (`src/s3lsm/engine.py`). Nothing calls it automatically.
- **Where the grace starts.** Each branch records in its own manifest when it stopped
  using a file. Since 2026-12-29 the grace counts from the latest of those times over
  all branch heads. Before, it counted from the time of the branch that ran GC, so a
  file another branch had dropped one second ago could be deleted under its readers
  (FINDINGS, Finding 18; `tests/test_gc_branches.py`, in-memory store).
- **Why delay.** A second engine that loaded the manifest before the compaction
  still names the old SSTables. Deleting them at once gives that reader `NotFound`.
  `grace_seconds=0` stays available and logs a warning. The delay is tested with an
  injected clock (`tests/test_gc.py`).
- **Is one hour right.** The value is a constant, not the result of a measurement.
  In this engine a `get` or `scan` loads the manifest at the start of the call and
  fetches its SSTables within the same call (`Engine.get`, `Engine.scan`), so a
  reader needs the old objects only for the length of one call. One hour is far
  above that. Its price is the storage held by obsolete objects for that hour,
  which was not measured in bytes per hour (see "What the delay holds" below).
- **Not covered.** Objects orphaned by a lost commit race or by a crash are never
  swept; only keys on the `obsolete` list are deleted. This is the first half of
  the problem in Context above and it stays open. A flush rejected by the version
  check (`flush(expected_seq=…)`) adds a third source: 100 rejections left 100
  orphan SSTables in FINDINGS, Finding 14. Manifest objects are never deleted either;
  with a flush every 10 rows they were 98.8% of the bucket after GC (Finding 20).
- **What the delay holds, measured.** In FINDINGS, Finding 17, the bucket held 4.0
  (tiered) to 5.4 (leveled) times the live data before GC ran and 1.12 times after,
  for 20,000 keys on the in-memory store. This is the first number for the storage
  cost named in the reversal conditions; it is one workload, without a time axis.
- **When to change.** See the reversal conditions above.
