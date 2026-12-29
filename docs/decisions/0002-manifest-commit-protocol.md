# ADR-0002: Manifest commit protocol — pointer + If-Match vs monotonic If-None-Match

> Status: **Accepted** (unique-key immutable manifest + mutable CURRENT pointer; ratified by Alan 2026-07-11)
> Date: 2026-07-11 · Relates to: Phase 0 spike, ADR-0004

## Context

A commit must atomically advance "which set of SSTables is live" using only S3
conditional writes (the Phase 0 primitives). Two writers may race; exactly one
must win and the loser must rebase. Backed by the spike numbers
(docs/spike-conditional-writes.md).

## Options

**A. Unique-key immutable manifest + mutable `CURRENT` pointer, swapped via `If-Match`** (Phase 1 default)
- Write `manifest/{seq}-{uuid}.json` (unique key, immutable), then
  `PUT CURRENT` with `If-Match=<etag>` (or `If-None-Match:*` to bootstrap).
- Read: `GET CURRENT` → `GET manifest_key`.
- Pros: uses both spike primitives; a losing commit leaves a harmless **orphan**
  manifest object (never a corrupting overwrite, because keys are unique).
- Cons: read costs two round-trips (pointer + manifest) unless the pointer is
  cached; needs orphan cleanup (ADR-0003).

**B. Monotonic `manifest/{seq}.json` created with `If-None-Match:*`, no pointer**
- Current = highest seq that exists. Commit = create `manifest/{seq+1}` with
  `If-None-Match:*`; on 412 someone took it → re-read, rebase, try `seq+2`.
- Pros: one fewer object; no mutable pointer.
- Cons: "find the current seq" needs a LIST (extra cost, and on real S3 an
  eventually-consistent-listing hazard historically); the commit key is shared,
  so a naive overwrite path would corrupt — the `If-None-Match` guard is
  load-bearing and easy to get wrong.

## Leaning

Option A. It exercises both CAS primitives, keeps corruption impossible by
construction (unique keys), and avoids LIST on the read path. Its costs (double read,
orphans) are exactly the trade-offs the repo wants to measure, not hidden ones.

## Reversal conditions

- Pointer double-read latency dominates read cost AND caching proves insufficient.
- Orphan accumulation / cleanup (ADR-0003) turns out more expensive than a LIST.
- **High writer concurrency makes the single CURRENT pointer a hot spot.** Note
  the fix here is NOT to switch commit protocols — the monotonic-`If-None-Match`
  variant has the *same* single-point-of-serialization. The measured cost is the
  Phase 0 **2.6× CAS-attempt amplification at 8 writers**
  (docs/spike-conditional-writes.md §C2); the answer is to converge to a **single
  committer / batched commit** in front of the pointer, which is exactly the
  design space of **ADR-0004 (WAL/durability)**. Reversal of *this* ADR is only
  warranted if a pointer-free scheme is shown to remove that serialization, which
  the spike suggests it does not.

## Decision

**Accepted: unique-key immutable manifest object + mutable `CURRENT` pointer,
swapped with `If-Match` (`If-None-Match:*` to bootstrap).**

- **What the code does.** `ManifestStore.commit` writes
  `manifest/{seq}-{uuid}.json`, then swaps `CURRENT` with a conditional write. On a
  conflict it reloads, applies the change again and retries
  (`src/s3lsm/manifest.py`).
- **Fixed read path.** A reader finds the current state with at most two GETs, pointer
  then manifest. The pointer-free alternative needs a LIST to find the newest manifest.
- **A lost or interrupted commit cannot damage anything.** Every manifest has its
  own key, so a writer that loses the race, or crashes between the manifest PUT
  and the pointer swap, leaves one unreferenced object and nothing else. The
  reverse order does break: swapping the pointer first gives 22 violations in the
  crash scan (FINDINGS, Finding 10, M1).
- **Old manifests stay in place.** Branches and restore (ADR-0005) were later built
  on this without changing the commit loop.
- **Format version** (since 2026-12-29). A manifest or pointer with a higher
  `format_version` than the code supports raises `UnsupportedFormat` on every read path,
  so an old engine cannot write it back without the fields it does not know (FINDINGS,
  Finding 22).
- **Every manifest lists every live file**, so manifest bytes grow with the square of the
  number of commits: 138.8 MB for 1.16 MB of rows with a flush every 10 rows (Finding 20).
- **Cost.** Every `get` reads the pointer; the manifest is read again only when the
  pointer names one the engine does not hold (one-entry cache, added 2026-12-28). All
  writers queue on one pointer: 2.61× attempts at 8 writers in the spike. A
  rejected CAS is cheaper than a successful one (6.85 vs 9.70 ms p50), but an
  engine retry also re-reads the pointer and manifest and writes a new manifest.
  Since 2026-12-28 the loop stops after 10 attempts and waits a random time between
  them (FINDINGS, Finding 12). Orphan manifests are never deleted
  (ADR-0003).
