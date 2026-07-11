# ADR-0002: Manifest commit protocol — pointer + If-Match vs monotonic If-None-Match

> Status: **PROPOSAL** (Phase 1 default implemented; final call is Alan's)
> Date: 2026-07-11 · Relates to: SPEC.md "必交付 ADR ②", Phase 0 spike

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
  manifest object (never a corrupting overwrite, because keys are unique); maps
  cleanly to the Iceberg catalog-pointer model.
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
construction (unique keys), avoids LIST on the read path, and is the honest
analogue of a real table-format catalog pointer. Its costs (double read,
orphans) are exactly the trade-offs the repo wants to measure, not hidden ones.

## Reversal conditions

- Pointer double-read latency dominates read cost AND caching proves insufficient.
- Orphan accumulation / cleanup (ADR-0003) turns out more expensive than a LIST.
- We want to demonstrate the pointer-free variant as a FINDINGS contrast.

## Decision

`TODO(Alan): review — accept pointer+If-Match for Phase 1 / switch / hybrid. One-line rationale:`
