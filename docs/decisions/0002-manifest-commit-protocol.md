# ADR-0002: Manifest commit protocol — pointer + If-Match vs monotonic If-None-Match

> Status: **Accepted** (unique-key immutable manifest + mutable CURRENT pointer; ratified by Alan 2026-07-11)
> Date: 2026-07-11 · Relates to: SPEC.md "必交付 ADR ②", Phase 0 spike, ADR-0004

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
swapped with `If-Match` (`If-None-Match:*` to bootstrap).** Rationale:

- **(a) Deterministic read path.** Read is a fixed two hops (pointer → manifest);
  the monotonic-seq alternative needs a LIST / forward-probe to find "current".
- **(b) Immutable manifests.** Being content-addressable-ish and never mutated,
  they are safely cacheable and give natural history / time-travel for free.
- **(c) Convergent production pattern.** The same shape appears in Iceberg's
  catalog pointer swap and SlateDB's manifest CAS — this is the industry answer,
  not a bespoke one.
- **(d) Measured retry cost is controllable.** The Phase 0 spike shows a rejected
  CAS (412) is *cheaper* than a successful one, so pointer-CAS retry under
  contention has a bounded, measured cost rather than an unknown one.

`TODO(Alan): 發布前用自己的話改寫本段`
