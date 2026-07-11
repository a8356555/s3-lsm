# ADR-0003: Cleanup of orphaned objects (lost commits & future compaction)

> Status: **PROPOSAL / Phase 2** (surfaced now because Phase 1 already creates orphans)
> Date: 2026-07-11 · Relates to: SPEC.md "必交付 ADR ③", Phase 2 compaction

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

Option A (delayed GC by age) as the Phase 2 default — it is the standard
object-store answer and the safest against the "reader holds an old manifest"
hazard. Grace window = a config knob, measured in FINDINGS.

## Reversal conditions

- Storage cost of orphans becomes material (FINDINGS cost model) → move to B.
- A hard bound on reader lifetime can be enforced → shrink grace window.

## Decision

`TODO(Alan): review at Phase 2 start. One-line rationale:`
