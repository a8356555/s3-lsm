# FINDINGS — s3-lsm

> **How to read this file:** the agent fills in *raw numbers, tables, and the
> experimental setup*. Every **interpretation** — what a number *means*, why it
> is surprising, and which production system it explains — is marked
> `TODO(Alan)` and must be written by Alan by hand (portfolio iron rule: the
> defence comes from writing the interpretation yourself). Each finding must, per
> the overview surprise rule, name a production system it explains or challenges.

> Status after Phase 0 + Phase 1: raw data below is **local MinIO only**. No
> real-S3 numbers yet (deferred to a $10 human-run). Treat all latencies as a
> lower bound / mechanism check, not a prediction of S3.

---

## Finding 1 — Conditional-write CAS actually works, and is version-gated

**Raw data** (docs/spike-conditional-writes.md, [`spike-raw-results.json`](docs/spike-raw-results.json)):
- MinIO `RELEASE.2025-04-08T15-41-24Z`: all 7 CAS capability checks pass
  (If-None-Match fresh→200, existing→412; If-Match correct→200, stale→412;
  losing write did not mutate the object).
- botocore `1.35.99` exposes `IfNoneMatch`/`IfMatch` as native params.

**Surprise class:** ☐ counter-intuitive number ☐ unmeasured trade-off
☑ "explains why system X is designed that way"

**Production-system hook (fill in):**
`TODO(Alan): connect to Iceberg snapshot commit / S3 Tables pushing CAS into the storage layer / "why nobody built a DB on S3 before 2024 CAS primitives". Your words.`

**Interpretation:** `TODO(Alan)`

---

## Finding 2 — Latency profile of the primitives (1 KB object, loopback)

**Raw data** (1000 iters/op, ms):

| Op | p50 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| PUT (overwrite) | 10.72 | 13.70 | 25.17 | 36.57 | 68.57 |
| GET | 4.41 | 5.91 | 10.98 | 15.22 | 53.93 |
| CAS success (If-None-Match) | 9.70 | 13.45 | 26.24 | 99.82 | 123.74 |
| CAS conflict (→412) | 6.85 | 9.39 | 20.28 | 42.20 | 89.97 |

Observations (facts only): a successful CAS ≈ a plain PUT; a *rejected* CAS is
cheaper than a successful one (412 short-circuits before a durable body write);
GET ≈ half of PUT at every percentile.

**Production-system hook (fill in):**
`TODO(Alan): the ~10ms metadata floor and its relation to Turbopuffer's documented ~10ms consistent-read floor. Note our loopback p50 ≈ real-S3 p50 is a coincidence; the divergence you EXPECT on real S3 is the interesting bit.`

**Interpretation + the real-S3 re-run you still owe:** `TODO(Alan)`

---

## Finding 3 — Cost of the single-writer commit point (contention)

**Scope of these numbers (honesty note):** the amplification/latency figures
below are measured on the **spike's** standalone CAS loop
(`spikes/conditional_write_spike.py`), *not* the product `ManifestStore.commit`
path. The product path is **correctness-tested at 4 writers** (no lost update +
a real CAS retry, `test_concurrent_commit.py`), **not benchmarked**. Do not cite
these as product commit-throughput numbers.

**Raw data** (8 writers, 30 rounds, single CURRENT pointer, spike loop):
- Safety invariant: single-attempt against a shared etag → **exactly one winner
  every round** (30/30).
- Realistic (retry-to-success): all writers commit, `seq` conserved (30/30);
  **attempt amplification = 2.61×** (8 writers → ~20.9 total CAS attempts, range
  16–29); time for all 8 to serialize through the one pointer: p50 = 346.9 ms,
  p99 = 719.9 ms.

**Surprise class:** ☑ unmeasured trade-off curve (commit throughput vs writer count)

**Production-system hook (fill in):**
`TODO(Alan): the single-writer commit bottleneck → Turbopuffer's ~200ms commit vs 20ms, Iceberg single-writer snapshot commit. What does 2.6x amplification at 8 writers imply for a real workload? Extrapolate honestly to real-S3 RTT.`

**Interpretation:** `TODO(Alan)`

---

## Finding 4 — Crash recovery: committed state is never corrupted by a mid-flush crash

**Raw data** (test_crash_recovery.py, real subprocess SIGKILL'd at the
after-sstable-put seam):
- child died by signal (`returncode == -SIGKILL`);
- the victim SSTable object is physically present in the bucket (crash happened
  after the PUT) but is **not** referenced by CURRENT (seq stays at the baseline);
- a fresh Engine reads the committed baseline; the un-committed batch is absent.

**Production-system hook (fill in):**
`TODO(Alan): "un-referenced object = does not exist" as the recovery invariant, and how the absence of a WAL (ADR-0004) makes the un-committed batch a real data-loss window. Which systems accept this window and which don't?`

**Interpretation:** `TODO(Alan)`

---

## Phase 2 — mechanisms now in place (numbers are Phase 3)

Phase 2 built the read/write-path machinery; it is **correctness- and
mechanism-tested** (observable counters + mutation self-checks) but **not yet
benchmarked**. Each item below is a Phase 3 measurement slot — raw numbers and
the production-system hook are `TODO(Alan)`; do not cite any figure until the
Phase 3 (and real-S3) runs exist.

### Finding 5 — bloom + zone-map read pruning
Mechanism confirmed: an in-range **absent** key is answered without reading any
block (`last_bloom_skipped`, `last_blocks_scanned==0`); a narrow scan opens only
overlapping SSTables (`last_scan_sstables_opened`).
`TODO(Alan)`: measure I/O (GET count / bytes) saved vs a no-bloom baseline; hook
to how object-storage engines trade a bloom read for avoided block GETs.

### Finding 6 — tiered vs leveled compaction amplification
Both strategies implemented and switchable. `CompactionStats(inputs_read,
entries_in, entries_out, tombstones_dropped)` is emitted per job.
`TODO(Alan)`: the write/read-amplification curve, tiered vs leveled, **on object
storage vs local LSMTree v1** — which v1 conclusions flip and why (SPEC.md Phase 3 #4).

### Finding 7 — WAL durability window vs commit cost
Batched WAL recovers the exact batch Phase 1 loses at the commit seam
(`test_crash_recovery_wal.py`). Durability window = `wal_batch_size` ops.
`TODO(Alan)`: the `$/1M writes vs batch size vs durability window` curve — the
Turbopuffer/WarpStream/AutoMQ trade-off made concrete (SPEC.md Phase 3 #3, ADR-0004).

Data point (verifier hardening): the WAL resurrection risk was reachable only by
manually planting a stale WAL object; the fix replaced an *implicit* ordering
contract with an *explicit* `flushed_wal_seq` guard (mutation-tested).
`TODO(Alan)`: the interview-grade version of "implicit-contract-becomes-explicit-
invariant" — which real object-storage WAL designs carry this same guard, and
where an implicit contract would have bitten in production.

### Finding 8 — delayed deletion cost
Compaction inputs survive until `collect_garbage` past a grace window (ADR-0003).
`TODO(Alan)`: transient storage overhead of the grace window vs GC frequency.

## Phase A3 — crash consistency proven at every IO-op boundary

> Setup: an in-memory store models S3 conditional-write semantics
> (`If-None-Match` / `If-Match`); a `FaultyStore` counts every IO op and raises
> a deterministic crash before op `k`. For each workload the scan crashes before
> **every** op boundary `k in range(total_ops+1)`, recovers, and re-checks four
> invariants against an **engine-independent** oracle (structural manifest walk +
> logical durable snapshot; the engine's own read path is never used to certify
> itself). Fully deterministic, no MinIO. Harness: `tests/crash/`, driver
> `tests/test_crash_property.py`. Complements the existing real-SIGKILL tests
> (`test_crash_recovery*.py`) which validate the seam against a real backend;
> this proves the *protocol* across all boundaries.

### Finding 9 — recovery invariants hold at 100% of IO-op crash boundaries

**Raw data** (`.venv/bin/python -m pytest tests/test_crash_property.py -q` → 16 passed):

| workload | steps | none: ops / crash-points / violations | wal: ops / crash-points / violations |
|---|---|---|---|
| put_only | 3 | 5 / 6 / 0 | 13 / 14 / 0 |
| delete_then_reput | 6 | 15 / 16 / 0 | 27 / 28 / 0 |
| interleaved_put_delete | 8 | 10 / 11 / 0 | 27 / 28 / 0 |
| overwrite_same_key | 7 | 25 / 26 / 0 | 37 / 38 / 0 |
| flushes_trigger_compaction | 10 | 38 / 39 / 0 | 53 / 54 / 0 |
| compact_then_gc | 8 | 31 / 32 / 0 | 43 / 44 / 0 |
| **named total** | | **130 crash points, 0 violations** | **206 crash points, 0 violations** |

Plus hypothesis-generated `put/delete/flush/compact` mixes (40 examples, each
exhaustively crash-scanned) — 0 violations. The four invariants: ① committed data
present, ② uncommitted data invisible, ③ no tombstone resurrection, ④ manifest
self-consistent (CURRENT → manifest → every live SSTable resolves).

`TODO(Alan)`: interpretation — which production system does this exercise
explain (e.g. why the RocksDB/LevelDB MANIFEST is written-then-pointer-swapped;
why object-store engines put the atomic commit at a single CAS pointer)? What is
the honest scope limit (in-memory model vs real S3 durability)?

### Finding 10 — every invariant has a mutation that proves it is load-bearing

Each of the four invariants is backed by a mutation the scan **actually catches**
(so none is asserted-but-unproven). All mutations are test-side monkeypatches;
`src/` is untouched. Raw data from `scan_with_mutation` / `check_invariants`:

| invariant | mutation | result |
|---|---|---|
| **I1** committed data present | M1 reorder commit (below) | 16 × I1 `committed key … lost` |
| **I4** manifest self-consistent | M1 reorder commit (below) | 6 × I4 `CURRENT references missing manifest object …` |
| **I3** no tombstone resurrection | **M3** force `drop_tombstones=True` on every compaction | **6 × I3** `deleted key b'k' resurrected as live b'v2'` (crash points 38–43); un-mutated control 0 |
| **I2** uncommitted invisible | positive-assertion test (below) | I2 `uncommitted key b'ghost'=b'x' visible` |

- **M1 — reorder commit** (swap `CURRENT` to the new manifest **before** the
  manifest object is written), workload `flushes_trigger_compaction`
  (`total_ops=38`): **22 violations** = 6 × I4 + 16 × I1. Reverted → 0. A crash
  between the pointer swap and the object write leaves CURRENT dangling.
- **M3 — dropped-tombstone resurrection**, workload `resurrection_bait`
  (`total_ops=43`): dropping tombstones on a **partial** compaction deletes a
  tombstone while an older `k=v2` survives in a non-input L1 SSTable → `k`
  resurrects. The oracle knows `k` is committed-deleted, so it lands as **I3**
  (not I2/I1) — 6 crash points, clean single-invariant signature. Un-mutated → 0.
- **I2 — uncommitted-visible** is *structurally unreachable* by a single-threaded
  SUT mutation: recovery is CURRENT-anchored and commit writes **data-before-pointer**,
  so any ordering break surfaces as I4/I1 (that is exactly what M1 shows), never as
  a silent extra key. There is no orphan-scanning recovery code to mutate. To prove
  the I2 branch is not vacuous, `check_invariants` is fed a store whose CURRENT
  manifest references an orphan SSTable carrying a never-committed key `ghost` →
  it reports I2. (Same shape of result as M0: the invariant is real, but no
  single-writer crash path reaches it.)
- **M0 — manifest CAS → blind PUT** (the spec's named mutation): **0 violations**
  single-threaded. On one writer an S3 PUT is already atomic, so dropping `If-Match`
  changes nothing a crash can observe. CAS defends **concurrency**, not
  crash-atomicity — proven by `test_concurrent_commit.py` (blind PUT → lost update;
  independent verifier measured seq=1 vs 4 with 4 writers).

`TODO(Alan)`: framing for the writeup — three of four invariants (I1/I4/I3) have a
crash-path mutation; I2 and the CAS mutation (M0) are provably out of reach of a
single-threaded crash oracle. The lesson: crash consistency and concurrency
consistency need **different** oracles, and an invariant can be real yet
unreachable by a given fault model. (No ADR change; the commit protocol is unchanged.)

## A2 — Time-travel / branching: the immutable-manifest "free lunch" and its one bill

> Spike: `docs/phases/phase-a2-plan.md`; decisions: ADR-0005. All numbers below
> are from the in-memory S3-faithful model (`tests/test_branching.py`), the same
> faithful-model argument A3 makes; MinIO integration is env-gated (a `node`
> process holds :9000 in this box, so the 18 MinIO tests are deselected, not run).

### F-A2-1 — A branch is one small PUT; isolation is *inherited*, not enforced.

`Engine.branch(name)` writes a single `CURRENT-<name>` pointer at the source
manifest key and copies **zero** SSTables/manifests. Two branches read identical
physical objects until one commits; a write CAS-swaps only that branch's pointer.
Branch isolation (`test_branch_isolation_writes_do_not_cross`, green) is therefore
a *consequence* of pointer independence + immutability — the write path gained
**0 lines** to make it hold. `main` keeps the pre-A2 `CURRENT` key verbatim, so the
A3 crash suite (20) and the full non-integration suite are byte-for-byte unaffected
(66 → 72 = the 6 new tests; `20 passed` crash suite unchanged).

`TODO(Alan)`: the interpretation — *which production system this explains* (Neon's
"branch is a pointer at an LSN"; Dolt/git-for-data). One paragraph, hand-written.

### F-A2-2 — The bill lands entirely on GC, and it is ~10 lines.

"Is this object still referenced?" stops being a single-manifest question the moment
a second pointer exists. The whole cost of branching is one guard in
`collect_garbage`: `referenced = ⋃ head(b).sstables` over all `CURRENT*`, then
`o.key not in referenced`. Measured diff (`git diff --numstat`):
`compaction.py` **0 lines changed**; the GC-critical code (guard + the
`_referenced_sstable_keys` helper) is **~10 non-comment lines**. Kill-clause
threshold was 200 LOC of compaction/GC rewrite → **not triggered** (ADR-0005 §
"blast radius"). The thesis "almost free" survives contact with the code: free to
branch, ~10 lines to GC safely.

### F-A2-3 — Removing that guard silently eats a sibling branch (mutation has teeth).

With the guard disabled (`referenced = set()`), `main` compacts a shared SSTable to
`obsolete`, GCs it, and a cold reopen of `dev` — which never wrote that key — raises
`NotFound` on the deleted object:

```
src/s3lsm/store→ InMemoryStore.get:  raise NotFound(key)
E   s3lsm.errors.NotFound: t/sstable/22b6783ff1a84e659771c99963ea16c4.sst
FAILED tests/test_branching.py::test_gc_does_not_delete_sstable_referenced_by_other_branch
1 failed in 1.35s
```

Guard restored → `6 passed`. The failure is *cross-branch data loss with no error at
delete time* — the object is gone and only surfaces on the sibling's next read. This
is the specific hazard the spec's named mutation ("GC ignores branch references")
targets; `test_MUTATION_gc_ignoring_branches_deletes_live_sstable` asserts it as a
positive teeth test too.

`TODO(Alan)`: the interpretation — this is why a shared-storage brancher (Neon,
LakeFS) needs a *retention model*, not just a delete-when-obsolete sweeper. Tie to
ADR-0005 Decision 2 (Option A default vs a bounded retention horizon).

### F-A2-4 — PITR is a forward commit of an old manifest's content (history kept).

`restore(snapshot)` re-commits the target snapshot's live set with a bumped seq and
`parent_manifest_key = current head`, so seq stays monotonic and lineage is walkable
(`snapshots()`), rather than a destructive pointer rewind
(`test_pitr_reads_historical_value_after_restore`, green). **Known limit** (ADR-0005
Consequences): under the Option-A GC default, restore reaches a snapshot only while
its SSTables survive GC — deep PITR *past a compaction* needs a retention horizon.
`TODO(Alan)`: is a PITR horizon in scope for a later phase, and what window?

## Deferred to later phases (data not yet collected)

- `$/1M writes vs flush batch size` **hero curve** (Phase 3) — the README artifact.
- MinIO vs **real S3** commit-latency distribution (needs the $10 human run).

## Retrospective (write at the end of each phase)

`TODO(Alan): "if I redid this, I'd change ___". One entry per phase.`
