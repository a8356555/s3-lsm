# FINDINGS — s3-lsm

> **How to read this file:** each finding records the setup and the raw result.
> The interpretation paragraphs are design notes derived from the code, the tests and
> the measurements in this repo. Each one names the file it rests on.
>
> Findings 1–4 and 11–13 were measured on **local MinIO**. The crash scan (9–10) and the
> branching results (A2) use an in-memory model of S3. Nothing here was measured on
> real S3; see [Limitations](#limitations).

---

## Finding 1 — Conditional-write CAS actually works, and is version-gated

**Raw data** (docs/spike-conditional-writes.md, [`spike-raw-results.json`](spike-raw-results.json)):
- MinIO `RELEASE.2025-04-08T15-41-24Z`: all 7 CAS capability checks pass
  (If-None-Match fresh→200, existing→412; If-Match correct→200, stale→412;
  losing write did not mutate the object).
- botocore `1.35.99` exposes `IfNoneMatch`/`IfMatch` as native params.

**Interpretation:** The whole commit protocol rests on these two preconditions.
`put_if_absent` and `put_if_match` in `src/s3lsm/store.py` are the only way
`ManifestStore.commit` moves `CURRENT`. The result holds for the pinned pair: MinIO
`RELEASE.2025-04-08T15-41-24Z` (`docker/minio/Dockerfile`) and botocore 1.35.99
(`pyproject.toml`). It says nothing about other MinIO releases or about AWS S3,
which was not tested.

---

## Finding 2 — Latency profile of the primitives (1 KB object, loopback)

**Raw data** (1000 iters/op, ms):

| Op | p50 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| PUT (overwrite) | 10.72 | 13.70 | 25.17 | 36.57 | 68.57 |
| GET | 4.41 | 5.91 | 10.98 | 15.22 | 53.93 |
| CAS success (If-None-Match) | 9.70 | 13.45 | 26.24 | 99.82 | 123.74 |
| CAS conflict (→412) | 6.85 | 9.39 | 20.28 | 42.20 | 89.97 |

Observations: a successful CAS costs about the same as a plain PUT (9.70 vs
10.72 ms p50); a rejected CAS is cheaper than a successful one (6.85 ms p50); GET
takes 41–44% of the PUT time from p50 to p99.9.

**Interpretation:** A write that checks a precondition costs about the same as one
that does not, so on this setup the CAS adds no visible latency per request. What
sets the latency of an engine operation is the number of round trips. Without the
WAL, a flush is one SSTable PUT, a pointer GET, a manifest GET, a manifest PUT and
the pointer CAS (`Engine.flush`, `ManifestStore.commit`); the manifest GET is skipped
when this engine already holds the manifest the pointer names. The requests of a
`get` are counted in Finding 11. These numbers are for 1 KB objects on loopback; larger objects and real
network distance were not measured.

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

**Interpretation:** All writers share one pointer, so one CAS wins at a time and
the others must retry. 2.61× means 8 commits took about 21 CAS attempts; the other
13 were rejected. In the engine a lost attempt costs more than in the spike:
`ManifestStore.commit` re-reads the pointer and the manifest and writes a new
manifest object before every CAS (`src/s3lsm/manifest.py`), and the manifest of a
lost attempt stays in the bucket. The loop has a retry limit and waits between
attempts; the engine's own numbers with 8 writers are in Finding 12. This suits a few writers that commit once per flush, not once per write.
With more writers, the first change is a single committer or a batched commit in
front of the pointer (ADR-0002, reversal conditions), not a different protocol.
The spike document lists the cost at real-S3 round-trip times as an open risk, so
these numbers should not be carried over to S3.

---

## Finding 4 — Crash recovery: committed state is never corrupted by a mid-flush crash

**Raw data** (test_crash_recovery.py, real subprocess SIGKILL'd at the
after-sstable-put seam):
- child died by signal (`returncode == -SIGKILL`);
- the victim SSTable object is physically present in the bucket (crash happened
  after the PUT) but is **not** referenced by CURRENT (seq stays at the baseline);
- a fresh Engine reads the committed baseline; the un-committed batch is absent.

- with the default `durability="none"` (`src/s3lsm/config.py`), everything not yet
  committed is lost in a crash; `batched_wal` recovers batches already written to the
  log (Finding 7).

**Interpretation:** Visibility has one source. A reader starts at `CURRENT` and sees
only what that manifest lists (`ManifestStore.load_current`). An SSTable written
before the crash is in the bucket but in no manifest, so no read path reaches it.
Recovery therefore has no repair step: `Engine.open` reads the pointer and, with
the WAL on, replays the log. The costs: the orphan object is never deleted
(see Limitations), and with `durability="none"` the batch being flushed is gone.

---

## Phase 2 — mechanisms tested, not benchmarked

- **Finding 5 — read pruning.** A key inside an SSTable's range but absent from it is
  answered without scanning a block (`last_bloom_skipped`, `last_blocks_scanned == 0`),
  and a narrow scan opens only overlapping SSTables (`last_scan_sstables_opened`).
  Since the ranged reads of Finding 11, a skipped block is also a request that is not
  sent. The key-range check in the manifest avoids opening an SSTable at all.
- **Finding 6 — compaction.** Tiered and leveled strategies are both implemented and
  switchable. Each job reports `CompactionStats(inputs_read, entries_in, entries_out,
  tombstones_dropped)` (`src/s3lsm/compaction.py`).
- **Finding 7 — write-ahead log.** The batched WAL recovers the batch that is lost
  without it (`test_crash_recovery_wal.py`). A batch closes after `wal_batch_size`
  operations; there is no time limit. Replay also skips any WAL object at or below the
  manifest's `flushed_wal_seq`, so a stale object cannot bring back old data
  (`test_wal.py`). **Interpretation:** the default stays `durability="none"`, the
  Phase 1 behaviour (`src/s3lsm/config.py`); the cost of the WAL was not measured.
  With the WAL on and the default `wal_batch_size=1`, every `put` or `delete` is one
  extra PUT. A larger batch cuts requests, but up to `wal_batch_size − 1`
  operations wait in memory and are lost in a crash. The `flushed_wal_seq` check
  exists because `Engine.flush` commits the manifest first and deletes WAL objects
  second. A crash between the two steps leaves WAL objects whose data is already in
  a committed SSTable; replay skips them by sequence number instead of trusting
  that the deletion finished.
- **Finding 8 — delayed deletion.** Compaction inputs stay in the bucket until
  `collect_garbage` runs after a grace window, 1 hour by default (ADR-0003).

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

**Raw data** (`.venv/bin/python -m pytest tests/test_crash_property.py -q` → 20 passed):

| workload | steps | none: ops / crash-points / violations | wal: ops / crash-points / violations |
|---|---|---|---|
| put_only | 3 | 5 / 6 / 0 | 13 / 14 / 0 |
| delete_then_reput | 6 | 13 / 14 / 0 | 25 / 26 / 0 |
| interleaved_put_delete | 8 | 9 / 10 / 0 | 26 / 27 / 0 |
| overwrite_same_key | 7 | 21 / 22 / 0 | 33 / 34 / 0 |
| flushes_trigger_compaction | 10 | 31 / 32 / 0 | 46 / 47 / 0 |
| compact_then_gc | 8 | 28 / 29 / 0 | 40 / 41 / 0 |
| resurrection_bait | 12 | 35 / 36 / 0 | 53 / 54 / 0 |
| **named total** | | **149 crash points, 0 violations** | **243 crash points, 0 violations** |

Each count includes one run without a crash, so the 392 points are 378 crashes plus
14 runs without a crash. Re-counted on 2026-12-28. Before the manifest cache the total
was 434 crashes (commit `6f46930`, re-run the same day). It is lower because the engine
now does fewer storage operations, so there are fewer places to crash; the workloads
are the same. The scanned workloads do no `get` or `scan`, so ranged reads are not
part of this scan. They write nothing.

Plus hypothesis-generated `put/delete/flush/compact` mixes (40 examples, each
exhaustively crash-scanned) — 0 violations. The four invariants: ① committed data
present, ② uncommitted data invisible, ③ no tombstone resurrection, ④ manifest
self-consistent (CURRENT → manifest → every live SSTable resolves).

Scope limit: the scan runs on an in-memory model (`tests/crash/faulty_store.py`) with
one writer. It checks the order of operations in the protocol, not the durability of
real S3.

**Interpretation:** The earlier SIGKILL test crashes at one chosen point, after the
SSTable PUT. The scan removes the choice: it crashes before every storage operation
of each workload, so an ordering mistake cannot hide at a point nobody picked. Zero
violations over 378 crashes says the order of operations in flush, compaction, GC
and WAL retire keeps the four rules for these workloads with one writer. It says
nothing about concurrent writers, about workloads outside the 7 scripts and the 40
generated mixes, or about a real store: in the model an operation either happens
completely or not at all.

### Finding 10 — every invariant has a mutation that proves it is load-bearing

Each of the four invariants is backed by a mutation the scan **actually catches**
(so none is asserted-but-unproven). All mutations are test-side monkeypatches;
`src/` is untouched. Raw data from `scan_with_mutation` / `check_invariants`:

| invariant | mutation | result |
|---|---|---|
| **I1** committed data present | M1 reorder commit (below) | 16 × I1 `committed key … lost` |
| **I4** manifest self-consistent | M1 reorder commit (below) | 6 × I4 `CURRENT references missing manifest object …` |
| **I3** no tombstone resurrection | **M3** force `drop_tombstones=True` on every compaction | **5 × I3** `deleted key b'k' resurrected as live b'v2'` (crash points 31–35); un-mutated control 0 |
| **I2** uncommitted invisible | positive-assertion test (below) | I2 `uncommitted key b'ghost'=b'x' visible` |

- **M1 — reorder commit** (swap `CURRENT` to the new manifest **before** the
  manifest object is written), workload `flushes_trigger_compaction`
  (`total_ops=36`): **22 violations** = 6 × I4 + 16 × I1. Reverted → 0. A crash
  between the pointer swap and the object write leaves CURRENT dangling.
- **M3 — dropped-tombstone resurrection**, workload `resurrection_bait`
  (`total_ops=35`): dropping tombstones on a **partial** compaction deletes a
  tombstone while an older `k=v2` survives in a non-input L1 SSTable → `k`
  resurrects. The oracle knows `k` is committed-deleted, so it lands as **I3**
  (not I2/I1) — 5 crash points, clean single-invariant signature. Un-mutated → 0.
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

Three of the four invariants (I1, I3, I4) have a mutation on the crash path. I2 and
the CAS mutation (M0) cannot be reached by a single-threaded crash scan.

**Interpretation:** A scan that reports zero violations is only useful if it can
report one. Each rule was checked by breaking the code on purpose: reordering the
commit gives 22 violations and dropping tombstones early gives 5. M0 is the useful
miss. Removing the CAS changes nothing that a single-writer crash scan can see, so
this suite cannot guard the CAS. That property is covered by a separate test with
concurrent writers against MinIO (`tests/test_concurrent_commit.py`). The two test
types cover different failures, and neither replaces the other.

## A2 — Time-travel / branching: the immutable-manifest "free lunch" and its one bill

> Plan: `docs/phases/phase-a2-plan.md`; decisions: ADR-0005. All results below come
> from the in-memory S3 model (`tests/test_branching.py`). Branching has no MinIO test.

### F-A2-1 — A branch is one small PUT; isolation is *inherited*, not enforced.

`Engine.branch(name)` writes a single `CURRENT-<name>` pointer at the source
manifest key and copies **zero** SSTables/manifests. Two branches read identical
physical objects until one commits; a write CAS-swaps only that branch's pointer.
Branch isolation (`test_branch_isolation_writes_do_not_cross`, green) is therefore
a *consequence* of pointer independence + immutability — the write path gained
**0 lines** to make it hold. `main` keeps the pre-A2 `CURRENT` key verbatim, so the
A3 crash suite (20) and the full non-integration suite are byte-for-byte unaffected
(66 → 72 = the 6 new tests; `20 passed` crash suite unchanged).

**Interpretation:** A branch is cheap because of what was already true: manifests
and SSTables are never modified, so two pointers can safely name the same objects.
`create_branch_pointer` writes one small object, and `commit` only swaps the pointer
of its own branch (`EngineConfig.current_key`). The shared objects are also the
cost. GC has to look at every branch head (F-A2-2), and all branches share one WAL
prefix, so WAL together with branches is untested (see Limitations). A full copy
per branch would only be needed if branches had to be isolated at the storage
level.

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

**Interpretation:** The guard protects exactly one thing: the SSTables listed by the
current head of each branch (`Engine._referenced_sstable_keys`). Without it the
failure is silent at delete time and only shows when the other branch next reads.
Older snapshots are not protected. After compaction and GC, a snapshot whose
SSTables were deleted can no longer be read, and no setting keeps snapshots
restorable for a fixed time. This is the trade-off accepted in ADR-0005 Decision 2:
protecting all history would mean compaction inputs are never reclaimed.

### F-A2-4 — PITR is a forward commit of an old manifest's content (history kept).

`restore(snapshot)` re-commits the target snapshot's live set with a bumped seq and
`parent_manifest_key = current head`, so seq stays monotonic and lineage is walkable
(`snapshots()`), rather than a destructive pointer rewind
(`test_pitr_reads_historical_value_after_restore`, green). **Known limit** (ADR-0005
Consequences): under the Option-A GC default, a snapshot can be read only while
its SSTables survive GC. There is no retention horizon (a setting that keeps old
snapshots restorable for a fixed time).

Before 2026-12-27 neither `restore` nor `branch(from_snapshot=…)` checked that the
target's SSTables still existed: a restore to a snapshot swept by GC committed
without error and the next read raised `NotFound`. Both now list the SSTable prefix
before writing anything and raise `SnapshotUnavailable`, which names the snapshot
and every missing SSTable (`ManifestStore.load_snapshot`, `src/s3lsm/manifest.py`).
On the in-memory store the two new tests failed before the check
(`DID NOT RAISE`, 2 failed / 7 passed in `tests/test_branching.py`) and pass with it
(9 passed); they also assert that a refused call leaves every object in the store
byte for byte unchanged and the current data readable. Not run against MinIO.

Cost, counted on the in-memory store: one extra LIST per call. `restore` went from
5 to 6 store calls, `branch(from_snapshot=…)` from 3 to 4. With the manifest cache
(Finding 11), `restore` is back to 5 calls when the engine already holds the current
manifest, and 6 when it does not. The LIST covers every
object under the SSTable prefix, including obsolete and orphaned ones, so it grows
with the bucket and not with the snapshot; its latency was not measured.

**Still open:** the check and the commit are two separate steps. A
`collect_garbage` in another process can delete an SSTable after the check passed
and before the restored head is visible to it, and the restore then commits a
manifest that names a deleted object. This window is not closed and no test covers
it. Closing it needs GC and restore to coordinate (for example a retention horizon,
or GC re-reading branch heads right before each delete), which is not built.

## Engine measurements (2026-12-28)

> Setup: `benchmarks/engine_bench.py` on local MinIO. "Before" is commit `6f46930`,
> "after" is `0e4963e`. Both read the same objects, written by the "before" version, so
> the on-disk format did not change. Requests and bytes are counted in botocore's
> hooks, outside the engine; bytes are object bytes in GET responses. Raw output:
> [`engine-benchmark.json`](engine-benchmark.json).
>
> **Latency here is noisy.** The machine is shared (12 CPUs, 1-minute load 12.6 at the
> start and 15.2 at the end). Trust the request and byte counts first; they were
> identical in all 6 runs.

### Finding 11 — ranged reads cut the bytes of a cold get, not the requests

What changed: a `get` reads the end of an SSTable (index, bloom filter, footer), keeps
the index and bloom filter in a cache limited to 8 MiB, and then reads one block. The
manifest body is reused while the pointer names the same manifest. The pointer is
still read on every call.

Data: 60,000 keys, 16-byte keys, 100-byte values. "8 SSTables" have overlapping ranges
(0.96 MB each); "1 SSTable" is the same data compacted (7.7 MB). Cold = a new engine
for each get (20 gets). Warm = one engine that has opened every SSTable (200 gets). A
miss is an absent key inside the key range. Latency is the median of 6 run medians,
with the lowest and highest run.

| Data | Get | Requests per get | Bytes per get | p50 before, ms (noisy) | p50 after, ms (noisy) |
|---|---|---|---|---|---|
| 8 SSTables | cold hit | 7.05 → 8.05 | 4,851,844 → 172,387 | 37.8 (18.7–115.0) | 34.8 (16.6–40.9) |
| 8 SSTables | cold miss | 10.00 → 10.20 | 7,684,464 → 265,753 | 58.1 (27.4–165.4) | 45.0 (22.5–62.0) |
| 8 SSTables | warm hit | 2.00 → 2.02 | 2,784 → 4,349 | 5.5 (2.7–15.5) | 4.9 (2.8–7.7) |
| 8 SSTables | warm miss | 2.00 → 1.05 | 2,784 → 348 | 5.7 (2.7–7.3) | 2.0 (1.2–3.0) |
| 1 SSTable | cold hit | 3.00 → 5.00 | 7,682,877 → 187,002 | 28.6 (16.3–34.9) | 19.8 (10.7–27.3) |
| 1 SSTable | cold miss | 3.00 → 4.00 | 7,682,877 → 182,877 | 28.0 (14.4–39.1) | 17.6 (9.0–22.8) |
| 1 SSTable | warm hit | 2.00 → 2.00 | 1,805 → 4,244 | 5.7 (2.8–7.0) | 5.6 (2.8–7.3) |
| 1 SSTable | warm miss | 2.00 → 1.00 | 1,805 → 140 | 5.4 (2.6–7.0) | 2.3 (1.2–3.0) |

Total traffic of the first n gets (all hits, random keys) of one new engine:

| Data | n | Requests | Bytes |
|---|---|---|---|
| 8 SSTables | 1 | 4 → 5 | 1,923,204 → 72,445 |
| 8 SSTables | 100 | 208 → 213 | 7,960,080 → 705,907 |
| 8 SSTables | 1000 | 2,008 → 2,040 | 10,465,680 → 4,620,682 |
| 1 SSTable | 1 | 3 → 5 | 7,682,877 → 187,002 |
| 1 SSTable | 100 | 201 → 203 | 7,861,572 → 607,158 |
| 1 SSTable | 1000 | 2,001 → 2,003 | 9,486,072 → 4,426,758 |

SSTable bytes kept in memory after the warm gets (encoded size): 7.68 MB → 0.18 MB in
both layouts. Before, this had no limit.

**Interpretation:**

- **Better:** cold gets read 28–42 times fewer bytes, a warm miss needs one request
  instead of two, and memory use has a limit.
- **Not better:** a cold get needs the same number of requests or more, because the
  metadata and the block are now separate requests. When the metadata is larger than
  the 32 KiB first read (the 7.7 MB SSTable has 181 KB of it), one more is needed.
- **Worse:** a warm hit reads more bytes than before (about 4.3 KB against 1.8–2.8 KB).
  Before, the whole SSTable was already in memory and only the manifest was read again.
  Now the manifest is reused but the block is fetched every time, because blocks are
  not cached. Warm-hit latency shows no clear change (an earlier set of 5 runs, with
  "after" always second, had it slower on 8 SSTables: 3.6 → 6.7 ms). For a small data set that fits in
  memory and is read many times, the old behaviour costs fewer bytes in the long run.
- Repeated scans pay the same price: a scan now fetches its blocks again each time,
  with one request per SSTable. Scans were not benchmarked.

### Finding 12 — commit retry with a limit and random waits

What changed: `ManifestStore.commit` stops after 10 lost swaps with
`CommitRetriesExhausted`, and waits a random time (up to 50 ms, doubling, at most 2 s)
before each retry. After a failed flush, committed data stays readable and the batch
stays in the MemTable and in the WAL (`tests/test_commit_retry.py`).

8 writers flush at the same moment, one commit each, 20 rounds per run, 6 runs. These
numbers depend on timing, so they are noisy. Ranges are over the 6 runs.

| | Before | After |
|---|---|---|
| Attempts per commit | 2.96–3.50 | 2.36–2.63 |
| Time for all 8 to commit, median round | 257–397 ms | 291–452 ms |
| Time for all 8 to commit, slowest round | 407–469 ms | 604–985 ms |
| Commits that gave up | 0 of 960 (no limit existed) | 0 of 960 |

**Interpretation:** the waits remove about a quarter of the attempts, and each attempt
saved is one manifest object less left in the bucket. They do **not** make the group
faster: the median round is about the same and the slowest round is slower, because a
writer can wait while the pointer is free. The limit of 10 was enough for 8 writers
here; more writers were not tested. The numbers include the manifest cache.

### Finding 13 — tiered compaction writes less, leveled reads less on a cold miss

60 flushes of 2,000 random overwrites over 20,000 keys (100-byte values), compacting
after each flush until nothing is due, default settings, 3 seeds. Write amplification =
SSTable bytes written ÷ SSTable bytes flushed. Gets run after every flush: 10 hits and
10 misses with one long-lived reader (warm), one of each with a new engine (cold).

| | Tiered | Leveled |
|---|---|---|
| Write amplification | 2.28–2.29 | 3.27 |
| Compactions / SSTables read by them | 18 / 72 | 15 / 74 |
| Live SSTables, mean / max | 4.40 / 8 | 2.45 / 4 |
| Requests per warm hit / miss | 2.22–2.23 / 1.03–1.04 | 2.23–2.24 / 1.02 |
| Requests per cold hit | 5.93–6.43 | 5.82–5.98 |
| Requests per cold miss | 7.85–7.90 | 5.33–5.37 |
| Bytes per cold miss | 173,057–173,587 | 105,328–105,572 |

**Interpretation:** with the metadata cached, the strategy hardly changes the requests
of a get, because the bloom filter rules out most SSTables without a request. The
difference shows when a reader starts with an empty cache. This is about the simplified
strategies in this repo: leveled merges level 0 into a single level-1 file and rewrites
that whole file each time, so its write amplification grows with the data size. One data
size and one workload were measured. Warm gets are above 2 and 1 requests because the
reader loads the new manifest and new SSTable metadata after each flush.

## Limitations

What was **not** done, in one place:

- **No real-S3 run.** All latencies are from MinIO on the same machine. MinIO and AWS
  S3 were not compared.
- **No cost figures.** The planned curve of cost per million writes against flush
  batch size was not measured.
- **Engine benchmarks are small and local.** One key and value size, up to 7.7 MB of
  data, on a shared machine (Findings 11–13). Not measured: range scans, the cost of
  the WAL, storage held by the GC grace window, and a comparison with the earlier
  local-disk LSM tree.
- **WAL mode assumes one writer per prefix.** `flush` deletes every WAL object under
  the prefix (`retire_all`, `src/s3lsm/wal.py`), and branches share that prefix. WAL
  together with branches or restore is not tested.
- **Two compactions at the same time can bring back a deleted key.** If another
  process deletes a key and finishes a full compaction (which drops the delete marker)
  while this one is still merging an older version of that key, this one's commit adds
  the old value again. `Manifest.with_compaction` does not check on a retry that its
  inputs are still live. Reproduced by hand on the in-memory store on 2026-12-28, at
  `6f46930` and now. Not fixed; run compaction from one process only.
- **Orphans are not cleaned up.** GC deletes only the compaction inputs listed as
  obsolete. Objects left by a crash or a lost commit race stay in the bucket. A flush
  that gives up also leaves its SSTable, and the next flush writes a new one.
- **GC is manual.** Nothing in `src/` calls `collect_garbage`; the caller has to.
- **A `put` can raise when an automatic flush gives up.** The value is already in the
  MemTable (and in the WAL, if it is on), so it is not lost, but the MemTable keeps
  growing until a flush succeeds.
- **No block cache.** Every hit that is not in the MemTable fetches its block again,
  so a warm hit reads more bytes than before ranged reads (Finding 11).
- **The pointer is read on every `get` and `scan`.** This is on purpose, so that
  readers see new commits. It costs one request each time.
- **Compaction still downloads whole SSTables.** It needs every entry.
- **Restore checks its target, but not atomically.** `restore` and
  `branch(from_snapshot=…)` refuse a snapshot whose SSTables are gone, but a GC
  running at the same moment can still delete one between the check and the commit.
  Snapshots older than a branch head are still not protected from GC. See F-A2-4.

Open work is listed in [roadmap.md](roadmap.md).
