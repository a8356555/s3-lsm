# FINDINGS — s3-lsm

> **How to read this file:** each finding records the setup and the raw result.
> The interpretation paragraphs are design notes derived from the code, the tests and
> the measurements in this repo. Each one names the file it rests on.
>
> Findings 1–4 and 11–13 were measured on **local MinIO**. The crash scan (9–10), the
> branching results (A2) and Findings 14–24 use an in-memory model of S3; one cell of
> Finding 16 was repeated on MinIO. Nothing here was measured on real S3; see
> [Limitations](#limitations).

## Index

Numbers follow the order in which the work was done. Findings 5 to 8 are short entries in
one list, and the branching results have their own numbers, F-A2-1 to F-A2-4.

| Finding | Subject | Ran on |
|---|---|---|
| 1–4 | [Conditional writes, latency, 8 writers, crash during a flush](#finding-1--conditional-write-cas-actually-works-and-is-version-gated) | MinIO |
| 5–8 | [Read pruning, compaction, log, delayed deletion](#phase-2--mechanisms-tested-not-benchmarked) | tests |
| 9, 10 | [Crash scan, and proof that it can fail](#phase-a3--crash-consistency-proven-at-every-io-op-boundary) | model |
| F-A2-1 to F-A2-4 | [Branches and restore](#a2--time-travel--branching-the-immutable-manifest-free-lunch-and-its-one-bill) | model |
| 11–13 | [Range requests, commit retry, tiered against leveled](#engine-measurements-2026-12-28) | MinIO |
| 14 | [Lost updates](#finding-14--two-writers-lose-half-their-updates-unless-flush-checks-the-version) | model |
| 15 | [Damaged bytes](#finding-15--a-damaged-byte-is-now-an-error-before-64-of-them-were-silent) | model |
| 16 | [Log batch size](#finding-16--a-larger-log-batch-saves-requests-not-bytes-and-loses-up-to-batch--1-writes) | model |
| 17 | [Cost of deletes](#finding-17--deleting-90-of-a-range-makes-its-scan-and-the-bucket-larger-first) | model |
| 18 | [Five bugs the first crash scan did not cover](#finding-18--five-bugs-that-the-378-crash-scan-did-not-cover-and-why) | model |
| 19 | [Leveled compaction returned old values](#finding-19--leveled-compaction-returned-old-values-and-the-crash-scan-reported-0-violations) | model |
| 20 | [Small files](#finding-20--a-flush-every-10-rows-writes-100-times-more-manifest-bytes-than-data) | model |
| 21 | [Key order](#finding-21--a-key-order-helps-only-the-question-it-starts-with) | model |
| 22 | [Newer file formats](#finding-22--a-manifest-from-a-newer-format-was-read-and-rewritten) | model |
| 23 | [Number of files](#finding-23--too-few-files-make-a-small-change-expensive-too-many-make-the-file-list-expensive) | model |
| 24 | [Transactions](#finding-24--a-transaction-keeps-the-sum-right-and-writers-on-separate-keys-still-reject-each-other) | model |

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
  second (since 2026-12-29 it clears the MemTable in between, Finding 18). A crash
  between the two steps leaves WAL objects whose data is already in a committed
  SSTable; replay skips them by sequence number instead of trusting that the
  deletion finished. What each batch size costs and loses is in Finding 16.
- **Finding 8 — delayed deletion.** Compaction inputs stay in the bucket until
  `collect_garbage` runs after a grace window, 1 hour by default (ADR-0003). The
  storage this holds is measured in Finding 17.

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

**This scan reported 0 violations while leveled compaction returned old values**
(Finding 19). It ran only the tiered strategy, never put a file below level 1, and never
asked the engine to read. All three are now covered; see "Third addition" below.

**Raw data** (`.venv/bin/python -m pytest tests/test_crash_property.py -q` → 80 passed;
counts re-measured on 2026-12-29):

| workload | steps | none: ops / crash-points / violations | wal: ops / crash-points / violations |
|---|---|---|---|
| put_only | 3 | 5 / 6 / 0 | 13 / 14 / 0 |
| delete_then_reput | 6 | 13 / 14 / 0 | 25 / 26 / 0 |
| interleaved_put_delete | 8 | 9 / 10 / 0 | 26 / 27 / 0 |
| overwrite_same_key | 7 | 21 / 22 / 0 | 33 / 34 / 0 |
| flushes_trigger_compaction | 10 | 31 / 32 / 0 | 46 / 47 / 0 |
| compact_then_gc | 8 | 28 / 29 / 0 | 40 / 41 / 0 |
| resurrection_bait | 12 | 35 / 36 / 0 | 53 / 54 / 0 |
| restore_after_flush (new) | 9 | 19 / 20 / 0 | 33 / 34 / 0 |
| restore_after_compaction (new) | 12 | 39 / 40 / 0 | 54 / 55 / 0 |
| restore_last (new) | 6 | 15 / 16 / 0 | 24 / 25 / 0 |
| **named total** | | **225 crash points, 0 violations** | **357 crash points, 0 violations** |

Each count includes one run without a crash, so the 582 points are 562 crashes plus
20 runs without a crash. The first seven workloads are unchanged and still give 378
crashes; the three workloads that restore add 184. The scanned workloads do no `get`
or `scan`, so ranged reads are not part of this scan.

**Second fault mode, added 2026-12-29: the reply is lost.** In the crash mode an
operation either does not happen or the process is gone. In the new mode the operation
takes effect in the store, the caller gets an error, and the engine object lives on.
Before the caller retries the step, a second engine commits a newer value for every
key the first one has pending. The workload then runs to its end, and the final store
must equal an independent model. The model reads one fact from the store's operation
log: whether a flush's pointer swap completed before the reply was lost. If it did,
the other writer's values are newer and must survive the retry.

| | none | wal | total |
|---|---|---|---|
| Lost replies, one per run, at every storage operation of the 10 workloads | 215 | 347 | 562 |
| Violations | 0 | 0 | 0 |

Plus generated mixes of `put/delete/flush/compact/snap/restore`: 40 examples in the
crash mode and 25 examples in the lost-reply mode with and without the WAL — 0
violations. The invariants: ① committed data present, ② uncommitted data invisible,
③ no tombstone resurrection, ④ manifest self-consistent (CURRENT → manifest → every
live SSTable resolves), and two added on 2026-12-29: ⑤ every SSTable that an earlier
manifest of the branch listed as live is now live, on the obsolete list, or deleted,
and no live SSTable is on the obsolete list; ⑥ `flushed_wal_seq` never decreases from
a manifest to its child. With the WAL on, the checker also replays the log by hand
before it compares, so a WAL object that should have been skipped shows up as a wrong
value.

**Third addition, 2026-12-29: a leveled workload that reaches level 2.** 6 flushes and 9
`compact` steps with `leveled_l0_max=1` and `leveled_fanout=2` (`LEVELED_WORKLOAD` in
`tests/crash/workloads.py`).

| | none | wal | total | Violations |
|---|---|---|---|---|
| Crashes, one before every storage operation | 101 | 134 | 235 | 0 |
| Lost replies, one at every storage operation | 101 | 134 | 235 | 0 |

With the 10 workloads above that is 797 crashes and 797 lost replies. A seventh rule was
added with this workload: ⑦ a `scan` and a `get` by the engine itself return what the model says. The
other six read the store without the engine, so a wrong read could not break them. Rule ⑦
runs on the leveled workload in all four modes, and on the 10 tiered workloads without
the WAL. The addition takes about 3 seconds of test time.

**Fourth addition, 2026-12-30: the same leveled workload with split output** (Finding 23).
`compaction_target_file_bytes=24`, so 4 of its 9 compactions write two files. All seven
rules, both strategies of the log.

| | none | wal | total | Violations |
|---|---|---|---|---|
| Crashes, one before every storage operation | 109 | 142 | 251 | 0 |
| Lost replies, one at every storage operation | 109 | 142 | 251 | 0 |

With it the total was 1,048 crashes and 1,048 lost replies over 12 workloads.

**Fifth addition, 2026-12-30: a workload with transactions** (Finding 24). 4 transfers between
two accounts, two of them right after writes that were still in the MemTable, with a
compaction, a delete and a GC in between. All seven rules, with and without the log. After a
lost reply the caller first runs the transfer again at once, which must be refused if the
outcome is unknown, and then follows the error message. Meanwhile the other writer changes
both accounts. A transfer that is applied twice gives other balances than the model.

| | none | wal | total | Violations |
|---|---|---|---|---|
| Crashes, one before every storage operation | 67 | 87 | 154 | 0 |
| Lost replies, one at every storage operation | 67 | 87 | 154 | 0 |

The total is now **1,202 crashes and 1,202 lost replies** over 13 workloads: 12 scripts, of
which the leveled one runs twice, with one output file per compaction and with several.

Scope limit: the scan runs on an in-memory model (`tests/crash/faulty_store.py`). It
has one writer, plus one scripted second writer in the lost-reply mode. It checks the
order of operations in the protocol, not the durability of real S3.

**Interpretation:** The earlier SIGKILL test crashes at one chosen point, after the
SSTable PUT. The scan removes the choice: it crashes before every storage operation
of each workload, so an ordering mistake cannot hide at a point nobody picked. Zero
violations says the order of operations in flush, compaction, GC, restore and WAL
retire keeps the rules for these workloads and these two fault types. It says
nothing about workloads outside the 12 scripts and the generated mixes, about more
than one branch, about damaged bytes, or about a real store.

The first version of this finding (378 crashes, 7 workloads, 4 rules) reported 0
violations while the code had the bugs listed in Finding 18. It was not wrong; it did
not look where they were. Finding 18 says which gap hid which bug.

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

The checks added on 2026-12-29 each have a mutation that puts the old code back
(`tests/crash/workloads.py`, seven tests in `tests/test_crash_property.py`):

| mutation (old behaviour) | scan | result |
|---|---|---|
| **M4** restore copies the target's obsolete list | crash, `restore_after_flush` | 5 of 20 runs: I5 `was live, is in no list now, and still exists` |
| **M5** restore copies the target's `flushed_wal_seq` | crash with WAL, `restore_after_flush` | 8 of 34 runs: I6 `flushed_wal_seq went back from 2 to 0` |
| M5 again | lost reply with WAL, `restore_last` | 24 of 24 runs: I6; 1 run also I1, the undone value `new` replayed from the log |
| **M6** restore leaves live files on the obsolete list | crash, `restore_after_compaction` | 14 of 40 runs: I5 `live SSTable … is on the obsolete list` |
| **M7** a retry never asks whether the first swap took effect | lost reply, `overwrite_same_key` | 1 of 21 runs (1 of 33 with WAL): I1 `want b'newer, from the other writer' got b'3'` |
| **M8** flush deletes the log before it clears the MemTable | lost reply with WAL, `overwrite_same_key` | 2 of 33 runs: I1, same message |
| **M9** files are ordered by `created_seq` only (Finding 19) | crash, leveled workload | 37 of 102 runs: I7 `scan of b't': want b'new' got b'old'`; in 20 of them also I1 and I3 |
| **M10** a compaction commits its output files one after the other (Finding 23; this was never the engine's behaviour) | crash, leveled workload with split output | 12 of 122 runs: I1 `committed key b'u' lost/wrong: want b'old' got None` |

M7 fires in 1 run of 21 because the workload has three flushes of the same key: after
the first two, a later flush by the same engine overwrites the other writer's value,
which is allowed (the last commit wins). Only the last flush leaves the damage visible.
M6 does not lead to a deleted live file: GC skips every file that a branch head lists
as live, so rule ⑤ is a second line of defence there.

As a cross-check, the whole extended suite was run once against `src/` of commit
`0380162`, the code before the fixes: 552 crashes gave 78 violations (all I5 and I6,
all in the three restore workloads) and 552 lost replies gave 551 violations (I1, I5,
I6). The seven original workloads gave 0 violations in the crash mode and 72 in the
lost-reply mode.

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
> before range requests. Requests and bytes are counted in botocore's
> hooks, outside the engine; bytes are object bytes in GET responses.
>
> **Counts and latency come from different runs.**
> - Requests, bytes, write amplification and file counts were measured again on 2026-12-29
>   at commit `357d7ac`, with the checksum format, on MinIO
>   ([`engine-counts.json`](engine-counts.json), `engine_bench.py --counts-only`). Each
>   version read files that it wrote itself, because the current reader rejects the old
>   format. All request counts are the same as on 2026-12-28. Bytes
>   changed by at most 77 per get, from checksums and from longer object names in this run.
> - Latency and everything in Finding 12 are from 2026-12-28, "after" at commit `0e4963e`,
>   before checksums ([`engine-benchmark.json`](engine-benchmark.json)). A new full run on
>   2026-12-29 was stopped by the machine, which had run out of memory.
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
| 8 SSTables | cold hit | 7.05 → 8.05 | 4,851,914 → 172,451 | 37.8 (18.7–115.0) | 34.8 (16.6–40.9) |
| 8 SSTables | cold miss | 10.00 → 10.20 | 7,684,534 → 265,814 | 58.1 (27.4–165.4) | 45.0 (22.5–62.0) |
| 8 SSTables | warm hit | 2.00 → 2.02 | 2,854 → 4,359 | 5.5 (2.7–15.5) | 4.9 (2.8–7.7) |
| 8 SSTables | warm miss | 2.00 → 1.05 | 2,854 → 354 | 5.7 (2.7–7.3) | 2.0 (1.2–3.0) |
| 1 SSTable | cold hit | 3.00 → 5.00 | 7,682,954 → 187,076 | 28.6 (16.3–34.9) | 19.8 (10.7–27.3) |
| 1 SSTable | cold miss | 3.00 → 4.00 | 7,682,954 → 182,947 | 28.0 (14.4–39.1) | 17.6 (9.0–22.8) |
| 1 SSTable | warm hit | 2.00 → 2.00 | 1,882 → 4,254 | 5.7 (2.8–7.0) | 5.6 (2.8–7.3) |
| 1 SSTable | warm miss | 2.00 → 1.00 | 1,882 → 146 | 5.4 (2.6–7.0) | 2.3 (1.2–3.0) |

Total traffic of the first n gets (all hits, random keys) of one new engine:

| Data | n | Requests | Bytes |
|---|---|---|---|
| 8 SSTables | 1 | 4 → 5 | 1,923,274 → 72,509 |
| 8 SSTables | 100 | 208 → 213 | 7,967,080 → 706,977 |
| 8 SSTables | 1000 | 2,008 → 2,040 | 10,535,680 → 4,630,860 |
| 1 SSTable | 1 | 3 → 5 | 7,682,954 → 187,076 |
| 1 SSTable | 100 | 201 → 203 | 7,869,272 → 608,222 |
| 1 SSTable | 1000 | 2,001 → 2,003 | 9,563,072 → 4,436,822 |

SSTable bytes kept in memory after the warm gets (encoded size): 7.68 MB → 0.18 MB in
both layouts. Before, this had no limit.

**Interpretation:**

- **Better:** cold gets read 28–42 times fewer bytes, a warm miss needs one request
  instead of two, and memory use has a limit.
- **Not better:** a cold get needs the same number of requests or more, because the
  metadata and the block are now separate requests. When the metadata is larger than
  the 32 KiB first read (the 7.7 MB SSTable has 181 KB of it), one more is needed.
- **Worse:** a warm hit reads more bytes than before (about 4.3 KB against 1.9–2.9 KB).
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
| Bytes per cold miss | 173,064–173,594 | 105,331–105,576 |

**Interpretation:** with the metadata cached, the strategy hardly changes the requests
of a get, because the bloom filter rules out most SSTables without a request. The
difference shows when a reader starts with an empty cache. This is about the simplified
strategies in this repo: leveled merges level 0 into a single level-1 file and rewrites
that whole file each time, so its write amplification grows with the data size. The
leveled runs measured here and in Finding 17 never put a file below level 1, so they say
nothing about deeper levels and did not show the bug of Finding 19. One data
size and one workload were measured. Warm gets are above 2 and 1 requests because the
reader loads the new manifest and new SSTable metadata after each flush.

## Correctness fixes and experiments (2026-12-29)

> Setup: `benchmarks/experiments.py`, raw output in [`experiments.json`](experiments.json).
> Everything is counted at the store interface of the in-memory model of S3
> (`tests/crash/faulty_store.py`): requests, objects and bytes. No latency. A second
> run gives the same numbers. The key facts are asserted at a smaller size in
> `tests/test_experiments.py`. Nothing in Findings 14, 15, 17 and 18 ran on MinIO.

### Finding 14 — two writers lose half their updates unless flush checks the version

A lost update is this: A and B both read a value, both add 1, both write. One of the
two additions is gone. Setup: two engines on one branch. In each of 100 rounds both
read, both add 1, A flushes, then B flushes. 200 increments in total.

`flush(expected_seq=n)` is the optional version check: commit only if the branch is
still at manifest sequence number `n`, the one the caller saw when it read. Otherwise
the batch is dropped and `VersionConflict` is raised; the caller reads again and
retries.

| | Counters at the end | Rejected flushes | Store requests | SSTables left as orphans |
|---|---|---|---|---|
| Same counter, no check | 100 | 0 | 1,806 | 0 |
| Same counter, with check | 200 | 100 | 2,406 | 100 |
| Two unrelated counters, no check | 100 and 100 | 0 | 1,809 | 0 |
| Two unrelated counters, with check | 100 and 100 | 100 | 2,309 | 100 |

**Interpretation:**

- Without the check, both flushes commit and the pointer swap never fails for long, but
  100 of 200 increments are gone. The commit protocol keeps both writers' SSTables; it
  does not look at what they contain. For the same key the last commit wins.
- With the check, all 200 increments survive. In this schedule B is rejected once in
  every round, so half of the first attempts fail and the run needs 33% more store
  requests (2,406 against 1,806).
- The check is per branch, not per key. Two writers on unrelated keys lose nothing
  without it (100 and 100), and with it B is still rejected 100 times in 200 flushes.
  That is the price: one writer at a time per branch, whatever the keys.
- The same rule brings a deleted key back. Writer A puts a value in memory and pauses,
  writer B deletes the key and compacts, then A wakes up and flushes: the key has A's old
  value again, because A's flush is the last commit (run once on the in-memory store).
- Each rejected flush has already written its SSTable. 100 rejections left 100 orphan
  SSTables, and nothing deletes orphans (Limitations).
- Only this one schedule was run. With more writers or other timing the numbers differ.

### Finding 15 — a damaged byte is now an error; before, 64% of them were silent

Setup: one SSTable with 40 keys in 7 blocks (1,224 bytes before, 1,256 after). Each
byte is damaged in turn. A new engine then gets all 40 keys, gets 39 absent keys inside
the key range, and scans everything. Each damaged byte counts once, by the worst thing
seen: a wrong value, then a stored key reported absent ("wrong None"), then an
exception, then nothing ("harmless"). "Before" is `src/` at commit `0380162`, run in its
own process from `git archive`.

| Damage | Version | Bytes tried | Wrong value | Wrong None | Error, not `CorruptSSTable` | `CorruptSSTable` | Harmless |
|---|---|---|---|---|---|---|---|
| All 8 bits of the byte flipped | before | 1,224 | 707 | 80 | 202 | 134 | 101 |
| All 8 bits of the byte flipped | after | 1,256 | 0 | 0 | 0 | 1,256 | 0 |
| Lowest bit flipped | before | 1,224 | 721 | 127 | 168 | 122 | 86 |
| Lowest bit flipped | after | 1,256 | 0 | 0 | 0 | 1,256 | 0 |

Before, by part of the file (all 8 bits flipped): blocks 701 wrong values of 880 bytes;
bloom filter 48 wrong None of 48 bytes; index 34 silent wrong answers of 252 bytes;
footer 4 wrong None of 44 bytes.

What changed: every block ends with a CRC32 (a 4-byte checksum of the block), and the
footer holds one CRC32 over the index, the bloom filter and the footer fields. A read
that finds a mismatch raises `CorruptSSTable`. The format name changed from `S3L2` to
`S3L3`. An `S3L2` object is rejected with a message that names the format; there is no
second reader, so data written before this change has to be written again.

Cost in bytes: 4 per block and 4 per file. The 40-key file grew by 32 bytes (2.6%). A
flush at default settings (8,000 entries of 116 bytes, 243 blocks) grew from 1,024,210
to 1,025,186 bytes (0.095%).

**Interpretation:**

- Before, 787 of 1,224 flipped bytes (64%) gave a wrong answer with no error, and 202
  more raised an exception that was not `CorruptSSTable`.
- After, none of the 1,256 is silent. The cost is that none is harmless either: 101
  flips that changed nothing visible before now make at least one read fail.
- A damaged block fails only the reads that touch it. A damaged index, bloom filter or
  footer fails every read of that file.
- Detection is all there is. Nothing repairs or skips a damaged file. Compaction reads
  its inputs through the same reader, so it should fail on one too; that was not tested.
- Manifests, branch pointers and WAL objects are JSON without a checksum. Damage there
  was not tested.
- A CRC32 catches accidents, not an attacker who can rewrite the checksum too.

### Finding 16 — a larger log batch saves requests, not bytes, and loses up to batch − 1 writes

The write-ahead log (WAL) saves each write to object storage before it is flushed, so
that a crash does not lose it. `wal_batch_size` is how many writes go into one WAL
object. Setup: 1,000 puts of distinct 16-byte keys with 100-byte values, no flush. Then
the same run again with a crash before every storage operation, and once right after
the last put. After each crash a new engine opens. A write counts as lost if its `put`
had returned and its value is not there.

| `wal_batch_size` | WAL objects | WAL PUTs per million writes | WAL bytes | Storage requests | Crashes tried | Most acknowledged writes lost |
|---|---|---|---|---|---|---|
| WAL off | 0 | 0 | 0 | 1 | 2 | 1,000 |
| 1 | 1,000 | 1,000,000 | 258,000 | 1,004 | 1,005 | 0 |
| 10 | 100 | 100,000 | 249,900 | 104 | 105 | 9 |
| 100 | 10 | 10,000 | 249,090 | 14 | 15 | 99 |
| 1,000 | 1 | 1,000 | 249,009 | 5 | 6 | 999 |

The keys and values themselves are 116,000 bytes. The PUTs per million writes are scaled
up from this run of 1,000 writes; a million writes were not run. They leave out the
requests of a flush and the cleanup after it, which sends one LIST and one DELETE per WAL
object.

Cross-check on MinIO (2026-12-29), batch size 10, counted in botocore's `before-send`
hook: 100 PUTs of WAL objects with 249,900 bytes in total, and no other request during
the 1,000 puts. Both counts equal the in-memory row. The other rows and the crash
column were not repeated on MinIO.

**Interpretation:**

- The worst case is exactly one unwritten batch: `wal_batch_size − 1` writes whose
  `put` returned. There is no time limit on a batch, so those writes can wait forever.
- A batch 1,000 times larger cuts requests from 1,000 to 1 but bytes by 3.5%. The WAL
  stores keys and values as hexadecimal text in JSON, so it is 2.1 to 2.2 times the
  size of the data at every batch size.
- With batch size 1 no acknowledged write was lost at any of 1,005 crash points, and
  every put costs one request.
- In money, for a million writes: $5.00 at batch size 1, $0.50 at 10, $0.05 at 100 and
  $0.005 at 1,000. This is the PUT count times $0.005 per 1,000 PUTs, the list price of S3
  Standard in us-east-1. It is a calculation, not a bill. The price comes from two
  third-party pages that agree
  ([CloudZero, 2026-07-30](https://www.cloudzero.com/blog/s3-pricing),
  [DevZero, 2026-12-14](https://www.devzero.io/blog/aws-s3-pricing)); the PUT price did not
  load on the AWS pricing page when it was read on 2026-12-29.
- Latency was not measured. How many writes may be lost is a decision, not a measurement.

### Finding 17 — deleting 90% of a range makes its scan and the bucket larger first

A delete writes a tombstone, a marker that says "this key is gone". The old value stays
in its SSTable until a compaction that includes every file drops both. Setup: 20,000
keys (16-byte keys, 100-byte values) loaded in random order, a flush every 2,000 puts,
compacting after each flush until nothing is due, default settings. Then 4,500 of the
5,000 keys in the second quarter of the key space are deleted (3 flushes, no
compaction). A new engine scans that quarter at each stage. "Bucket ÷ live" is all
bytes in the bucket divided by the key and value bytes a full scan returns.

Tiered compaction:

| Stage | Scan rows | Scan requests | Scan bytes | Live SSTables | Tombstones in them | Bucket bytes | Bucket ÷ live |
|---|---|---|---|---|---|---|---|
| Loaded | 5,000 | 10 | 769,343 | 4 | 0 | 4,631,342 | 2.00 |
| After the deletes | 500 | 16 | 961,739 | 7 | 4,500 | 4,759,894 | 2.65 |
| After normal compaction (1 ran) | 500 | 8 | 728,142 | 3 | 4,500 | 5,274,755 | 2.93 |
| After a full compaction | 500 | 5 | 115,418 | 1 | 0 | 7,263,391 | 4.04 |
| After GC | 500 | 5 | 113,480 | 1 | 0 | 2,017,840 | 1.12 |

With leveled the scan costs within 3% of the same bytes when loaded, after the deletes and
after a full compaction, but the bucket grows to 5.43 times the live data before GC. Its
first normal compaction happened to include every file, so it already dropped all
tombstones (115,297 scan bytes). Both strategies are in
[`experiments.json`](experiments.json).

**Interpretation:**

- Right after the deletes the scan returns a tenth of the rows and reads 25% more
  bytes with 6 more requests, in both strategies. It still reads every old value and
  now the tombstones too.
- With tiered, the normal compaction merged 5 of the 7 files and kept all 4,500
  tombstones, because some files were not part of it. The scan still read 728,142
  bytes for 500 rows. Only a compaction of every file dropped them: 115,418 bytes, 6.3
  times less.
- The engine has no call that asks for a full compaction. The experiment forces one by
  handing the engine a plan with every file. In normal use, whether tombstones ever go
  away depends on whether the strategy picks every file at once.
- Compaction frees nothing by itself. The bucket grew at every step, to 4.0 times
  (tiered) and 5.4 times (leveled) the live data, until GC ran. Nothing calls GC
  automatically. Even the freshly loaded bucket is 2.0 to 2.4 times the live data,
  because the load never ran GC.
- After GC the bucket is 1.12 times the live data. The remaining 12% is SSTable
  framing, index and bloom filter (1,986,200 bytes for 1,798,000 bytes of keys and
  values) and 18 manifest objects (30,277 to 31,542 bytes). Manifests are never deleted.
- One data size, one key order and one delete pattern were measured, on the in-memory
  store.

### Finding 18 — five bugs that the 378-crash scan did not cover, and why

Until 2026-12-29 this file said that 378 simulated crashes broke 0 recovery rules.
That was true and it covered none of the following. Each was reproduced first, then
fixed with a test that failed before the fix. All tests are on the in-memory store.

| # | Bug | Failing test output before the fix | Fix |
|---|---|---|---|
| 1 | GC counted its grace window from the time its own branch stopped using a file. A file that `main` dropped 2 hours ago and `dev` dropped 1 second ago was deleted with a 3600 s grace. | `assert ['t/sstable/38ca…', …] == []` (2 files deleted) | The grace counts from the latest time over all branch heads (`Engine.collect_garbage`). |
| 2 | No checksum. A changed byte in an SSTable came back as data. | `DID NOT RAISE CorruptSSTable` (the get returned `price=9000` for `price=1000`) | CRC32 per block and over the metadata (Finding 15). |
| 3 | A pointer swap that succeeded but whose reply was lost: `flush` raised, kept the batch, and the next `flush` committed it again on top of another writer's newer value. | `assert b'from A' == b'from B, newer'` | The engine keeps the keys of the manifests it tried. Before committing again it checks whether one is the current manifest or an ancestor of it. |
| 4 | With the WAL on, restore copied the target's `flushed_wal_seq`, which could be lower. A WAL object left by an earlier crash was then replayed at the next open and brought the undone value back. | `assert 0 >= 1` on `flushed_wal_seq`; the reopened engine returned `new` | `flushed_wal_seq` never decreases (`Manifest.with_restored`). |
| 5 | Restore copied the target's obsolete list. An SSTable that was live before the restore and not after it was in no list, so GC never deleted it. | the bucket held 1 SSTable more than live + obsolete | Dropped files join the obsolete list; files live again leave it. |

Three more of the same kind turned up while fixing these:

- **A failed WAL write.** `put` raised, but the write stayed in the batch, went out with
  the next WAL object and came back at replay (`assert b'v' is None`). This happened
  with `wal_batch_size=1` too. Fixed in `WalWriter.append`.
- **WAL cleanup after a commit.** `flush` deleted WAL objects before it cleared the
  MemTable. A failure in between left the committed batch in memory, and the next
  `flush` committed it a second time. The order is now the other way round.
- **botocore sent failed requests twice.** `store.py` set `retries={"max_attempts": 1}`
  and a comment said botocore must not retry. In botocore that value means one retry:
  a request answered with HTTP 500 was sent 2 times (counted with a hook,
  `tests/test_store_retries.py`: `assert 2 == 1`). If the first send of a pointer swap
  took effect, the second got 412 from its own commit, and the engine took that for a
  lost race and committed the batch again. Every request is now sent once. This also
  removes botocore's retry for reads.

**Why the scan did not see them.** The seven original workloads, run on the old code,
still give 0 violations in 378 crashes. Four gaps:

1. **One kind of fault.** A crash before an operation: the operation does not happen
   and the process is gone. Bug 3, the WAL cleanup and the botocore retry all need the
   opposite: the operation happens, the caller gets an error, and the same engine goes
   on. The same seven workloads with that fault give 72 violations on the old code.
2. **No restore step, one branch.** Bugs 4 and 5 are in restore, and bug 1 needs two
   branches. No workload did either.
3. **Rules about keys only.** The four rules compare keys and values and follow
   references. A leaked file (bug 5) breaks none of them: every key still reads
   correctly. Nothing looked at the obsolete list or at `flushed_wal_seq`.
4. **No damaged bytes and no clock.** The model store returns what was written (bug 2),
   and the GC step ran with a grace of 0 (bug 1).

**What the extended scan covers now, and what it does not.** Bugs 3, 4 and 5 and the
WAL cleanup are covered in general: three restore workloads, the lost-reply fault at
every storage operation, two new rules and a hand-written log replay (Finding 9), each
proven able to fail (Finding 10). Bugs 1 and 2 and the failed WAL write are covered
only by their own tests and by Finding 15: the scan still has one branch, no clock, a
store that never damages bytes, and no fault where an operation fails without taking
effect.

**What is still open for a commit with a lost reply:**

- The check lives in the engine object. If the process restarts before the next
  `put`, `delete` or `flush`, the new engine knows nothing about the open commit.
  Without the WAL the batch is gone and may or may not have been committed. With the
  WAL it is replayed, unless the commit took effect, in which case `flushed_wal_seq`
  skips it.
- A request that arrives late should not be able to win after a retry has committed:
  the swap is conditional on the pointer's old ETag (the version tag S3 returns for an
  object), and the pointer never has that content again. This follows from the
  protocol and was not tested. A late request can still win when no retry ever
  follows, for example after a restart. Then data that the caller saw fail is
  committed.
- While a commit is open, `put` and `delete` first settle it and raise if the store
  cannot be reached.
- Only `flush` keeps this state. A compaction, GC or restore with a lost reply is run
  again from the current manifest, which is safe for those three: a second compaction
  of inputs that are gone is dropped, and GC and restore give the same result twice.
- A WAL write with a lost reply is not handled: the `put` raises, and the write comes
  back at replay.

### Finding 19 — leveled compaction returned old values, and the crash scan reported 0 violations

**The bug.** With `compaction_strategy="leveled"`, a `get` or `scan` could return the value
from before an overwrite, or a key that had been deleted. No error was raised. It needs a
file on level 2. The default strategy, tiered, does not have it.

**The cause.** When two files hold the same key, the engine took the file with the higher
`created_seq`. A compaction output got the highest `created_seq` of its inputs. The
smallest case, with `leveled_l0_max=1`, `leveled_fanout=2` and a compaction after each
flush:

| Flush | Files afterwards (level: keys, `created_seq`) | `get(t)` |
|---|---|---|
| 1. b, t=OLD | 1: b..t, 1 | OLD |
| 2. v | 1: b..t, 1 · 1: v, 3 | OLD |
| 3. w | 1: v, 3 · 1: w, 5 · 2: b..t, 1 | OLD |
| 4. s, t=NEW, v | 1: s..v, 8 · 1: w, 5 · 2: b..t, 1 | NEW |
| 5. a, c | 1: s..v, 8 · 1: w, 5 · 2: a..t, **10** | **OLD** |

Flush 5 pushes the file a..c to level 2 and merges it with b..t. The output holds the old
t, but gets number 10 from a..c. That is above the 8 of the file with the new t. A later
merge of the two files drops the new value for good.

**The fix.** A lower level is newer; inside a level the higher `created_seq` is newer. Reads
and merges use the same order (`SSTableMeta.recency`). Changing only the reads is not
enough: 9 of 20 random runs were still wrong, because the merge kept the old value.
[phase-2-plan §0](phases/phase-2-plan.md#0-recency-model-the-load-bearing-new-concept)
says why the order holds for both strategies.

**Evidence** (`tests/test_level_order.py`, in-memory store). A random run is 150 flushes of
20 puts and deletes, compared with a dict after every flush, and reaches level 2 or deeper.

| Test | Before | After |
|---|---|---|
| The table above, overwrite and delete | 2 of 2 fail (`b'OLD'` returned) | pass |
| Random runs, leveled | 20 of 20 wrong | 0 of 20 |
| Random runs, tiered | 0 of 20 wrong | 0 of 20 |
| Random runs that change the strategy every 10 flushes | 20 of 20 wrong | 0 of 20 |

With the default leveled settings (4 files on level 0, 10 per level) and keys in time order,
24 runs of 400 flushes of 20 rows showed no wrong scan on the old code; the deepest level
they reached was 3. So the bug was not reproduced with default settings. That is not proof that it cannot happen there.

**Three related bugs found while checking every use of `created_seq`:**

- **A restore during a merge.** The new order alone breaks here, for tiered too. A restore can
  put older files back on level 0 while a merge of newer level 0 files is running. The
  output then lands on level 1, below them (`assert b'b' == b'd'`). Such a compaction is now
  dropped, and `maybe_compact` returns None. The cost: a compaction is also dropped when any
  other compaction commits during its merge, even one of unrelated files.
- **Restoring a snapshot of another, longer branch.** Its files had higher numbers than the
  next flushes, so new writes stayed hidden (`assert b'dev 4' == b'written after the
  restore'`). `restore` now moves `seq` past the snapshot.
- **Opening a bucket with the other strategy.** 15 of 20 random runs were wrong with the new
  order alone. A compaction output now gets the number of its own commit, and leveled also
  takes the overlapping files that tiered leaves on a level.

As a wider check, 200 random runs mixed four engines, both strategies, restores, and flushes
and compactions during a merge: 0 wrong after the fix; 107 wrong with the order fixed but
without the last of the three changes. That script is not part of the test suite.

**Why the crash scan reported 0 violations.** The scan was the main evidence for
correctness in this file, and this bug existed the whole time. Three gaps:

1. **It ran only the tiered strategy**, and no workload put a file below level 1. The 10
   workloads, run as leveled on the old code, still give 0 violations: they stay on level 1.
2. **It never asked the engine to read.** The scan walks the files with its own code.
3. **That code had the same wrong rule.** It was written to mirror the engine's order, so on
   this point the check was not independent.

The new leveled workload on the old code gives violations in 77 of 237 crash runs and 162
of 235 lost-reply runs.

**What is not repaired:** a value that an old leveled merge dropped is gone. An engine from
before this fix and one from after it should not work on the same bucket.

### Finding 20 — a flush every 10 rows writes 100 times more manifest bytes than data

Setup (E5): 10,000 rows with 16-byte keys and 100-byte values (1.16 MB), loaded in random
order, with a flush every 10, 100, 1,000 or 10,000 rows. Once without compaction, once with
tiered compaction after every flush until nothing is due. A new engine then scans the
first 100 keys. 20 stored keys are read with a `get`, each by a new engine; the table has the
mean. Before GC:

| Compaction | Rows per flush | Live files | Manifest bytes | Bucket bytes | Scan: requests / bytes | Get: requests / bytes |
|---|---|---|---|---|---|---|
| no | 10 | 1,000 | 138,752,237 | 140,126,337 | 192 / 526,871 | 375.85 / 789,111 |
| no | 100 | 100 | 1,424,585 | 2,717,084 | 122 / 1,051,288 | 50.10 / 625,126 |
| no | 1,000 | 10 | 17,453 | 1,299,861 | 22 / 372,075 | 8.20 / 173,332 |
| no | 10,000 | 1 | 452 | 1,282,035 | 4 / 49,833 | 4.00 / 37,446 |
| tiered | 10 | 10 | 109,047,299 | 115,217,868 | 20 / 427,617 | 10.65 / 341,624 |
| tiered | 100 | 4 | 1,195,969 | 5,823,213 | 10 / 168,644 | 6.15 / 124,275 |
| tiered | 1,000 | 4 | 17,371 | 2,325,077 | 10 / 154,120 | 5.95 / 101,766 |
| tiered | 10,000 | 1 | 452 | 1,282,035 | 4 / 49,833 | 4.00 / 37,446 |

After GC, for the rows where GC had something to delete (all with compaction):

| Rows per flush | Data files deleted | Manifest objects | Manifest bytes | Bucket bytes | Scan bytes |
|---|---|---|---|---|---|
| 10 | 1,320 | 1,330 → 1,331 | 109,047,299 → 109,050,317 | 115,217,868 → 110,332,594 | 427,617 → 267,895 |
| 100 | 128 | 132 → 133 | 1,195,969 → 1,197,307 | 5,823,213 → 2,479,103 | 168,644 → 153,154 |
| 1,000 | 8 | 12 → 13 | 17,371 → 18,706 | 2,325,077 → 1,300,564 | 154,120 → 153,150 |

**Interpretation:**

- **GC never deletes a manifest.** It deletes data files and then writes one more manifest.
  With a flush every 10 rows, manifests are 98.8% of the bucket after GC. This is a
  limitation; nothing in the engine removes old manifests.
- Every commit writes a manifest that lists every live file, about 277 bytes per file. So
  the manifest bytes grow with the square of the number of flushes: 10 times more flushes
  gave 97 times more bytes (100 to 1,000 flushes, no compaction).
- Compaction fixes the reads (scan 192 → 20 requests at 10 rows per flush) but not the
  manifests. They shrink by 21% only, because the list of files waiting for GC is in the
  manifest too. GC was run once at the end here; running it more often would keep that list
  short, which was not measured.
- Without compaction a `get` costs more than the 100-row scan at 10 rows per flush (376
  against 192 requests). The files overlap, and a new engine reads the metadata of each file
  whose key range contains the key. The number depends on the key: 4 to 890 requests.
- The fix that needs no code is a larger flush. The price of a larger flush without the log
  is that a crash loses more unflushed rows; with the log, see Finding 16.
- Not shown: latency, a warm reader, keys that arrive in order (their files would not
  overlap), other row sizes, or leveled compaction.

### Finding 21 — a key order helps only the question it starts with

Setup (E6): 20,000 events of 100 customers arrive in time order, with a flush every 2,000.
The same events are stored under three keys: time then customer, customer then time, and a
random id. A new engine answers two questions: the last 1% of time (200 rows) and one
customer (204 rows). It scans a key range if the key order allows one; otherwise it scans
everything and filters.

| Key order | Question | Files opened | Requests | Bytes |
|---|---|---|---|---|
| time first | last 1% of time | 1 of 10 | 4 | 58,777 |
| time first | one customer | 10 of 10 | 22 | 2,632,905 |
| customer first | last 1% of time | 10 of 10 | 22 | 2,632,905 |
| customer first | one customer | 10 of 10 | 22 | 401,113 |
| random id | last 1% of time | 10 of 10 | 22 | 2,693,105 |
| random id | one customer | 10 of 10 | 22 | 2,693,105 |

With tiered compaction (4 files instead of 10) the order of the results is the same:
58,147 bytes for the last 1% of time under time first, 174,867 for one customer under
customer first, and 2.4 to 2.5 MB for the other four.

**Interpretation:**

- The key that starts with the time answers the time question with 45 times fewer bytes than
  the others. For the customer question it reads everything.
- The key that starts with the customer answers the customer question with 6.6 times fewer
  bytes, and with the same 22 requests. Each flush holds all customers, so every file has to
  be opened. Compaction reduces the files, and with them the bytes (401,113 → 174,867).
- The time question gains more because the events arrive in time order: the last 1% is in the
  last file. Late events were not tested.
- **What the numbers do not show.** No latency. No cost of keeping the data twice, once per
  order, which is what answering both questions would take. No write cost of an order: the
  flushes have the same number of rows in all three. No larger data: with 10 files a full
  scan is 2.6 MB, and the ratio depends on how small the answer is. Only a new engine with
  nothing cached was measured. The engine has no secondary index and no per-column
  statistics; a system that has them could skip data here that this engine reads.

### Finding 22 — a manifest from a newer format was read and rewritten

Every manifest and pointer has a `format_version` (2 today). It was written and never
checked. A manifest with version 99 and an extra field was read as if the field were not
there, and the next commit wrote version 2 back without it. If a later version stored, for
example, a list of deleted rows in that field, those rows would come back.

A version above 2 now raises `UnsupportedFormat` in open (with the WAL on), `get`, `scan`,
`flush`, compaction, GC, restore, branch and `snapshots`. The manifest and the pointer stay
as they are. GC stops before it deletes anything, also when only another branch has the
newer version. `tests/test_format_version.py`: 20 of 22 tests failed before the check
(`DID NOT RAISE`), 22 pass with it.

Two limits. Without the WAL, `Engine.open` reads nothing, so the error comes with the first
read or flush; a refused flush leaves its SSTable as an orphan. And engines from before this
change still do not check.

### Finding 23 — too few files make a small change expensive, too many make the file list expensive

Until 2026-12-30 every compaction wrote one file, so a level could end up as one large file.
`compaction_target_file_bytes` now cuts the output of a leveled compaction into files of
about that size. It is off by default.

Setup (E7): 100,000 rows with 16-byte keys and 100-byte values (11.6 MB), loaded in one
flush and cut by one compaction into 1 to 10,000 files on level 1. Three questions, each
asked by a new engine with nothing cached: get one key (mean of 20), change 100
neighbouring rows, change 100 rows spread evenly over all keys. A change is one flush and
one compaction. Its bytes are read plus written, with the manifests; the pointer swaps, about
100 bytes each, are not in the written bytes.

| Files | Manifest bytes | Get: requests / bytes | of that, manifest | Change 100 neighbours: read + written | of that, manifests | Change 100 spread: read + written |
|---|---|---|---|---|---|---|
| 1 | 621 | 5 / 306,569 | 0.2% | 25,656,310 | 0.01% | 25,656,310 |
| 10 | 3,148 | 4 / 40,142 | 8% | 2,599,171 | 0.4% | 25,667,008 |
| 100 | 28,238 | 4 / 65,232 | 43% | 367,931 | 23% | 25,769,648 |
| 1,000 | 277,338 | 4 / 294,488 | 94% | 910,586 | 91% | 26,593,927 |
| 10,000 | 2,750,338 | 4 / 2,753,063 | 99.9% | 8,306,338 | 99% | 36,683,617 |

Requests, reads plus objects written: the neighbouring change needs 11 to 13 up to 1,000
files and 29 with 10,000. The spread change needs 11, 29, 209, 1,991 and 19,811.

**Interpretation:**

- **Too few files.** With one file, 100 changed rows rewrite all 100,000. A get reads the
  index and bloom filter of the whole file, which are most of its 306,569 bytes.
- **Too many files.** The manifest lists every file, about 275 bytes each. A new reader reads
  all of it, and a flush plus a compaction write it twice. With 10,000 files a get reads 9
  times more bytes than with one file.
- **The best number depends on the question.** In this table it is 10 files for the get and
  100 for the neighbouring change. It also depends on the amount of data, the row size, and
  how many rows change at once. 10 to 100 files is a result for 11.6 MB and this work, not a
  general rule.
- **Splitting does not help spread changes.** They rewrite everything, whatever the number of
  files, and with 10,000 files they cost 43% more bytes. Part of that is this engine's choice
  of files: a compaction takes every file between the lowest and the highest changed key.
  With 1,000 files, 100 hold a changed row and 991 were rewritten. Choosing files one by one
  should help there (not built). With 100 files or fewer every file holds a changed row, so
  it would not.
- **Deletes stay longer.** After deleting 100 neighbouring rows and compacting, the case with
  one file has 0 tombstones left (the markers that a delete writes), all others have 100. The
  engine drops them only when a compaction includes every file (Finding 17), and with split
  output a small change no longer does that.

**Files here, partitions elsewhere.** This engine has no partitions; the numbers are about the
files of one level. It is the same kind of trade-off as choosing the number of partitions of
a table on a data lake: few large pieces make a small change rewrite a lot, many small pieces
make the list of pieces large. No such system was measured, so the numbers do not carry
over.

**What changed in the engine besides the cut.** Leveled compaction limits a level to
`leveled_fanout` files (10). With that rule, one compaction that wrote 100 files was followed
by 450 more, each of which moved one file down, until level 10. With the option on, level L
holds up to `leveled_fanout ** L` files, and all files over the limit move in one compaction.
The same load now takes 2 compactions and ends on level 2; 1,000 files take 3 and end on
level 3. With the option off the old rule is unchanged.

Tiered compaction counts files per level, so the parts of one output would start the next
merge. The combination raises `ValueError`.

**Evidence** (in-memory store): 50 random runs with split output compared with a dict (20 with
values up to three times the target size, 20 with a compaction after every flush, 10 that
switch between tiered, leveled and split), and the crash scan (Finding 9). The first
20 also check that the files of a level never overlap and that compaction ends.

**Not shown:** latency, a warm reader, a history of many flushes and compactions, data larger
than 11.6 MB, MinIO. The experiment turns the limit per level off to keep all files on one
level; with the default limit a small change can stay on level 1 at first and costs differently.

### Finding 24 — a transaction keeps the sum right, and writers on separate keys still reject each other

A transaction is a group of reads and writes that takes effect as a whole or not at all.
`engine.transaction()` (2026-12-30, [ADR-0006](decisions/0006-transactions.md)) reads one
version of the branch, keeps its writes in memory, and commits them with one pointer swap,
only if nobody committed to the branch since it started. Otherwise it raises
`VersionConflict` and the caller runs the whole block again.

**What it prevents** (E8, first part). 10 accounts with 100 each. One or two writers make 200
transfers between them, one step at a time: read, read, put, put, commit. The right sum is
always 1,000. After every step one reader adds up all accounts with one scan. A second reader
gets one account per step and adds them up at the end of a round.

| Writers | How a transfer is written | Wrong sums, one scan | Wrong sums, 10 gets | Final sum | Rejected |
|---|---|---|---|---|---|
| 1 | puts, small MemTable (64 bytes) | 129 of 801 | 33 of 80 | 1,000 | 0 |
| 1 | puts, one flush per transfer | 0 of 1,001 | 61 of 100 | 1,000 | 0 |
| 1 | transaction | 0 of 1,001 | 0 of 100 | 1,000 | 0 |
| 2 | puts, small MemTable (64 bytes) | 749 of 802 | 75 of 80 | 1,340 | 0 |
| 2 | puts, one flush per transfer | 993 of 1,002 | 99 of 100 | 1,266 | 0 |
| 2 | transaction | 0 of 1,502 | 0 of 150 | 1,000 | 100 |

In the transaction rows the reader with 10 gets is a transaction without writes. Such a
transaction commits nothing and was never rejected.

**What it costs** (E8, second part). Each writer has two accounts of its own, so nobody can
disturb anybody. 200 committed transfers in total; which writer does its next step is random
with a fixed seed. Requests include those of rejected attempts.

| Writers | Flush without a check: requests per transfer | Transaction: requests per transfer | Rejected commits | Orphan SSTables |
|---|---|---|---|---|
| 1 | 9.03 | 8.03 | 0 | 0 |
| 2 | 9.89 | 11.84 | 123 | 123 |
| 4 | 10.44 | 19.09 | 352 | 352 |
| 8 | 10.84 | 31.90 | 755 | 755 |
| 1, and an engine that compacts | not run | 9.78 | 50 | 50 |

**Interpretation:**

- **One flush per transfer is enough for one writer and readers that use one scan.** It is not
  enough for a reader that needs several gets, or for two writers. With two writers updates
  are lost, and from the first lost update on every sum is wrong, also a sum read correctly.
- **A single writer pays nothing for the transaction.** It even saves one request per
  transfer, because both reads use one read of the pointer.
- **More writers pay a lot, although nobody touches the same account.** The check is per
  branch. With 8 writers 755 of 955 attempts were rejected, and a committed transfer cost 2.9
  times the requests of the same transfer without a check. Every rejection left an SSTable
  that nothing deletes.
- **There is no queue.** With 8 writers the luckiest committed 37 transfers and the unluckiest
  17. Nothing guarantees that a given transaction gets through.
- **A compaction rejects an open transaction although it changes no data.** In the last row an
  engine looks for a compaction after every step. It ran 65, and 50 of 250 attempts were
  rejected for no other reason. A GC that deletes something does the same.

**What was tested about isolation, in plain words.** A transaction that commits had read
exactly the values that were there at the moment of its commit, because nobody committed in
between. So the committed transactions behave as if they had run one after another, in commit
order. The common name for this is serializable. It is tested, not proven: 60 random runs (20
each with tiered, leveled and split compaction) with two engines that transfer, one that adds
up all accounts in one transaction, and one that writes other keys, compacts and collects
garbage. 1,326 commits were compared with a model that applies them one by one. 1,541
attempts were rejected.

This holds only between transactions. A plain `put` and `flush` by another engine does not
look at the version, so it can still overwrite what a transaction committed.

**A commit without an answer.** If the pointer swap gets no reply, running the transfer again
could move the money twice. The transaction then raises `CommitOutcomeUnknown`, and the engine
refuses every `put`, `delete` and new transaction until `flush()` was called. If `flush()`
returns, the transaction is committed, once. If it raises `VersionConflict`, nothing was
committed. Every other exception from the block or its commit means that nothing was committed.

**The other cases:**

- Writes in the MemTable are flushed before the transaction starts. While it is open, the
  engine refuses `put`, `delete`, `flush` and a second transaction with `RuntimeError`.
- The writes of a transaction never go to the log, so a crash cannot replay half of them. The
  log is emptied before the commit: a `put` that raised an error can still have reached the
  log, and replaying it later would hide a committed value.
- If GC deleted a file that a long transaction still needs, the read raises `NotFound`.
- A transaction belongs to the branch of its engine. Commits on other branches do not reject
  it. A restore of the same branch does.

**Evidence** (in-memory store): `tests/test_transactions.py`, the crash scan and the lost-reply
scan (Finding 9). 17 faults were put into `src/` one at a time, for example no version check,
reads from the current version, no flush at the start, or a second run accepted while the
outcome is unknown. Each turned at least one test red, and each test in that file that needs
no MinIO went red for at least one of them. One fault, cleaning the log after the commit
instead of before it, was not found at first; the lost-reply scan and one test were made
stricter and now find it.

**On MinIO** there are two tests: two engines with one conflict, and four threads that make 10
transfers each at the same time while a fifth adds up all accounts in one transaction. Every
sum was right. Without the version check, or with reads from the current version, the second
test fails.

**Not shown:** engines in separate processes or on separate machines, latency, other timings
than these.

### Finding 25 — in a small model no order of steps breaks a commit, and the model found a check without a test

The crash scan (Finding 9) runs one writer. Several engines at once were tested in a few fixed
orders, in random runs and with threads. That leaves most orders untested. [`spec/Commit.tla`](../spec/Commit.tla)
describes the commit steps in TLA+, a language for designs, and its checker TLC tries every order.

The model has two writers and two engines that merge, on one key. Writers put, delete, restore an
older version or run a transaction. A pointer swap can arrive late, arrive after its engine gave
up, never arrive, or lose its answer. An engine that stops for ever at any step is a crash. After
every step four rules must hold: a read returns the latest write; no batch commits twice; no
transaction replaces a value it had not read; a caller who is told "committed" or "not committed"
is told the truth, also about swaps that arrive later.

`python spec/check.py` (2026-12-30, TLC 1.8.0):

| Limits: writes / merges / timeouts | Distinct states | Rules broken |
|---|---|---|
| 2 / 2 / 1 | 456,244 | 0 |
| 3 / 1 / 1 | 1,255,654 | 0 |
| 3 / 2 / 0 | 2,457,672 | 0 |

To see that the model can fail, the script takes out one check at a time. Each time a rule breaks.
The same check was then taken out of the Python code, in a copy. For the first row all 393 tests
that need no MinIO ran, for the others six test files without their random runs:

| Check taken out | Rule that breaks in the model | Tests of the Python code |
|---|---|---|
| the inputs of a merge are still live | a read returns the latest write | **none failed**; the new test does |
| no file came back that the merge did not know | a read returns the latest write | 1 fails |
| look for an earlier swap of the same batch first | no batch commits twice | 9 fail |
| a transaction is still at its start version | no value replaced unread | 10 fail |
| the level counts before `created_seq` | a read returns the latest write | 4 fail |
| the S3 client does not send a swap again on its own | no batch commits twice | 3 fail |

**The first row is the useful one.** The check on the inputs was in the code, but no test needed it:
in the existing test the other merge leaves a file behind, and the check of the second row
notices that file. If the other merge drops everything it leaves no file. Then only the first
check stops the late merge from bringing a deleted key back. The steps came from TLC; they are now
`test_late_compaction_is_dropped_when_the_other_one_left_no_file_at_all`.

Three tests in `tests/test_unknown_commit.py` are also new. They make a swap arrive during or after
the retry. The code already handled that.

**What it does not say.** It is a model of the design, written by hand, not the Python code; the two can drift
apart. "No rule broken" holds for these limits, not for more writes. A run with all three limits
at their highest (3 / 2 / 1) was stopped before it finished; no rule had broken until then. The log, garbage
collection, branches, more than one key and split output are not in the model. CI does not run it.

### Finding 26 — the merge rule holds for any number of files, if the merge takes the right ones

The random runs of Finding 19 compare reads with a dict, for the files that those runs happen to
produce. [`spec/Compaction.lean`](../spec/Compaction.lean) covers any number of files and keys. Lean
is a language for proofs: a program checks every step, so nothing depends on which cases were
tried. Three things are proven, for one key at a time:

1. The loop in `merge_entries` keeps the entry of the newest file, so one output file reads the
   same as all inputs together.
2. A merge from level L to L + 1 does not change what a read returns, if two conditions hold. A
   file left on level L that shares a key with a file taken from there is a later flush. A file
   left on level L + 1 that shares a key with them is older than the output, and no input with that
   key came from level L + 1. This is shown for both strategies.
3. Dropping tombstones does not change the values that a caller sees, if every file that stays
   is newer.

This is the argument that [phase-2-plan §0](phases/phase-2-plan.md) gave in words. No bug was found.
One condition had to be added to its summary: no input with the key comes from level L + 1 while
another file with that key stays there. For each condition on the files that stay, the Lean file
has a short example in which it does not hold and a read returns a value that was replaced or deleted.

The proof starts from the conditions. It cannot say that the Python code meets them.
`tests/test_compaction_conditions.py` checks which files are picked, with 2,000 random file lists for
each strategy. The others come from `Manifest.with_compaction` and `Engine.maybe_compact`: the output
gets a new `created_seq`, only later flushes may appear during the merge, and tombstones are dropped only if
the merge takes every file. They were read from the code; `tests/test_level_order.py`,
`tests/test_concurrent_compaction.py` and `tests/test_split_output.py` run single cases of them.

To see that both can fail (2026-12-30, Lean 4.37.1):

| Change | Result |
|---|---|
| model: only `created_seq` counts, not the level | Lean rejects the proof |
| model: the loop keeps the older entry, or does not compare | Lean rejects the proof |
| model: the output stays on level L | Lean rejects the proof |
| Python: leveled looks for overlapping files once, not until none is left | the new test fails |
| Python: leveled leaves the overlapping files of level L + 1 | the new test fails |
| Python: tiered takes `fanout` files, not the whole level | the new test fails |

**What it does not say.** It is a model written by hand, not the Python code. A rejected proof only means
that this proof does not work, not that the changed rule is wrong. For split output the proof assumes that the
output files together read the same as the inputs. `scan`, the MemTable, the file format and the commit
(Finding 25) are not in it. Lean only warns about an unfinished proof, so the result to look for is no output at all. CI does not run it.

## Limitations

What was **not** done, in one place:

- **Nothing here ran on real S3.** Every number in this repo is from MinIO on the same
  machine or from the in-memory model. MinIO and AWS S3 were not compared.
- **One cost figure, and it is calculated.** Finding 16 multiplies WAL PUTs per million
  writes, scaled up from 1,000 writes, by a list price. No bill was measured. Requests per
  million writes against flush size were not measured.
- **Engine benchmarks are small and local.** One key and value size, up to 7.7 MB of
  data, on a shared machine (Findings 11–13). Latency was measured before the checksum
  format; the counts were measured again with it.
  Range scans, the WAL and the storage held until GC are counted in bytes and requests
  on the in-memory model only (Findings 16 and 17), with no latency. Not measured: a
  comparison with the earlier local-disk LSM tree.
- **Not measured on MinIO or S3:** everything since 2026-12-29 (Findings 14–24, the
  fixes, split output and the extended crash scan) ran on the in-memory model, except one cell of
  Finding 16, two transaction tests and the unchanged integration tests.
- **WAL mode assumes one writer per prefix.** `flush` deletes every WAL object under
  the prefix (`retire_all`, `src/s3lsm/wal.py`), and branches share that prefix. WAL
  with restore on one branch is tested (Findings 9 and 18); WAL with more than one
  branch is not.
- **Restore keeps unflushed writes.** `restore` rewinds what is committed. Writes
  still in the MemTable and in the WAL stay, and the next flush commits them on top.
- **Two writers on the same key: the last commit wins.** Both commit; one value is
  gone (Finding 14). `flush(expected_seq=…)` prevents it for one branch at a time. It
  rejects writers on unrelated keys as well, drops the rejected batch, and leaves its
  SSTable as an orphan. There is no check per key.
- **Transactions are optimistic and per branch** (Finding 24). Any commit to the branch
  rejects an open transaction, also one on other keys, a compaction or a GC. There is no
  queue and no waiting between attempts, so a long transaction on a busy branch may never
  get through. All writes of a transaction stay in memory, without a limit.
- **Transactions protect only against other transactions** and checked flushes. A plain
  `put` and `flush` by another engine can overwrite what a transaction committed.
- **An unknown outcome of a transaction is settled only by the same engine object.** A new
  engine or a restarted process does not know about it and would accept the transfer again.
  An interrupt (Ctrl-C) during the pointer swap is not recorded as unknown either.
- **Checksums cover SSTables only.** Manifests, branch pointers and WAL objects are
  JSON without a checksum. A damaged SSTable is reported (`CorruptSSTable`), not
  repaired or skipped. SSTables in the old format `S3L2` are rejected and have to be
  written again.
- **A commit with a lost reply is settled only by the same engine object.** See
  "still open" under Finding 18. A WAL write with a lost reply is not handled at all.
- **botocore does not retry.** Every request is sent once, so a read that fails once
  raises. Nothing in the engine retries reads.
- **No call for a full compaction.** Tombstones and the values they hide are dropped
  only when the strategy picks every file at once (Finding 17). With split output
  (`compaction_target_file_bytes`) that is rare, so tombstones stay longer (Finding 23).
- **Split output is new and off by default.** The target counts the entries only; index and
  bloom filter come on top. A compaction takes every file between its lowest and highest key,
  also files that hold none of the changed keys. An existing large file is cut only when a
  compaction reads it. Nothing picks a good target size (Finding 23).
- **No compaction is started because files are small.** A flush whose keys fall between the
  files of level 1 becomes its own file there, however small, with split output or without.
- **Two compactions at the same time waste work.** The one that commits last finds its
  inputs already replaced, drops its result and leaves the merged object as an orphan.
  Until 2026-12-28 it committed anyway and could bring back a deleted key; the check is
  in `Manifest.with_compaction`, tested in `tests/test_concurrent_compaction.py` on
  the in-memory store with one fixed interleaving. Since 2026-12-29 a compaction is also
  dropped when another one of unrelated files commits first (Finding 19).
- **Leveled compaction was wrong until 2026-12-29** (Finding 19). Values that an old merge
  dropped are not repaired. It was tested below level 1 on the in-memory store only, with
  small files; there is no MinIO run and no benchmark that reaches level 2.
- **Do not mix engine versions on one bucket.** Engines from before 2026-12-29 use the old
  file order and do not check `format_version` (Findings 19 and 22).
- **Orphans are not cleaned up.** GC deletes only the files on the obsolete list:
  compaction inputs and files dropped by a restore. Objects left by a crash, a lost
  commit race or a rejected version check stay in the bucket. A flush that gives up
  also leaves its SSTable, and the next flush writes a new one. With split output, a crash
  or a dropped compaction can leave several.
- **Old manifests are never deleted**, by GC or by anything else. With a flush every 10
  rows they were 98.8% of the bucket after GC (Finding 20).
- **GC is manual.** Nothing in `src/` calls `collect_garbage`; the caller has to.
  Until it runs, the bucket held 4.0 to 5.4 times the live data in Finding 17.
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
