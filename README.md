# s3-lsm — a small storage engine that keeps its data in S3-style object storage

[![CI](https://github.com/a8356555/s3-lsm/actions/workflows/ci.yml/badge.svg)](https://github.com/a8356555/s3-lsm/actions/workflows/ci.yml)

**What it is.** The bottom layer of a database, written in Python: save, read,
delete and scan key-value pairs. Every file it writes goes to object storage
(S3-style) instead of a local disk. It is not a production database.

| Question | Result | Finding |
|---|---|---|
| Do two writers lose updates? | 100 of 200 lost. With a version check: 0. | [14](docs/FINDINGS.md#finding-14--two-writers-lose-half-their-updates-unless-flush-checks-the-version) |
| What if a byte is damaged? | 64% wrong answers without an error. With checksums: 0. | [15](docs/FINDINGS.md#finding-15--a-damaged-byte-is-now-an-error-before-64-of-them-were-silent) |
| How often to save the log? | Every 100 writes instead of every write: $0.05 instead of $5.00 per million writes (calculated), but a crash loses up to 99 writes. | [16](docs/FINDINGS.md#finding-16--a-larger-log-batch-saves-requests-not-bytes-and-loses-up-to-batch--1-writes) |
| What do deletes cost? | After deleting 90% of a range, its scan reads 25% more bytes until a full compaction. | [17](docs/FINDINGS.md#finding-17--deleting-90-of-a-range-makes-its-scan-and-the-bucket-larger-first) |
| What do small files cost? | A flush every 10 rows: 139 MB of file lists for 1.2 MB of rows. | [20](docs/FINDINGS.md#finding-20--a-flush-every-10-rows-writes-100-times-more-manifest-bytes-than-data) |
| Does key order matter? | The right order reads 7 to 45 times fewer bytes, for one question only. | [21](docs/FINDINGS.md#finding-21--a-key-order-helps-only-the-question-it-starts-with) |
| How many files should the data be cut into? | Changing 100 neighbouring rows of 100,000: 25.7 MB of reads and writes with 1 file, 0.4 MB with 100, 8.3 MB with 10,000. Changes spread over all keys gain nothing. | [23](docs/FINDINGS.md#finding-23--too-few-files-make-a-small-change-expensive-too-many-make-the-file-list-expensive) |
| Can several keys change together? | 200 transfers by 2 writers: the final sum is wrong with plain flushes (1,266 instead of 1,000) and right with transactions. But with 8 writers on separate accounts, 755 of 955 attempts are rejected. | [24](docs/FINDINGS.md#finding-24--a-transaction-keeps-the-sum-right-and-writers-on-separate-keys-still-reject-each-other) |

All eight ran on an in-memory model of S3 and count requests and bytes, not seconds.

**Why that is hard.** Files in object storage cannot be edited in place. If the
program dies halfway through a save, or two writers save at once, data could be
lost or half-visible. Here, new data only becomes visible through one final step:
swapping a small pointer file, on the condition that nobody else changed it first.

**What the tests show:**

- **Crashes did not corrupt committed data in the tested workloads.** 1,202 simulated
  crashes, one before every storage operation of 13 scripted workloads, broke 0 recovery
  rules. So did 1,202 runs in which an operation took effect but its reply was lost. Both ran
  on the in-memory model. A real process killed mid-save against MinIO, a local
  S3-compatible server, also left committed data readable. Writes not yet committed are
  lost by default; the log can recover them.
- **The crash scan missed bugs twice while it reported 0 violations.** The first version
  missed five ([Finding 18](docs/FINDINGS.md#finding-18--five-bugs-that-the-378-crash-scan-did-not-cover-and-why)).
  The second missed that leveled compaction returned old values and deleted keys, because
  it never put a file below level 1
  ([Finding 19](docs/FINDINGS.md#finding-19--leveled-compaction-returned-old-values-and-the-crash-scan-reported-0-violations)).
  Both are fixed and now scanned.
- **In a small model, no order of steps breaks a commit.** A TLA+ model with two writers and
  two merging engines, where requests can arrive late or lose their answer, went through 4.2
  million states and broke no rule. Taking out any of six checks breaks one. The model also
  found a check in the code that no test covered; now one does. It checks the design, not the
  Python code ([Finding 25](docs/FINDINGS.md#finding-25--in-a-small-model-no-order-of-steps-breaks-a-commit-and-the-model-found-a-check-without-a-test)).
- **Merging files does not change what a read returns, for any number of files.** This is
  proven in Lean, for a merge that writes one file. The proof needs the merge to take the
  right files, and a test checks which files the code picks
  ([Finding 26](docs/FINDINGS.md#finding-26--the-merge-rule-holds-for-any-number-of-files-if-the-merge-takes-the-right-ones)).
- **Every writer's data commits; for the same key the last commit wins.** One pointer
  swap wins at a time: 8 writers raced, and exactly one won in 30 of 30 rounds. The
  others retry on top of the winner, so all of them commit. Two writers that update
  the same key overwrite each other unless they use the version check
  (`flush(expected_seq=…)`, Finding 14) or a transaction (Finding 24).
- **Sharing one pointer has a price.** When all 8 writers retry until they
  succeed, they need 2.6× as many attempts as there are writers.
- **A first read does not download the whole file.** A get with nothing cached reads
  28 times fewer bytes than before (4.9 MB → 0.17 MB with 8 files). It does not use
  fewer requests, and a repeated read of the same data costs slightly more bytes.

**What is not shown:** nothing here ran on real S3, and the one cost figure is a
calculation from list prices. The eight
experiments and the engine changes since 2026-12-29 ran on the in-memory model only.
Details: [FINDINGS](docs/FINDINGS.md) · [limitations](docs/FINDINGS.md#limitations).

## Key numbers (local MinIO, not real S3)

| What | Result |
|---|---|
| Conditional writes ("write only if unchanged") behave as required | 7 of 7 checks |
| First get with 8 files: requests, before → after range requests | 7.05 → 8.05 |
| Get of an absent key, metadata cached: requests, before → after | 2.00 → 1.05 |
| Bytes written per byte flushed: tiered / leveled | 2.3 / 3.3 |

The counts were measured on 2026-12-29 with the current file format. Latency was measured
on a busy shared machine and is only in FINDINGS:
[single requests](docs/FINDINGS.md#finding-2--latency-profile-of-the-primitives-1-kb-object-loopback),
[8 writers](docs/FINDINGS.md#finding-3--cost-of-the-single-writer-commit-point-contention),
[gets](docs/FINDINGS.md#engine-measurements-2026-12-28).

## Quickstart

```bash
docker compose up -d                       # MinIO on :9000 (pinned release)
python -m venv .venv && ./.venv/bin/pip install -e '.[dev]'
./.venv/bin/pytest -q                       # 417 tests; 21 of them need MinIO
python spec/check.py                        # the TLA+ model, 1 to 5 minutes; needs Java or Docker
(cd spec && lean Compaction.lean)           # the Lean proof, a few seconds; no output = it holds; needs Lean 4.37.1
./.venv/bin/python spikes/conditional_write_spike.py   # reproduce Phase 0 numbers
./.venv/bin/python benchmarks/engine_bench.py          # engine numbers, 15 minutes or more
./.venv/bin/python benchmarks/experiments.py           # Findings 14-17, 20, 21, 23, 24, in memory, 1 to 3 minutes
```

```python
from s3lsm import Engine, EngineConfig
e = Engine.open(EngineConfig(bucket="demo", prefix="quickstart"))
e.put("k", "v"); e.flush()                  # MemTable → SSTable on MinIO → atomic commit
assert e.get("k") == b"v"                    # read via manifest → SSTable
```

Several reads and writes as one unit:

```python
from s3lsm import VersionConflict
e.put("A", "100"); e.put("B", "100")
while True:
    try:
        with e.transaction() as tx:          # all reads see one version
            a, b = int(tx.get("A")), int(tx.get("B"))
            tx.put("A", str(a - 30)); tx.put("B", str(b + 30))
        break                                # both writes committed with one pointer swap
    except VersionConflict:                  # someone committed meanwhile: nothing was written
        pass                                 # run the whole block again
```

Catch only `VersionConflict` here. `CommitOutcomeUnknown` means that the commit got no
answer: call `e.flush()` before anything else. If it returns, the transfer is committed; if it
raises `VersionConflict`, it is not. The engine refuses to run the transfer again before that.
([ADR-0006](docs/decisions/0006-transactions.md))

## How it works

```
put(k,v) → MemTable ──flush──▶ SSTable object (row blocks + zone map + CRC32 per block)
                                     │
                          write immutable manifest object
                                     │
                    compare-and-swap (CAS) the CURRENT pointer  (If-Match / If-None-Match)
                                     │
get(k) ◀── MemTable, then live SSTables newest→oldest via CURRENT
           (per SSTable: index + bloom filter once, then only the block needed)
```

A commit that keeps losing the pointer race waits a random time between attempts and
stops after 10 with `CommitRetriesExhausted`. Committed data stays readable and the
unsaved batch stays in memory, so `flush` can be called again. If a swap fails without
an answer (a timeout), the next call first checks whether it took effect.

**Also built:** deletes · CRC32 checksums in SSTables · an optional version check on
flush · transactions on one branch · compaction (tiered, or leveled with an optional target size for its output files) · bloom filters and range scan · delayed-deletion
garbage collection ([ADR-0003](docs/decisions/0003-orphan-object-cleanup.md)) ·
an optional batched write-ahead log that recovers data not yet committed at a crash
([ADR-0004](docs/decisions/0004-wal-durability-tradeoff.md)) · branches and restore
to an earlier version ([ADR-0005](docs/decisions/0005-branching-and-gc-dag.md)).

**How far each part was tested:**

- With a crash at every storage operation, in memory: flush, deletes, tiered compaction,
  leveled compaction down to level 2 (with one output file and with several), garbage
  collection, restore, transactions, and the log.
- Transactions also with random runs of four engines that take turns, compared with the same
  transfers applied one after another, in memory. One test on MinIO runs four writers at the
  same time in threads.
- Leveled and tiered compaction also with random runs against a dict, down to level 2 or
  deeper, in memory; leveled also with split output. Leveled compaction below level 1 never ran on MinIO.
- With their own tests only: checksums, version check, bloom filter, range scan, branches.
- Not tested: the log together with more than one branch, and anything on real S3.

An earlier version stays restorable only until garbage collection deletes its files;
after that, restore refuses with an error that names the missing files.

- Commit protocol: [ADR-0002](docs/decisions/0002-manifest-commit-protocol.md)
- SSTable layout: [ADR-0001](docs/decisions/0001-sstable-layout.md)
- Interface contracts + test plans: [phase-1](docs/phases/phase-1-plan.md) · [phase-2](docs/phases/phase-2-plan.md)
- Feasibility spike: [docs/spike-conditional-writes.md](docs/spike-conditional-writes.md)

## Non-goals

This is **not** a production database. Explicitly out of scope:

- **Columnar SSTable layout.** This repo's thesis is object-storage *physics*
  (commit protocol, request cost, immutable compaction), not scan performance;
  the OLAP read path is out of scope. SSTables are
  row-block, by decision ([ADR-0001](docs/decisions/0001-sstable-layout.md)).
- Never: distributed compaction, Iceberg wire compatibility, secondary indexes.
- Transactions cover one branch and check the whole branch. Not planned: locks, and
  transactions over several branches, prefixes or buckets.

Not done: real-S3 measurements, a cost curve, a block cache, cleanup of orphan
objects, and a way to ask for a full compaction. See
[limitations](docs/FINDINGS.md#limitations) and the [roadmap](docs/roadmap.md).
