# s3-lsm — a small storage engine that keeps its data in S3-style object storage

[![CI](https://github.com/a8356555/s3-lsm/actions/workflows/ci.yml/badge.svg)](https://github.com/a8356555/s3-lsm/actions/workflows/ci.yml)

**What it is.** The bottom layer of a database, written in Python: save, read,
delete and scan key-value pairs. Every file it writes goes to object storage
(S3-style) instead of a local disk. It is not a production database.

| Question | What was tried | Result | Details |
|---|---|---|---|
| Do two writers lose each other's updates? | Two engines add 1 to one counter, 100 times each, with and without a version check on flush | Without: the counter ends at 100, not 200. With: 200, after 100 rejected flushes. Writers on unrelated keys are rejected as often. | [Finding 14](docs/FINDINGS.md#finding-14--two-writers-lose-half-their-updates-unless-flush-checks-the-version) |
| What happens when a byte in a file is damaged? | Every byte of a 1.2 KB data file flipped in turn, before and after adding checksums | Before: 787 of 1,224 flips gave a wrong answer and no error. After: 0 of 1,256; each one raises an error. Cost: 4 bytes per block and 4 per file. | [Finding 15](docs/FINDINGS.md#finding-15--a-damaged-byte-is-now-an-error-before-64-of-them-were-silent) |
| How often should the log be saved? | 1,000 writes with 1, 10, 100 or 1,000 writes per log object, and a crash before every storage operation | A crash loses at most 0, 9, 99 or 999 acknowledged writes. Requests fall from 1,000 to 1. Bytes fall by 3.5%. | [Finding 16](docs/FINDINGS.md#finding-16--a-larger-log-batch-saves-requests-not-bytes-and-loses-up-to-batch--1-writes) |
| What do deletes cost? | 20,000 keys, 90% of a 5,000-key range deleted, two compaction strategies | Scanning the range returns a tenth of the rows and reads 25% more bytes, until a compaction of every file. The bucket grows to 4.0–5.4 times the live data until garbage collection runs, then 1.1 times. | [Finding 17](docs/FINDINGS.md#finding-17--deleting-90-of-a-range-makes-its-scan-and-the-bucket-larger-first) |

All four ran on an in-memory model of S3, in requests and bytes, not seconds.

**Why that is hard.** Files in object storage cannot be edited in place. If the
program dies halfway through a save, or two writers save at once, data could be
lost or half-visible. Here, new data only becomes visible through one final step:
swapping a small pointer file, on the condition that nobody else changed it first.

**What the tests show:**

- **Crashes do not corrupt committed data.** 562 simulated crashes, one before every
  storage operation in 10 scripted workloads, each run with and without the optional
  log, broke 0 recovery rules (in-memory model of S3). So did 562 runs in which an
  operation took effect but its reply was lost and the caller retried. A real process
  killed mid-save against MinIO, a local S3-compatible server, also left committed data
  readable. Writes not yet committed are lost by default; the log can recover them.
  An earlier scan of 378 crashes also reported 0 while the code had five bugs; it did
  not test restore, lost replies or damaged bytes
  ([Finding 18](docs/FINDINGS.md#finding-18--five-bugs-that-the-378-crash-scan-did-not-cover-and-why)).
- **Every writer's data commits; for the same key the last commit wins.** One pointer
  swap wins at a time: 8 writers raced, and exactly one won in 30 of 30 rounds. The
  others retry on top of the winner, so all of them commit. Two writers that update
  the same key overwrite each other unless they use the version check
  (`flush(expected_seq=…)`, Finding 14).
- **Sharing one pointer has a price.** When all 8 writers retry until they
  succeed, they need 2.6× as many attempts as there are writers.
- **A first read does not download the whole file.** A get with nothing cached reads
  28 times fewer bytes than before (4.9 MB → 0.17 MB with 8 files). It does not use
  fewer requests, and a repeated read of the same data costs slightly more bytes.

**What is not shown:** it has never run on real S3, and there are no cost figures.
The four experiments in the table and the fixes of 2026-12-29 ran on the in-memory
model only.
Details: [FINDINGS](docs/FINDINGS.md) · [limitations](docs/FINDINGS.md#limitations).

## Key numbers (local MinIO, not real S3)

| What | Result |
|---|---|
| Conditional writes ("write only if unchanged") behave as required | 7/7 checks pass on MinIO `RELEASE.2025-04-08` |
| Median latency, 1 KB object: write / read / successful conditional write | 10.7 / 4.4 / 9.7 ms |
| 8 writers, one attempt each (standalone spike loop, not the engine): exactly one winner | 30/30 rounds |
| 8 writers, retry until all succeed (standalone spike loop, not the engine) | 2.6× attempts; p99 720 ms for all 8 |
| Crash before every storage operation (in-memory model) | 562 crashes, 0 violations |
| Reply lost at every storage operation, then a retry (in-memory model) | 562 runs, 0 violations |
| First get of a new engine, 8 SSTables: bytes, before → after range requests (measured before checksums) | 4,851,844 → 172,387 |
| Same get: requests, before → after | 7.05 → 8.05 |
| Get of an absent key, metadata cached: requests, before → after | 2.00 → 1.05 |
| Bytes written per byte flushed: tiered / leveled compaction | 2.3 / 3.3 |

The get and compaction rows were measured on 2026-12-28, before checksums added 4
bytes per block. Latency of a get was measured too, but on a busy shared machine, so it is only in
[FINDINGS](docs/FINDINGS.md#engine-measurements-2026-12-28) with its spread.

## Quickstart

```bash
docker compose up -d                       # MinIO on :9000 (pinned release)
python -m venv .venv && ./.venv/bin/pip install -e '.[dev]'
./.venv/bin/pytest -q                       # 181 tests; 19 of them need MinIO
./.venv/bin/python spikes/conditional_write_spike.py   # reproduce Phase 0 numbers
./.venv/bin/python benchmarks/engine_bench.py          # engine numbers, about 15 minutes
./.venv/bin/python benchmarks/experiments.py           # Findings 14-17, in memory, under a minute
```

```python
from s3lsm import Engine, EngineConfig
e = Engine.open(EngineConfig(bucket="demo", prefix="quickstart"))
e.put("k", "v"); e.flush()                  # MemTable → SSTable on MinIO → atomic commit
assert e.get("k") == b"v"                    # read via manifest → SSTable
```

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

**Also built** (correctness-tested; only compaction and the bloom filter are
benchmarked): deletes · CRC32 checksums in SSTables · an optional version check on flush · compaction (tiered, switchable to leveled) · bloom filters and range scan · delayed-deletion
garbage collection ([ADR-0003](docs/decisions/0003-orphan-object-cleanup.md)) ·
an optional batched write-ahead log that recovers data not yet committed at a crash
([ADR-0004](docs/decisions/0004-wal-durability-tradeoff.md)) · branches and restore
to an earlier version ([ADR-0005](docs/decisions/0005-branching-and-gc-dag.md)).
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
- Never: distributed compaction, cross-key transactions, Iceberg wire
  compatibility, secondary indexes.

Not done: real-S3 measurements, a cost curve, a block cache, cleanup of orphan
objects, and a way to ask for a full compaction. See
[limitations](docs/FINDINGS.md#limitations) and the [roadmap](docs/roadmap.md).
