# s3-lsm — a small storage engine that keeps its data in S3-style object storage

[![CI](https://github.com/a8356555/s3-lsm/actions/workflows/ci.yml/badge.svg)](https://github.com/a8356555/s3-lsm/actions/workflows/ci.yml)

**What it is.** The bottom layer of a database, written in Python: save, read,
delete and scan key-value pairs. Every file it writes goes to object storage
(S3-style) instead of a local disk. It is not a production database.

**Why that is hard.** Files in object storage cannot be edited in place. If the
program dies halfway through a save, or two writers save at once, data could be
lost or half-visible. Here, new data only becomes visible through one final step:
swapping a small pointer file, on the condition that nobody else changed it first.

**What the tests show:**

- **Crashes do not corrupt committed data.** 434 simulated crashes, one before every
  storage operation in 7 scripted workloads, each run with and without the optional
  log, broke 0 recovery rules (in-memory model of S3). A real process killed mid-save against MinIO, a local S3-compatible
  server, also left committed data readable. Writes not yet committed are lost by
  default; the log can recover them.
- **Only one writer wins each race.** 8 writers raced to swap one pointer; exactly
  one won in 30 of 30 rounds.
- **Sharing one pointer has a price.** When all 8 writers retry until they
  succeed, they need 2.6× as many attempts as there are writers.

**What is not shown:** it has never run on real S3, and there are no cost figures.
Details: [FINDINGS](docs/FINDINGS.md) · [limitations](docs/FINDINGS.md#limitations).

## Key numbers (local MinIO, not real S3)

| What | Result |
|---|---|
| Conditional writes ("write only if unchanged") behave as required | 7/7 checks pass on MinIO `RELEASE.2025-04-08` |
| Median latency, 1 KB object: write / read / successful conditional write | 10.7 / 4.4 / 9.7 ms |
| 8 writers, one attempt each (standalone spike loop, not the engine): exactly one winner | 30/30 rounds |
| 8 writers, retry until all succeed (standalone spike loop, not the engine) | 2.6× attempts; p99 720 ms for all 8 |
| Crash before every storage operation (in-memory model) | 434 crashes, 0 violations |

## Quickstart

```bash
docker compose up -d                       # MinIO on :9000 (pinned release)
python -m venv .venv && ./.venv/bin/pip install -e '.[dev]'
./.venv/bin/pytest -q                       # 93 tests; 18 of them need MinIO
./.venv/bin/python spikes/conditional_write_spike.py   # reproduce Phase 0 numbers
```

```python
from s3lsm import Engine, EngineConfig
e = Engine.open(EngineConfig(bucket="demo", prefix="quickstart"))
e.put("k", "v"); e.flush()                  # MemTable → SSTable on MinIO → atomic commit
assert e.get("k") == b"v"                    # read via manifest → SSTable
```

## How it works

```
put(k,v) → MemTable ──flush──▶ SSTable object (row blocks + per-block zone map)
                                     │
                          write immutable manifest object
                                     │
                    compare-and-swap (CAS) the CURRENT pointer  (If-Match / If-None-Match)
                                     │
get(k) ◀── MemTable, then live SSTables newest→oldest via CURRENT
```

**Also built** (correctness-tested, not benchmarked): deletes · compaction
(tiered, switchable to leveled) · bloom filters and range scan · delayed-deletion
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

Not done: real-S3 measurements, a cost curve, and compaction benchmarks. See
[limitations](docs/FINDINGS.md#limitations) and the [roadmap](docs/roadmap.md).
