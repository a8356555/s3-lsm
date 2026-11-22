# s3-lsm — an object-storage-native LSM storage engine

[![CI](https://img.shields.io/badge/CI-pytest%20%2B%20ruff-informational)](.github/workflows/ci.yml)
[![phase](https://img.shields.io/badge/status-Phase%200--2%20done-brightgreen)](docs/phases/phase-2-plan.md)

> **Proposition.** My 2025 [LSMTree](https://github.com/a8356555/LSMTree) assumed
> a local disk. Hardware research says that assumption expired (NVMe latency
> stalled, network got ~10× faster, S3 became the cheapest *and* most durable
> tier). So v2 rebuilds the engine on object storage — and measures the price.
>
> **What is proven so far (Phase 0 + 1), with numbers.** Atomic manifest commit
> — the essence of the Iceberg snapshot mechanism — can be built directly on S3
> conditional writes. On a pinned MinIO, the CAS contract holds, a mid-flush
> crash never corrupts committed state, and **the single-writer commit point
> costs a measurable 2.6× CAS-attempt amplification at 8 concurrent writers**.
> Full data and interpretation: **[FINDINGS.md](docs/FINDINGS.md)**.

## Key numbers (local MinIO — a lower bound, not real S3)

| What | Result |
|---|---|
| CAS capability (If-None-Match / If-Match) | 7/7 checks pass on MinIO `RELEASE.2025-04-08` |
| PUT / GET / CAS-success p50 (1 KB) | 10.7 / 4.4 / 9.7 ms |
| "exactly one commit winner" invariant | holds 30/30 rounds (8 writers) |
| commit under 8-way contention | all commit; 2.6× attempt amplification; p99 720 ms |
| crash mid-flush | committed data intact; orphan SSTable unreferenced; 0 corruption |

> These are loopback numbers to prove the *mechanism*. The real-S3 run (research
> puts S3 metadata p50 ≈ 10 ms) is gated behind a $10 cost cap and left to a
> human operator. The Phase 3 hero chart — `$/1M writes vs flush batch size` — is
> [on the roadmap](docs/roadmap.md), not yet built.

## Quickstart

```bash
docker compose up -d                       # MinIO on :9000 (pinned image)
python -m venv .venv && ./.venv/bin/pip install -e '.[dev]'
./.venv/bin/pytest -q                       # 26 tests: unit + crash + concurrency
./.venv/bin/python spikes/conditional_write_spike.py   # reproduce Phase 0 numbers
```

```python
from s3lsm import Engine, EngineConfig
e = Engine.open(EngineConfig(bucket="demo", prefix="quickstart"))
e.put("k", "v"); e.flush()                  # MemTable → SSTable on MinIO → CAS commit
assert e.get("k") == b"v"                    # read via manifest → SSTable
```

## How it works (Phase 1 walking skeleton)

```
put(k,v) → MemTable ──flush──▶ SSTable object (row blocks + per-block zone map)
                                     │
                          write immutable manifest object
                                     │
                    CAS-swap CURRENT pointer  (If-Match / If-None-Match)
                                     │
get(k) ◀── MemTable, then live SSTables newest→oldest via CURRENT
```

**Phase 2 adds** (mechanism-tested, not yet benchmarked — numbers are Phase 3):
delete/tombstones · compaction (tiered + switchable leveled) · per-SSTable bloom
filter + range scan · delayed-deletion GC ([ADR-0003](docs/decisions/0003-orphan-object-cleanup.md))
· opt-in batched WAL that recovers the batch Phase 1 loses on a mid-flush crash
([ADR-0004](docs/decisions/0004-wal-durability-tradeoff.md)).

- Commit protocol: [ADR-0002](docs/decisions/0002-manifest-commit-protocol.md)
- SSTable layout: [ADR-0001](docs/decisions/0001-sstable-layout.md)
- Interface contracts + test plans: [phase-1](docs/phases/phase-1-plan.md) · [phase-2](docs/phases/phase-2-plan.md)
- Feasibility spike: [docs/spike-conditional-writes.md](docs/spike-conditional-writes.md)

## Non-goals

This is **not** a production database. Explicitly out of scope:

- Not yet built (Phase 3): real-S3 measurement + the hero cost curve
  (see [roadmap](docs/roadmap.md)).
- **Columnar SSTable layout.** This repo's thesis is object-storage *physics*
  (commit protocol, request cost, immutable compaction), not scan performance;
  the OLAP read-path story is carried by
  [ColumnStore v1](https://github.com/a8356555/ColumnStore). SSTables are
  row-block, by decision ([ADR-0001](docs/decisions/0001-sstable-layout.md)).
- Never: distributed compaction, cross-key transactions, Iceberg wire
  compatibility, secondary indexes.
- No performance claim is made without a number and a reproduction command. The
  numbers above are MinIO-on-loopback and labelled as such.
