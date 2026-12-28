# Roadmap

## Done

- **Phase 0 — Spike:** conditional-write feasibility on MinIO.
- **Phase 1 — Walking skeleton:** MemTable → SSTable → manifest commit → get, with
  crash-recovery and concurrent-commit tests.
- **Phase 2 — Read and write path:** deletes, compaction (tiered or leveled), delayed
  GC, bloom filter, range scan, optional batched WAL.
- **Phase A3 — Crash scan** at every storage operation (in-memory S3 model).
- **Phase A2 — Branches and restore**, with a GC guard across branches.
- **Read path and engine benchmark** (2026-12-28): range requests, manifest cache,
  commit retry limit with random waits, tiered vs leveled on local MinIO
  (FINDINGS 11–13).

## Not done (no date set)

- Real-S3 run: commit latency compared with MinIO
- Fix: two compactions at the same time can bring back a deleted key
- Block cache (a warm hit fetches its block every time)
- Cost per million writes against flush batch size
- Range scan and WAL benchmarks; larger data sizes
- Comparison with the earlier local-disk LSM tree

See [FINDINGS, Limitations](FINDINGS.md#limitations).

## Decisions (see docs/decisions/)

- ADR-0001 (row-block) and ADR-0002 (pointer + If-Match): accepted 2026-07-11.
- ADR-0003 (delayed GC), ADR-0004 (batched WAL, off by default) and ADR-0005
  (branching): accepted as implemented, 2026-12-27.
