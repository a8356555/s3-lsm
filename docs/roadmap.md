# Roadmap

## Done

- **Phase 0 — Spike:** conditional-write feasibility on MinIO.
- **Phase 1 — Walking skeleton:** MemTable → SSTable → manifest commit → get, with
  crash-recovery and concurrent-commit tests.
- **Phase 2 — Read and write path:** deletes, compaction (tiered or leveled), delayed
  GC, bloom filter, range scan, optional batched WAL.
- **Phase A3 — Crash scan** at every storage operation (in-memory S3 model).
- **Phase A2 — Branches and restore**, with a GC guard across branches.

## Not done (no date set)

- Real-S3 run: commit latency compared with MinIO
- Read latency with and without a manifest cache (the engine has no manifest cache)
- Cost per million writes against flush batch size
- Tiered vs leveled read and write amplification
- Comparison with the earlier local-disk LSM tree

See [FINDINGS, Limitations](FINDINGS.md#limitations).

## Decisions (see docs/decisions/)

- ADR-0001 (row-block) and ADR-0002 (pointer + If-Match): accepted 2026-07-11.
- ADR-0003 (delayed GC), ADR-0004 (batched WAL) and ADR-0005 (branching): implemented
  as defaults, not yet confirmed by the author.
