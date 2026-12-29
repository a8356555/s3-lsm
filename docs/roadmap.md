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

- **Correctness fixes and experiments** (2026-12-29): five bugs fixed (GC grace across
  branches, SSTable checksums, a commit with a lost reply, two in restore), the crash
  scan extended with restore workloads and a lost-reply fault, an optional version
  check on flush, and four experiments in requests and bytes (FINDINGS 14–18).

## Not done (no date set)

- Real-S3 run: commit latency compared with MinIO
- The fixes and experiments of 2026-12-29 on MinIO (they ran on the in-memory model)
- Engine benchmark with the checksum format (FINDINGS 11–13 predate it)
- Block cache (a warm hit fetches its block every time)
- Cost per million writes against flush batch size
- Latency of range scans and of the WAL; larger data sizes
- Cleanup of orphan objects and old manifests
- A call for a full compaction, so that tombstones can be dropped on request
- Conflict detection per key (the version check is per branch)
- Checksums for manifests, pointers and WAL objects; repair of a damaged SSTable
- A commit with a lost reply across a process restart
- Crash scan with two branches, a clock, and damaged bytes
- Comparison with the earlier local-disk LSM tree

See [FINDINGS, Limitations](FINDINGS.md#limitations).

## Decisions (see docs/decisions/)

- ADR-0001 (row-block) and ADR-0002 (pointer + If-Match): accepted 2026-07-11.
- ADR-0003 (delayed GC), ADR-0004 (batched WAL, off by default) and ADR-0005
  (branching): accepted as implemented, 2026-12-27. ADR-0003, 0004 and 0005 updated
  2026-12-29 for the GC grace, restore and WAL changes.
