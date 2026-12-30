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

- **Transactions** (2026-12-30): several reads and writes with one commit, checked per branch,
  and what the check costs with 1 to 8 writers (FINDINGS 24).
- **Split output** (2026-12-30): leveled compaction can cut its output into files of a target
  size, and the cost of 1 to 10,000 files is measured (FINDINGS 23).
- **Order of files, format check, two more experiments** (2026-12-29): leveled compaction
  no longer returns old values, a newer manifest format is refused, the crash scan reaches
  level 2, and small files and key order are measured (FINDINGS 19–22).
- **Correctness fixes and experiments** (2026-12-29): five bugs fixed (GC grace across
  branches, SSTable checksums, a commit with a lost reply, two in restore), the crash
  scan extended with restore workloads and a lost-reply fault, an optional version
  check on flush, and four experiments in requests and bytes (FINDINGS 14–18).

## Not done (no date set)

- Real-S3 run: commit latency compared with MinIO
- Leveled compaction below level 1 and split output on MinIO, and a benchmark that reaches it
- Compaction that takes only the files that hold a changed key (FINDINGS 23)
- The fixes and experiments since 2026-12-29 on MinIO (they ran on the in-memory model)
- Latency with the checksum format (FINDINGS 11–13: counts are current, latency predates it)
- Block cache (a warm hit fetches its block every time)
- Cost per million writes against flush batch size (WAL PUTs per million writes are counted)
- Latency of range scans and of the WAL; larger data sizes
- Cleanup of orphan objects
- Cleanup of old manifests (98.8% of the bucket with a flush every 10 rows, FINDINGS 20)
- A call for a full compaction, so that tombstones can be dropped on request
- Conflict detection per key (the version check is per branch, also for transactions)
- Transactions that a compaction or GC does not reject (needs a new field in the manifest)
- Transactions with engines that run at the same time, and their latency
- Checksums for manifests, pointers and WAL objects; repair of a damaged SSTable
- A commit with a lost reply across a process restart, also for transactions
- Crash scan with two branches, a clock, and damaged bytes
- Comparison with the earlier local-disk LSM tree

See [FINDINGS, Limitations](FINDINGS.md#limitations).

## Decisions (see docs/decisions/)

- ADR-0001 (row-block) and ADR-0002 (pointer + If-Match): accepted 2026-07-11.
- ADR-0003 (delayed GC), ADR-0004 (batched WAL, off by default) and ADR-0005
  (branching): accepted as implemented, 2026-12-27. ADR-0003, 0004 and 0005 updated
  2026-12-29 for the GC grace, restore and WAL changes.
- ADR-0006 (transactions, checked per branch): accepted as implemented, 2026-12-30.
