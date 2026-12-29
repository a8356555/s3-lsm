# PROGRESS — s3-lsm

> Updated: 2026-12-29, branch `fix/level-order-and-layout` (not merged), on top of `main`
> at `335e079`

## Goal

An LSM storage engine on object storage: rebuild an earlier local-disk LSM tree on
S3 conditional writes and measure what that costs.

## Done

- **Phase 0 spike** (2026-07-11, `7117b41`): conditional writes work on MinIO; GO.
  → docs/spike-conditional-writes.md
- **Phase 1** (2026-07-11, `57c898c`): put → MemTable → SSTable → manifest commit → get.
- **Phase 2** (2026-07-12, `f9ced8f`, hardened in `cdb9122`): deletes, compaction, delayed
  GC, bloom filter, range scan, optional batched WAL.
- **Phase A3** (2026-07-13, `b50e1fd`, `74bae37`): crash scan at every storage operation.
- **Phase A2** (2026-07-14, `e118039`): branches, restore, and a GC guard across branches.
- **Restore check** (2026-12-27): `restore` and `branch(from_snapshot=…)` refuse a
  snapshot whose SSTables GC has deleted (FINDINGS F-A2-4).
- **Read path and benchmark** (2026-12-28): range requests, manifest cache, commit
  retry limit, `benchmarks/engine_bench.py` (FINDINGS 11–13).
- **Correctness fixes and experiments** (2026-12-29): five bugs and three related ones
  fixed, each with a test that failed first (FINDINGS 18); SSTable format `S3L3` with
  CRC32 checksums, old format rejected; `flush(expected_seq=…)`; crash scan extended
  to 562 crashes and 562 lost replies over 10 workloads; `benchmarks/experiments.py`
  (FINDINGS 14–17). All on the in-memory model of S3.
- **Order of files, format check, two experiments** (2026-12-29): leveled compaction no
  longer returns old values (FINDINGS 19), three related fixes for restore and for a change
  of strategy, a newer `format_version` is refused (FINDINGS 22), the crash scan covers a
  leveled workload down to level 2 (797 crashes, 797 lost replies over 11 workloads),
  experiments on small files and key order (FINDINGS 20, 21), and the request and byte
  counts of FINDINGS 11 and 13 measured again on MinIO.
- **Tests:** 297 collected. 278 run without Docker; 19 need MinIO. All 297 passed with
  MinIO running on 2026-12-29.
  CI runs lint and the full suite.

## Decisions

- Accepted (2026-07-11): ADR-0001 row-block SSTables, ADR-0002 manifest commit.
- Accepted as implemented (2026-12-27): ADR-0003 delayed GC, ADR-0004 batched WAL
  (off by default), ADR-0005 branching and GC.
- The rationale in the ADRs and the interpretations in FINDINGS.md are design notes
  derived from the code, tests and measurements in this repo.

## Not done

Real-S3 measurements, a measured bill, a block cache, orphan cleanup, and a MinIO run
of the 2026-12-29 work. The latency in FINDINGS 11–13 is from before the checksum format.
Old manifests are never deleted. Leveled compaction below level 1 never ran on MinIO.
Full list:
[FINDINGS, Limitations](FINDINGS.md#limitations).

## Environment notes

- MinIO `RELEASE.2025-04-08T15-41-24Z`, built from docker/minio/Dockerfile.
- Dev env is `.venv` + pip.
- No cloud credentials are used anywhere.
