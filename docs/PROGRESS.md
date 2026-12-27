# PROGRESS — s3-lsm

> Updated: 2026-12-27, code at commit `e7408f0`

## Goal

An LSM storage engine on object storage: rebuild an earlier local-disk LSM tree on
S3 conditional writes and measure what that costs. Original scope: SPEC.md.

## Done

- **Phase 0 spike** (2026-07-11, `7117b41`): conditional writes work on MinIO; GO.
  → docs/spike-conditional-writes.md
- **Phase 1** (2026-07-11, `57c898c`): put → MemTable → SSTable → manifest commit → get.
- **Phase 2** (2026-07-12, `f9ced8f`, hardened in `cdb9122`): deletes, compaction, delayed
  GC, bloom filter, range scan, optional batched WAL.
- **Phase A3** (2026-07-13, `b50e1fd`, `74bae37`): crash scan at every storage operation.
- **Phase A2** (2026-07-14, `e118039`): branches, restore, and a GC guard across branches.
- **Tests:** 90 collected. 72 run without Docker; 18 need MinIO. All 90 passed on
  2026-12-27. CI runs lint and the full suite.

## Decisions

- Accepted (2026-07-11): ADR-0001 row-block SSTables, ADR-0002 manifest commit.
- Implemented as defaults, not yet confirmed by the author: ADR-0003 delayed GC,
  ADR-0004 batched WAL, ADR-0005 branching and GC.
- The author's own rationale and interpretations are still marked in the ADRs and in
  FINDINGS.md.

## Not done

Real-S3 measurements, cost figures and engine benchmarks. Full list:
[FINDINGS, Limitations](FINDINGS.md#limitations).

## Environment notes

- MinIO `RELEASE.2025-04-08T15-41-24Z`, built from docker/minio/Dockerfile.
- Dev env is `.venv` + pip.
- No cloud credentials are used anywhere.
