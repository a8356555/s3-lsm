# PROGRESS — s3-lsm

> Updated: 2026-07-12

## Goal

Object-storage-native LSM engine (v2 of local-disk LSMTree). Prove the
hardware-thesis by rebuilding on S3 conditional writes and measuring the cost.
Authoritative scope: SPEC.md.

## Done

- [x] **Phase 0 spike** — conditional-write CAS feasibility on MinIO.
  GO recommended (final go/no-go `TODO(Alan)`). → docs/spike-conditional-writes.md
- [x] **Phase 1 walking skeleton** — put → MemTable → SSTable → manifest CAS
  commit → get. 26 tests green (unit + crash-recovery via real SIGKILL +
  concurrent-commit). 93% coverage on src/s3lsm.
- [x] SPEC.md, 4 ADRs (proposals, decisions `TODO(Alan)`), FINDINGS.md skeleton
  (interpretations `TODO(Alan)`), README first-screen, roadmap, CI, ruff.
- [x] **Phase 2** — tombstone/delete; compaction (tiered + switchable leveled) +
  delayed-deletion GC (ADR-0003); per-SSTable bloom + zone-map + range scan;
  opt-in batched WAL (ADR-0004) recovering the batch Phase 1 loses. **62 tests
  green**; every new mechanism has an observable counter + a passing mutation
  self-check (bloom / compaction-read / scan-prune / WAL-replay all caught).

## Ratified by Alan (2026-07-11)

- [x] Spike go/no-go = **GO** (conditional on a real-S3 re-verification in Phase 2)
- [x] ADR-0001 = **Accepted** (row-block; columnar moved to README Non-goals)
- [x] ADR-0002 = **Accepted** (unique-key manifest + CURRENT pointer / If-Match)

## Awaiting Alan (human-only, per portfolio iron rule)

- [ ] Rewrite the ADR-0001 / ADR-0002 Decision paragraphs in his own words
  (`TODO(Alan)` markers left in place) before publishing
- [ ] Ratify ADR-0003 (delayed-deletion GC) / ADR-0004 (batched WAL) decisions —
  defaults implemented in Phase 2, decision paragraphs left `TODO(Alan)`
- [ ] FINDINGS interpretation + production-system hooks (all `TODO(Alan)`,
  incl. Phase 2 findings 5–8 whose numbers come in Phase 3)
- [ ] Phase 1 + Phase 2 defence-question self-test (overview §面試防守清單)

## Next (not started)

- [ ] **Phase 3** — real-S3 measurement ($10 cap), hero chart
  (`$/1M writes vs flush batch size`), tiered-vs-leveled amplification,
  v1-vs-v2 contrast, writeup. → docs/roadmap.md

## Environment notes

- MinIO pinned `RELEASE.2025-04-08T15-41-24Z` (docker-compose); confirmed to
  support If-None-Match / If-Match.
- Dev env is `.venv` + pip (pyproject is uv-compatible; switch is trivial).
- No cloud credentials used anywhere; real-S3 run deferred to a human operator.
