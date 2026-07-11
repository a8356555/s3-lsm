# Roadmap

> Aspirational items live here, never in the README as if done (overview
> anti-pattern list). Phase budgets are in weekends (SPEC.md).

## Done

- **Phase 0 — Spike:** conditional-write CAS feasibility on MinIO. GO recommended
  (final call `TODO(Alan)`). → docs/spike-conditional-writes.md
- **Phase 1 — Walking skeleton:** MemTable → SSTable (row blocks + zone map) →
  manifest CAS commit → get; crash-recovery + concurrent-commit tests.

## Next

- **Phase 2 — read/write path completion** (1–2 weekends)
  - tombstone + delete
  - compaction (tiered first; leveled as a switchable strategy for comparison) →
    forces ADR-0003 (orphan cleanup / delayed deletion)
  - read path: bloom filter per SSTable + zone-map pruning + range scan
  - WAL / durability trade-off → ADR-0004 (the repo's headline decision)
- **Phase 3 — FINDINGS** (1 weekend, the value core)
  - commit-latency distribution MinIO vs **real S3** ($10 cost-capped human run)
  - read latency: manifest cache hit vs miss; zone-map pruning I/O savings
  - **hero artifact:** `$/1M writes vs flush batch size` dual-axis chart
  - tiered vs leveled amplification on object storage vs local LSMTree v1
  - contrast table: local LSMTree v1 vs s3-lsm (latency / throughput / cost / durability)

## Open decisions (see docs/decisions/)

All four ADRs currently carry a `TODO(Alan)` decision line:
- ADR-0001 SSTable layout (row-block default) · ADR-0002 commit protocol
  (pointer+If-Match default) · ADR-0003 orphan cleanup (Phase 2) · ADR-0004
  WAL/durability (Phase 2).

## Cross-repo backlog trigger

- Add "evolved into s3-lsm →" note to LSMTree / ColumnStore READMEs once Phase 1
  is reviewed (portfolio backlog).
