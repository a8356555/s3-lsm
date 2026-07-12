# Roadmap

> Aspirational items live here, never in the README as if done (overview
> anti-pattern list). Phase budgets are in weekends (SPEC.md).

## Done

- **Phase 0 — Spike:** conditional-write CAS feasibility on MinIO. GO ratified
  (Alan 2026-07-11). → docs/spike-conditional-writes.md
- **Phase 1 — Walking skeleton:** MemTable → SSTable (row blocks + zone map) →
  manifest CAS commit → get; crash-recovery + concurrent-commit tests.
- **Phase 2 — read/write path completion:** tombstone/delete; compaction
  (tiered + switchable leveled) + delayed-deletion GC (ADR-0003); per-SSTable
  bloom + zone-map + range scan; opt-in batched WAL (ADR-0004). Mechanism-tested
  (observable counters + mutation self-checks); **not yet benchmarked**.

## Next

- **Phase 3 — FINDINGS** (1 weekend, the value core)
  - commit-latency distribution MinIO vs **real S3** ($10 cost-capped human run)
  - read latency: manifest cache hit vs miss; zone-map pruning I/O savings
  - **hero artifact:** `$/1M writes vs flush batch size` dual-axis chart
  - tiered vs leveled amplification on object storage vs local LSMTree v1
  - contrast table: local LSMTree v1 vs s3-lsm (latency / throughput / cost / durability)

## Open decisions (see docs/decisions/)

- ADR-0001 (row-block) · ADR-0002 (pointer+If-Match) — **Accepted** (Alan 2026-07-11).
- ADR-0003 (delayed-deletion GC) · ADR-0004 (batched WAL) — default **implemented**
  in Phase 2, decision paragraph awaiting Alan's ratification.

## Cross-repo backlog trigger

- Add "evolved into s3-lsm →" note to LSMTree / ColumnStore READMEs (portfolio
  backlog) — Phase 1+2 now provide the concrete evolution story.
