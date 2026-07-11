# ADR-0001: SSTable on-object layout — row-block vs columnar

> Status: **PROPOSAL** (Phase 1 default implemented; final call is Alan's)
> Date: 2026-07-11 · Relates to: SPEC.md "必交付 ADR ①"

## Context

One SSTable == one immutable object. The layout determines read cost (how much
of an object we must fetch/scan to answer a `get`) and, on object storage, the
request/byte-transfer bill. The two heritage repos pull in opposite directions:
LSMTree (write path) is row-oriented; ColumnStore (read path) is columnar.

## Options

**A. Row-oriented KV blocks + per-block zone map** (implemented in Phase 1)
- Each block is a run of `(key,value)` entries; the block index carries
  `[min_key, max_key]` per block (zone map) for pruning.
- Pros: dead-simple; matches point-`get`; one small object range answers a key;
  directly inherits the LSMTree v1 mental model.
- Cons: no columnar projection pushdown; range scans over a subset of "columns"
  read whole rows; poor for analytical/wide-row workloads.

**B. Columnar (PAX / Parquet-like) within the object**
- Values decomposed into column chunks with their own zone maps / encodings.
- Pros: projection + predicate pushdown, better compression, aligns with the
  ColumnStore read-path thesis and with what S3-native analytical engines do.
- Cons: much more machinery (schema, encodings, chunk index); overkill for a
  point-`get` walking skeleton; premature before we can measure a scan workload.

## Leaning

Row-block for Phase 1 (chosen default). It is the smallest thing that exercises
the object-storage physics the repo is actually about (commit protocol, request
cost, immutability) without spending the Phase-1 budget on a columnar encoder.
Columnar is the natural Phase 2/3 experiment once range-scan + a real read
workload exist to measure against.

## Reversal conditions (revisit if any hold)

- A target workload does range scans / column projection, not point gets.
- FINDINGS shows per-`get` byte-transfer dominated by reading unwanted value
  bytes (row format's structural cost).
- We want an apples-to-apples read-amplification comparison vs ColumnStore v1.

## Decision

`TODO(Alan): review — accept row-block for Phase 1 / defer columnar to Phase N / other. One-line rationale:`
