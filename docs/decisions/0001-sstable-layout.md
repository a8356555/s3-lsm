# ADR-0001: SSTable on-object layout — row-block vs columnar

> Status: **Accepted** (row-block; ratified by Alan 2026-07-11)
> Date: 2026-07-11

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
  ColumnStore read-path thesis.
- Cons: much more machinery (schema, encodings, chunk index); overkill for a
  point-`get` walking skeleton; premature before we can measure a scan workload.

## Leaning

Row-block. It is the smallest thing that exercises the object-storage physics the
repo is actually about (commit protocol, request cost, immutability) without
spending budget on a columnar encoder.

## Reversal conditions (revisit if any hold)

- The repo's thesis changes from object-storage physics to scan performance.
- A target workload does range scans / column projection, not point gets.
- FINDINGS shows per-`get` byte-transfer dominated by reading unwanted value
  bytes (row format's structural cost).

## Decision

**Accepted: row-block layout.** Columnar is a README non-goal, not a later phase.

- **What the code does.** `encode_sstable` packs sorted `(key, flag, value)` entries
  into blocks of about 4 KB (`block_size=4096`, `src/s3lsm/config.py`). Each block
  has an index entry with its first and last key, and each SSTable has one bloom
  filter (`src/s3lsm/sstable.py`).
- **Why it fits.** The engine's interface is key-value: `put`, `get`, `delete` and
  `scan` over a key range. Values are opaque bytes with no schema, so there are no
  columns for a columnar layout to select. The tests and findings in this repo are
  about commit, crash recovery and GC, and none of them depends on the layout
  inside a block.
- **Cost.** No per-column compression and no way to read part of a value.
- **Where the code differs from Option A above.** Option A says one small object
  range answers a key. That is true once the SSTable's index and bloom filter are
  cached; the first read of an SSTable needs one or two more requests for them
  (`SSTableReader.open_ranged`, `src/s3lsm/sstable.py`). Until 2026-12-28 the engine
  downloaded whole SSTables. The layout did not have to change: the footer is at the
  end and the manifest already stores each object's size.
- **When to change.** See the reversal conditions above.
