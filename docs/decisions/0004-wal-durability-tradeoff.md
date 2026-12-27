# ADR-0004: WAL / durability trade-off on object storage

> Status: **PROPOSAL — Option A (batched WAL) implemented opt-in in Phase 2; awaiting Alan's decision**
> Date: 2026-07-11 (updated 2026-07-12) · Relates to: SPEC.md "必交付 ADR ④", ADR-0002, Phase 2 (the repo's headline trade-off)

## Implemented in Phase 2 (provisional default; Alan ratifies below)

Option A (batched WAL object) is now implemented, **opt-in** via
`EngineConfig.durability="batched_wal"` (default `"none"` preserves Phase 1):
- `put`/`delete` append to a batch; a full batch (`wal_batch_size` ops) is
  written as one immutable WAL object. Durability granularity = the batch.
- `Engine.open` replays live WAL objects into the MemTable (crash recovery).
- WAL is retired (deleted) after the SSTable commit — safe because only `open`
  reads it; no live reader holds it (contrast ADR-0003's delayed SSTable deletion).
- **Demonstrated win:** `test_crash_recovery_wal.py` SIGKILLs at the exact seam
  where Phase 1 loses the batch (SSTable written, manifest not committed) and
  shows the batch is **recovered** from the WAL. The durability window is
  `wal_batch_size` ops; its cost and latency were not measured.
- Options B (defer-ack) and C (local buffer) are not implemented.

**Resurrection guard (verifier hardening 2026-07-12):** replay could, in
principle, resurrect superseded data if a stale WAL object (one already made
durable in a committed SSTable) survived and were replayed. This is unreachable
in normal operation (retire deletes such objects) but previously relied on an
*implicit* contract (zero-padded seq + lexicographic list + in-order retire). It
is now made explicit: the manifest persists `flushed_wal_seq` (the WAL high-water
made durable by each flush), the WAL writer's sequence is strictly monotonic
across restarts (seeded above `flushed_wal_seq`), and `replay` **skips and warns
on** any WAL object with `seq <= flushed_wal_seq`. Mutation-tested: disabling the
skip resurrects a planted stale value (`test_wal.py`).

## Context

On local disk, an LSM writes each mutation to a WAL before acking, for
crash-durability of un-flushed writes. On object storage, "one object per write"
means one paid PUT request and one network round trip per write, which raises
both cost and per-write latency.

Phase 1 has **no WAL**: an un-flushed MemTable (and an un-committed flush) is
lost on crash — the crash test asserts exactly this (committed data survives,
the victim batch is simply absent, nothing corrupts). That is acceptable for a
walking skeleton but is the central durability question for Phase 2.

## Options

**A. Batched WAL object:** buffer mutations locally, flush the WAL as one object
every T ms / N writes. Durability granularity = the batch.
- Pros: amortizes PUT cost/latency over many writes.
- Cons: up to T ms of acked-but-not-durable writes lost on crash (unless ack is
  deferred to WAL flush).

**B. Defer ack until batch commit:** only ack a write once its batch WAL object
is durable. No data loss, but per-write latency floor = the batch commit latency.

**C. Local durable buffer in front (hybrid):** a small local WAL
(disk/EBS) fronts the object store; background upload. Recovers local durability
at the cost of a stateful local component.

## Leaning

No hard lean yet — this is precisely the trade-off the repo exists to *measure*
before deciding. The cost curve that was meant to pick a point between A, B and C
was not measured. What the code has today: **A with a configurable batch size in
operations** (no time limit), off by default.

## Reversal conditions

- FINDINGS cost curve shows batching gains saturate early → smaller batches.
- A target workload demands per-write durability → move toward B or C.

## Decision

`TODO(Alan)`: one-line rationale.
