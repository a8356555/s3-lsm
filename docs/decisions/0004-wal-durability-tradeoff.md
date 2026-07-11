# ADR-0004: WAL / durability trade-off on object storage

> Status: **PROPOSAL / Phase 2** (Phase 1 ships with NO WAL by design)
> Date: 2026-07-11 · Relates to: SPEC.md "必交付 ADR ④" and Phase 2 (the repo's headline trade-off)

## Context

On local disk, an LSM writes each mutation to a WAL before acking, for
crash-durability of un-flushed writes. On object storage, "one object per write"
is fatally expensive: at S3 PUT pricing (~$0.005 / 1k requests) and ~10 ms
metadata latency, per-write objects blow up both cost and per-write latency.

Phase 1 has **no WAL**: an un-flushed MemTable (and an un-committed flush) is
lost on crash — the crash test asserts exactly this (committed data survives,
the victim batch is simply absent, nothing corrupts). That is acceptable for a
walking skeleton but is the central durability question for Phase 2.

## Options

**A. Batched WAL object:** buffer mutations locally, flush the WAL as one object
every T ms / N writes. Durability granularity = the batch.
- Pros: amortizes PUT cost/latency over many writes; this is the Turbopuffer
  "~200 ms commit" / WarpStream shape.
- Cons: up to T ms of acked-but-not-durable writes lost on crash (unless ack is
  deferred to WAL flush).

**B. Defer ack until batch commit:** only ack a write once its batch WAL object
is durable. No data loss, but per-write latency floor = the batch commit latency.

**C. Local durable buffer in front (AutoMQ-style hybrid):** a small local WAL
(disk/EBS) fronts the object store; background upload. Recovers local durability
at the cost of a stateful local component.

## Leaning

No hard lean yet — this is precisely the trade-off the repo exists to *measure*
before deciding. Phase 3's `$/1M writes vs flush batch size` curve is the
evidence that should pick the point on the A↔B↔C spectrum. Provisional default
for Phase 2 spike: **A with a configurable batch window**, instrumented so the
cost/latency/durability-window triple is measurable.

## Reversal conditions

- FINDINGS cost curve shows batching gains saturate early → smaller batches.
- A target workload demands per-write durability → move toward B or C.

## Decision

`TODO(Alan): review at Phase 2 start — this is THE trade-off to defend. One-line rationale:`
