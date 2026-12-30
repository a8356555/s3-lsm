# ADR-0006: Transactions — a version check per branch

> Status: **Accepted** — Option A, as implemented (2026-12-30)
> Date: 2026-12-30 · Relates to: ADR-0002 (manifest commit), ADR-0004 (WAL), ADR-0005 (branches)

## Context

One flush is atomic, and `flush(expected_seq=n)` refuses to commit if the branch moved
(FINDINGS, Finding 14). Three gaps were left for a caller who reads and writes several keys:

- Two `get` calls can see two versions, if someone commits between them.
- An automatic flush between two puts makes the first one visible alone.
- The caller has to combine the version check, the reads and the retry by hand.

## Options

**A. One version check for the whole branch.** Read one manifest, keep the writes in memory,
commit one SSTable if the branch is still at the start seq.
- Pros: uses the existing flush and commit. The manifest already holds the seq.
- Cons: any other commit is a conflict, also on other keys, a compaction or a GC.

**B. A check per key.** Remember the keys and ranges that were read. At the commit, look
whether a commit since the start wrote one of them.
- Pros: writers on separate keys would not reject each other.
- Cons: the manifest knows only the lowest and highest key of a file. An exact check has to
  read the files committed since the start, and compactions may have merged them already.
  Scans need a check for keys that did not exist when they ran.

**C. Locks.** A transaction takes a lock before it reads.
- Pros: no repeated work.
- Cons: a lock in object storage needs a time limit, a renewal and a rule for owners that
  died. Every lock is at least one more conditional write.

## Decision

**Accepted: Option A.** `Engine.transaction()` in `src/s3lsm/engine.py`.

- **Why per branch.** Every commit already has to win the one pointer of the branch
  (ADR-0002), and the check is one comparison on the manifest that the swap depends on. It
  can reject too much, but it cannot miss a conflict.
- **Compaction and GC count as commits.** Leaving them out would need a second number in the
  manifest that only data changes raise. That is a change of the file format, and it was not
  done. The price was measured: 50 of 250 attempts rejected with one writer and an engine
  that looks for a compaction after every step.
- **Buffered writes are flushed at the start, and the engine refuses writes while a
  transaction is open.** So there is only one place where unsaved writes can be, and nothing
  older can overwrite the commit later.
- **A commit without an answer stops the engine from writing** until the caller calls
  `flush()`, which finds out whether the swap took effect (Finding 18) or finishes it. It is
  not settled silently by the next call, because the caller has to know whether to run the
  block again.
- **The log is not used.** The writes become durable with the commit or not at all. With the
  log on, a transaction that writes empties it once more before its commit (Finding 24).
- **No automatic retry.** The block can contain anything, so only the caller knows whether
  it can run again.

## Measured

In-memory store, FINDINGS, Finding 24. With 1, 2, 4 and 8 writers on separate accounts, 200
committed transfers needed 200, 323, 552 and 955 attempts, and 8.03, 11.84, 19.09 and 31.90
requests per committed transfer.

## Reversal conditions

- Several writers on one branch are needed, and more attempts are rejected than committed. In
  the measurement that was the case from 4 writers on. First try one prefix per writer, or
  one engine that commits for all; then Option B.
- Compactions reject too many long transactions: add the second number to the manifest.

## Not decided here

Transactions over several branches, prefixes or buckets, and a way to settle an unknown
outcome from another process.
