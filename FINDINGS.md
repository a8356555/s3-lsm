# FINDINGS — s3-lsm

> **How to read this file:** the agent fills in *raw numbers, tables, and the
> experimental setup*. Every **interpretation** — what a number *means*, why it
> is surprising, and which production system it explains — is marked
> `TODO(Alan)` and must be written by Alan by hand (portfolio iron rule: the
> defence comes from writing the interpretation yourself). Each finding must, per
> the overview surprise rule, name a production system it explains or challenges.

> Status after Phase 0 + Phase 1: raw data below is **local MinIO only**. No
> real-S3 numbers yet (deferred to a $10 human-run). Treat all latencies as a
> lower bound / mechanism check, not a prediction of S3.

---

## Finding 1 — Conditional-write CAS actually works, and is version-gated

**Raw data** (docs/spike-conditional-writes.md, [`spike-raw-results.json`](docs/spike-raw-results.json)):
- MinIO `RELEASE.2025-04-08T15-41-24Z`: all 7 CAS capability checks pass
  (If-None-Match fresh→200, existing→412; If-Match correct→200, stale→412;
  losing write did not mutate the object).
- botocore `1.35.99` exposes `IfNoneMatch`/`IfMatch` as native params.

**Surprise class:** ☐ counter-intuitive number ☐ unmeasured trade-off
☑ "explains why system X is designed that way"

**Production-system hook (fill in):**
`TODO(Alan): connect to Iceberg snapshot commit / S3 Tables pushing CAS into the storage layer / "why nobody built a DB on S3 before 2024 CAS primitives". Your words.`

**Interpretation:** `TODO(Alan)`

---

## Finding 2 — Latency profile of the primitives (1 KB object, loopback)

**Raw data** (1000 iters/op, ms):

| Op | p50 | p90 | p99 | p99.9 | max |
|---|---|---|---|---|---|
| PUT (overwrite) | 10.72 | 13.70 | 25.17 | 36.57 | 68.57 |
| GET | 4.41 | 5.91 | 10.98 | 15.22 | 53.93 |
| CAS success (If-None-Match) | 9.70 | 13.45 | 26.24 | 99.82 | 123.74 |
| CAS conflict (→412) | 6.85 | 9.39 | 20.28 | 42.20 | 89.97 |

Observations (facts only): a successful CAS ≈ a plain PUT; a *rejected* CAS is
cheaper than a successful one (412 short-circuits before a durable body write);
GET ≈ half of PUT at every percentile.

**Production-system hook (fill in):**
`TODO(Alan): the ~10ms metadata floor and its relation to Turbopuffer's documented ~10ms consistent-read floor. Note our loopback p50 ≈ real-S3 p50 is a coincidence; the divergence you EXPECT on real S3 is the interesting bit.`

**Interpretation + the real-S3 re-run you still owe:** `TODO(Alan)`

---

## Finding 3 — Cost of the single-writer commit point (contention)

**Scope of these numbers (honesty note):** the amplification/latency figures
below are measured on the **spike's** standalone CAS loop
(`spikes/conditional_write_spike.py`), *not* the product `ManifestStore.commit`
path. The product path is **correctness-tested at 4 writers** (no lost update +
a real CAS retry, `test_concurrent_commit.py`), **not benchmarked**. Do not cite
these as product commit-throughput numbers.

**Raw data** (8 writers, 30 rounds, single CURRENT pointer, spike loop):
- Safety invariant: single-attempt against a shared etag → **exactly one winner
  every round** (30/30).
- Realistic (retry-to-success): all writers commit, `seq` conserved (30/30);
  **attempt amplification = 2.61×** (8 writers → ~20.9 total CAS attempts, range
  16–29); time for all 8 to serialize through the one pointer: p50 = 346.9 ms,
  p99 = 719.9 ms.

**Surprise class:** ☑ unmeasured trade-off curve (commit throughput vs writer count)

**Production-system hook (fill in):**
`TODO(Alan): the single-writer commit bottleneck → Turbopuffer's ~200ms commit vs 20ms, Iceberg single-writer snapshot commit. What does 2.6x amplification at 8 writers imply for a real workload? Extrapolate honestly to real-S3 RTT.`

**Interpretation:** `TODO(Alan)`

---

## Finding 4 — Crash recovery: committed state is never corrupted by a mid-flush crash

**Raw data** (test_crash_recovery.py, real subprocess SIGKILL'd at the
after-sstable-put seam):
- child died by signal (`returncode == -SIGKILL`);
- the victim SSTable object is physically present in the bucket (crash happened
  after the PUT) but is **not** referenced by CURRENT (seq stays at the baseline);
- a fresh Engine reads the committed baseline; the un-committed batch is absent.

**Production-system hook (fill in):**
`TODO(Alan): "un-referenced object = does not exist" as the recovery invariant, and how the absence of a WAL (ADR-0004) makes the un-committed batch a real data-loss window. Which systems accept this window and which don't?`

**Interpretation:** `TODO(Alan)`

---

## Deferred to later phases (data not yet collected)

- Read-path zone-map pruning I/O savings on range scans (Phase 2 adds range scan).
- `$/1M writes vs flush batch size` **hero curve** (Phase 3) — the artifact for the README first screen.
- Tiered vs leveled read/write amplification on object storage vs local LSMTree v1 (Phase 2/3).
- MinIO vs **real S3** commit-latency distribution (needs the $10 human run).

## Retrospective (write at the end of each phase)

`TODO(Alan): "if I redid this, I'd change ___". One entry per phase.`
