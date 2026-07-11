# Phase 0 Spike — S3 Conditional-Write (CAS) Feasibility

> Status: complete · Owner: Alan · Executor: Claude Code agent session (2026-07-11)
> Raw data: [`spike-raw-results.json`](./spike-raw-results.json) · Reproduce: `python spikes/conditional_write_spike.py --iters 1000 --writers 8 --rounds 30`
> **Throwaway code** (`spikes/conditional_write_spike.py`) — not promoted to `src/`.

## Question this spike answers

Can we build an object-storage-native atomic manifest commit (the essence of the
Iceberg snapshot mechanism) on top of S3 `PUT If-None-Match` / `PUT If-Match`?
Concretely (SPEC.md Phase 0):

1. Do the CAS preconditions behave per the S3 contract **on the MinIO version we run**?
2. Can two concurrent writers race to commit one manifest pointer, with **exactly one** winning?
3. What do PUT/GET/CAS latency distributions and CAS-retry cost look like?

## Environment

| Item | Value |
|---|---|
| MinIO image | `minio/minio:RELEASE.2025-04-08T15-41-24Z` (docker-compose, loopback) |
| Client | boto3 `1.35.99` / botocore `1.35.99`, `endpoint_url=http://localhost:9000` |
| Object size | 1024 B (manifest-pointer sized) |
| Sample sizes | latency: 1000 iters/op · concurrency: 8 writers × 30 rounds |
| Retries | botocore `max_attempts=1` (we drive/measure retries ourselves) |

> **Load-bearing caveat:** everything below runs against MinIO on loopback.
> Absolute latencies are a **lower bound / mechanism check**, not a prediction of
> real S3 (background research puts S3 metadata p50 ≈ 10 ms, i.e. our loopback
> p50 and real-S3 p50 happen to be similar by coincidence, but the tail and the
> commit-serialization cost will diverge). Real-S3 measurement is deferred to a
> human operator under the $10 cost cap (SPEC.md).

## A. Capability probe — does MinIO honour the CAS contract?

All seven checks passed on the pinned MinIO version. **This is itself a spike
finding**: conditional writes are version-gated, and `RELEASE.2025-04-08` is new
enough. botocore `1.35.99` exposes `IfNoneMatch` / `IfMatch` as native
`put_object` params — **no header-injection workaround was needed.**

| Check | Result |
|---|---|
| `put_object` model exposes `IfNoneMatch` | ✅ |
| `put_object` model exposes `IfMatch` | ✅ |
| `If-None-Match: *` on fresh key → 200 | ✅ |
| `If-None-Match: *` on existing key → 412 `PreconditionFailed` | ✅ |
| `If-Match: <correct etag>` → 200 | ✅ |
| `If-Match: <stale etag>` → 412 `PreconditionFailed` | ✅ |
| Rejected writes did **not** mutate the object (final value = winner's) | ✅ |

## B. Latency profile (1 KB object, 1000 iters, loopback — ms)

| Op | p50 | p90 | p99 | p99.9 | max | mean |
|---|---|---|---|---|---|---|
| PUT (overwrite) | 10.72 | 13.70 | 25.17 | 36.57 | 68.57 | 11.59 |
| GET | 4.41 | 5.91 | 10.98 | 15.22 | 53.93 | 4.85 |
| CAS success (`If-None-Match` fresh key) | 9.70 | 13.45 | 26.24 | 99.82 | 123.74 | 10.93 |
| CAS conflict (`If-None-Match` existing → 412) | 6.85 | 9.39 | 20.28 | 42.20 | 89.97 | 7.78 |

Raw observations (no interpretation — that is Alan's, see FINDINGS.md):
- A **successful** CAS PUT costs about the same as a plain PUT (9.7 vs 10.7 p50).
- A **rejected** CAS costs less than a successful one (6.9 vs 9.7 p50) — a 412
  short-circuits before the object body is durably written.
- GET is roughly half the cost of PUT at every percentile.

## C. Concurrency race — the atomic-commit invariant

Two models, both with 8 writers contending on a single pointer object, 30 rounds.

### C1. Single-attempt against a shared etag (safety invariant)

All writers capture the **same** initial etag, then a `threading.Barrier`
releases them to fire one CAS `PUT If-Match=<that etag>` simultaneously.

- **`exactly_one_winner_every_round`: True** — winners per round = `[1]×30`.
- Round wall-time (barrier release → all 8 resolved): p50 = 100.9 ms, p99 = 167.1 ms.
  (This is dominated by 8-thread barrier/scheduling overhead, **not** the CAS —
  a single CAS is ~10 ms from section B. It bounds the invariant, not throughput.)

> Note on test design: an earlier version without the barrier reported 5–7
> "winners" per round. That was a **test artifact**, not a MinIO defect — writers
> that read the post-commit etag legitimately CAS-succeeded against it. The
> barrier is what turns this into a true single-winner test. Recorded here because
> the failure mode (optimistic-commit tests that don't pin the read state) is
> exactly the kind of false-green this portfolio is meant to guard against.

### C2. Retry-to-success (realistic commit cost)

Every writer retries (re-read etag → rebuild → re-CAS) until it lands its own
`seq+1` increment. Correctness invariant: all 8 commit and final `seq` advances
by **exactly 8** every round.

- **`all_writers_commit_and_seq_conserved`: True** (30/30 rounds).
- **Attempt amplification: 2.61×** — 8 writers took ~20.9 total CAS attempts on
  average (range 16–29) for all to commit through one pointer.
- Time for all 8 to serialize through the single commit point: p50 = 346.9 ms,
  p99 = 719.9 ms.

## Go / No-Go

**Agent recommendation: GO** (final decision is Alan's — see below).

Rationale for the recommendation:
- The core mechanism the whole engine depends on — atomic single-object CAS
  commit — **works and holds its invariants** on a pinned, reproducible MinIO.
- The client story is clean: native botocore params, no fragile header hacks.
- The concurrency cost (single-writer commit serialization, 2.6× attempt
  amplification at 8 writers) is a **known, expected** property of optimistic
  single-pointer commit, not a blocker — it is precisely the trade-off the repo
  exists to measure and maps to real systems (Turbopuffer's ~200 ms commit,
  Iceberg's single-writer snapshot commit).

Open risks to carry into Phase 1 (do not block GO, but track):
- Loopback ≠ real S3. The commit-serialization cost will look very different at
  S3's real RTT; the $10 real-S3 run is required before any FINDINGS claim.
- MinIO's CAS conformance ≠ AWS S3's. AWS documents `If-None-Match` GA (2024) and
  `If-Match` on PutObject; behaviour parity must be re-confirmed on real S3.
- 8-writer amplification is modest; behaviour at higher writer counts / hotter
  contention is unmeasured and may motivate a batched/serialized commit design
  (this feeds the WAL/durability ADR in Phase 2).

**Decision: GO — ratified by Alan 2026-07-11.**

Condition (binding on Phase 2): before any Phase 2 conclusion is finalised, the
CAS parity and latency distribution MUST be re-verified on real S3 under the $10
budget. All loopback numbers in this repo are cited strictly as a lower bound
until that run exists.

## Reproduce

```bash
docker compose up -d                 # MinIO on :9000
python -m venv .venv && ./.venv/bin/pip install -e '.[dev]'
./.venv/bin/python spikes/conditional_write_spike.py --iters 1000 --writers 8 --rounds 30
# → prints A/B/C summary, writes docs/spike-raw-results.json
```
