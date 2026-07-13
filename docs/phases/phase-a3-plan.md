# Phase A3 — Crash-Consistency Property Testing

> Spike goal (from `docs/portfolio/06-future-spikes-specs.md §A3`): Phase 1 tested a
> handful of crash cases with real SIGKILL. This spike **proves the recovery
> invariants hold at _every_ IO-op boundary** by exhaustively injecting a
> deterministic crash before each store operation and re-checking four invariants
> against an oracle that is independent of the engine's own read path.

## Thesis

> "A real SIGKILL at one seam proves the seam. A deterministic crash injected
> before every single store op, re-checked against an independent oracle over
> hundreds of hypothesis-generated workloads, proves the _protocol_."

Verification-engineering exhibit: property/metamorphic layer of the
verification-engineering roadmap applied to a storage commit protocol.

## Interface contracts (locked)

### FaultyStore + InMemoryStore (test infrastructure, `tests/crash/faulty_store.py`)

```
class SimulatedCrash(Exception): ...          # raised deterministically at op k

class InMemoryStore:                           # models S3 conditional-write semantics
    # same surface as s3lsm.store.ObjectStore, backing = dict[str, tuple[bytes, str]]
    ensure_bucket() -> None                    # no-op
    put_if_absent(key, body) -> etag           # 412 CommitConflict if key exists
    put_if_match(key, body, etag) -> etag       # 412 CommitConflict if absent OR etag != current
    get(key) -> bytes                          # NotFound if absent
    try_get_with_etag(key) -> (bytes, etag) | None
    delete(key) -> None                        # idempotent
    list_keys(prefix) -> list[str]
    #  etag = md5(body).hexdigest()  (stable, content-addressed — mirrors S3)

class FaultyStore:                             # wraps any store, counts every IO op
    def __init__(self, backing, crash_at: int | None): ...
    #  op_count increments on EVERY store call; before executing op index == crash_at,
    #  raises SimulatedCrash (deterministic). crash_at=None => never crashes.
    #  The backing dict survives the crash (it is the "durable medium").
```

**Injection is non-invasive**: the harness monkeypatches `s3lsm.engine.ObjectStore`
with a factory that hands the engine a preset store instance. `Engine`, `ManifestStore`,
`wal`, `compaction` are **not modified** — they receive the injected store through the
existing plumbing. (Spec suggested `src/s3lsm/store/faulty.py`; we keep it in `tests/`
because it is test-only infra and `store.py` is a module, not a package. Flagged for
Alan — promote to `src/` later if we want it as a first-class artifact.)

### Four recovery invariants (asserted after recover; `tests/crash/invariants.py`)

Oracle independence (anti-self-certification):
- **④ manifest self-consistency** — purely structural walk of the store: read
  `CURRENT` → manifest object exists & parses → every **live** SSTable it
  references exists in the store & parses. No engine involved.
- **①②③** — the "recovered state" is rebuilt by an **independent store walk**
  (parse manifest JSON directly — not `Manifest.from_json`; decode SSTable bytes
  with `SSTableReader` [byte-format codec, separately unit-tested] but do the
  newest-wins recency merge + tombstone resolution **in the checker**, not via
  `Engine.get`). This is then compared to a **logical durable snapshot** computed
  purely from the workload — the engine never certifies itself.

| # | Invariant | Check |
|---|-----------|-------|
| ① | committed (CAS-succeeded) data present | recovered_live[k] == snapshot[k] for all committed k |
| ② | uncommitted data invisible | recovered_live has no key outside the durable snapshot |
| ③ | no tombstone resurrection | a key deleted-and-committed never returns a live value |
| ④ | manifest self-consistent | CURRENT→manifest→every live SSTable resolves & parses |

For `durability="none"` ①+② collapse to a strong equality: **recovered_live == snapshot**.

### The durable-snapshot oracle (durability="none")

Auto-flush is disabled (`memtable_flush_threshold_bytes` set huge) so state becomes
durable **only** at an explicit `flush` step — this makes the durability frontier
deterministic. During a no-crash instrumented run we record, after each committed
`flush()`, `(boundary_i = op_count, logical_snapshot_i)`. For a crash at op `k`, the
durable snapshot = the latest `snapshot_i` with `boundary_i <= k` (empty if none).
`compact`/`gc` steps commit but do not change logical state → no new snapshot.

### Workload = ordered steps

`("put", key, val)` | `("del", key)` | `("flush",)` | `("compact",)`
(tiered strategy, small fanout so `compact` fires; `gc` folded into a couple of named shapes.)

## Property scan design

```
for each workload W:
    total_ops = count ops of a no-crash run of W           # asserted deterministic (re-count)
    build oracle snapshots from the same instrumented run
    for k in range(total_ops + 1):                          # k=total_ops == no-crash
        backing = fresh InMemoryStore
        run W through an engine on FaultyStore(backing, crash_at=k)  # catches SimulatedCrash
        recover: open a second engine on the SAME backing (crash_at=None)
        assert invariants ①②③④ against oracle[k]
```

- Named workloads: **≥5 shapes** exhaustively scanned (every op boundary).
- Hypothesis: random `put/delete/flush/compact` mixes; each generated workload is
  **also** exhaustively scanned. Capped `max_examples` / step-count for runtime.
- **Sampling policy (disclosed):** in-memory backing makes a full `range(total_ops)`
  scan cheap, so we do **no** subsampling — every op boundary is a crash point.
  If a future workload makes this too slow, the fallback (≥1 point per op + dense
  around commit boundaries) will be stated here; it is **not** used now.

## Anti-fraud / teeth (mutation self-checks) — MANDATORY

Every invariant is backed by a mutation the scan actually catches (round 2 closed
the I2/I3 gap the verifier flagged). All mutations are test-side monkeypatches; `src/`
is untouched.

| Mutation | Invariant | Expectation | Test |
|----------|-----------|-------------|------|
| **M1 ordering**: commit swaps `CURRENT` **before** writing the manifest object | I4 + I1 | crash between → dangling `CURRENT` + lost data → red (22 violations) | `test_mutation_ordering_is_caught` |
| **M3 dropped tombstone**: force `drop_tombstones=True` on every compaction | I3 | partial compaction drops a tombstone shadowing an older non-input value → key resurrects → red (6 × I3) | `test_mutation_dropped_tombstone_resurrects_is_caught` |
| **I2 uncommitted-visible** | I2 | structurally unreachable by a single-threaded SUT mutation (recovery is CURRENT-anchored, commit is data-before-pointer); the I2 branch is proved non-vacuous by feeding the checker an orphan-carrying store | `test_i2_assertion_fires_on_uncommitted_visible_state` |
| **M0 spec's blind PUT**: manifest CAS → blind `put` | (none) | single-threaded crash scan does **NOT** catch it — CAS defends _concurrency_, not crash-atomicity. Caught by the existing `test_concurrent_commit.py`. Documented, not silently substituted. | `test_blind_put_not_caught_single_threaded` |

M0 (spec's named mutation) and I2 are both real invariants that no single-writer
crash path can reach — reported as characterizations for Alan, not force-fitted.

## Task list

1. [plan] this doc + red-light skeleton (`tests/test_crash_property.py`) → commit
2. `tests/crash/faulty_store.py` — InMemoryStore + FaultyStore + SimulatedCrash
3. `tests/crash/invariants.py` — independent store walk + 4 invariant asserts + oracle
4. `tests/crash/workloads.py` — ≥5 named shapes + hypothesis strategy + scan driver
5. Green the property scan (durability="none")
6. WAL-mode scan (durability="batched_wal", lower-bound durability oracle)
7. M1 teeth test red-proof (paste output), M0 characterization, M2 stretch
8. FINDINGS skeleton (numbers from real runs; interpretation `TODO(Alan)`)

## DoD

- `N ops × M workloads` full scan green + report of any real bug found (red, halt, no self-fix).
- M1 mutation proven to make the scan red (pasted output); reverted → all green.
- FINDINGS interpretation + any ADR decision left `TODO(Alan)`.

## Non-goals

- Concurrency crash interleavings (nondeterministic; CAS-under-concurrency already
  covered by `test_concurrent_commit.py`).
- Real-S3 / MinIO in the scan (the existing SIGKILL tests validate the seam on a
  real backend; this spike validates the _protocol_ on a faithful in-memory model).
- Fixing any SUT bug the scan finds — record minimal repro + violated invariant, halt for adjudication.
</content>
</invoke>
