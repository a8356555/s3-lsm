# Phase 2 Plan — read/write path completion (interface contracts + task list)

> Status: implemented 2026-07-12 (`18ad43a`, `f9ced8f`, `cdb9122`). Kept as written before the build,
> except §0: its order rule was wrong for leveled compaction and was replaced on 2026-12-29.
> The parts of §5, §6 and §9 that repeat the old rule are marked.

> Layer ① of the two-layer protocol: freeze contracts + red-test plan before
> implementing. Scope (Phase 2): tombstone/delete · compaction
> (tiered + switchable leveled) · read path (per-SSTable bloom + zone-map +
> range scan) · WAL/durability trade-off (ADR-0004). Delayed deletion → ADR-0003.
>
> **Testing law for this phase** (verifier lesson: Phase 1's blind spots all
> "asserted the result, not the mechanism"): every new mechanism ships with an
> observable counter and a test that asserts the mechanism fired, plus a
> **mutation self-check** (no-op the mechanism's core line → ≥1 test must go red).

## 0. Recency model (the load-bearing new concept)

When two SSTables hold the same key, the engine must know which value is newer. The
rule, in `SSTableMeta.recency`, used by `get`, `scan` and the compaction merge:

1. The MemTable is newer than every SSTable.
2. A file on a **lower level** is newer than a file on a higher level.
3. Inside one level, the file with the **higher `created_seq`** is newer.

The first source that returns a value or a tombstone wins. `created_seq` is the `seq`
of the commit that wrote the file, for a flush and for a compaction.

**Why it holds for both strategies.** A flush writes the newest data to level 0 with the
highest `created_seq`. A compaction moves data from level L to level L+1. The rule stays
true if the output is older than everything left on level L that shares a key with it,
and newer than everything left on level L+1 that shares a key with it. If the merge also takes
files from level L+1, none that shares a key with them may be left there. This argument is also
proven in `spec/Compaction.lean` (FINDINGS, Finding 26).

- **Tiered** takes every file of level L. Only files flushed during the merge can be left
  on level 0, and they are newer. Everything on level L+1 came from level L earlier, so
  it is older, and the output has a higher `created_seq`.
- **Leveled, level 0 to 1** takes every file of level 0, as above, and every file of
  level 1 that overlaps them. No file that shares a key is left on level 1.
- **Leveled, level L to L+1** takes one file. The files of a level do not overlap, so no
  file that shares a key with it is left on level L. The files of level L+1 that overlap
  it go into the merge. A file left on level L can still overlap those, and it is newer.
  This is the case the old rule got wrong.
- **Leveled with split output** (`compaction_target_file_bytes`, 2026-12-30) takes several
  files of level L at once if several are over the limit. They are next to each other in
  key order, so the argument is the same. The output files of one merge share no key and
  get the same `created_seq`.
- **After a change of strategy** tiered has left overlapping files on level 1 and deeper.
  Leveled therefore also takes every file that overlaps a picked one, on both levels.

**What a compaction checks at commit.** The argument uses the live files at the time of
the plan. The commit is dropped (`StaleCompaction`) if an input is gone, or if a file is
live that the plan did not know and that is not a later flush. A restore can cause the
second case: it can put older files back on the level of the inputs, and the output one
level down would then rank below them.

**The rule until 2026-12-29.** Only `created_seq` counted, and a compaction output got the
highest `created_seq` of its inputs. That is correct for tiered. It is wrong for leveled
from level 2 on (FINDINGS, Finding 19): a push to level 2 merges a file P with an older
file Q, the output gets P's number, and it then outranks a file on level 1 that is newer
than Q and shares keys with Q only.

## 1. `record.py` — value/tombstone algebra

```python
class _Tombstone:            # singleton sentinel, distinct from None and bytes
    def __repr__(self) -> str: return "TOMBSTONE"
TOMBSTONE = _Tombstone()

Lookup = bytes | _Tombstone | None   # bytes=live value · TOMBSTONE=deleted · None=absent-in-source
```
Convention across MemTable / SSTableReader: `lookup()` returns `Lookup`. `None`
means "not in this source, keep looking older"; `TOMBSTONE` means "deleted, stop".

## 2. SSTable format v2 (`sstable.py`) — tombstone flag + bloom section

Layout: `BLOCKS | INDEX | BLOOM | FOOTER`. Magic bumps `S3LT`→**`S3L2`** (no
persisted data to migrate; a v1 blob now fails loudly).

```
entry:        key_len:u32 ‖ key ‖ flag:u8 (0=value,1=tombstone) ‖ val_len:u32 ‖ val
index_entry:  first_key_len:u32 ‖ first_key ‖ last_key_len:u32 ‖ last_key ‖
              block_off:u64 ‖ block_len:u64 ‖ num_entries:u32          (unchanged)
bloom:        raw bit array bytes (see §3)
footer:       index_off:u64 ‖ index_len:u64 ‖ bloom_off:u64 ‖ bloom_len:u64 ‖
              num_blocks:u32 ‖ bloom_k:u32 ‖ magic:4="S3L2"
```

Contracts:
```python
def encode_sstable(items: list[tuple[bytes, Lookup]], block_size=4096,
                   bloom_fp_rate=0.01) -> bytes: ...
    # items sorted, unique keys; value is bytes or TOMBSTONE. Empty → ValueError.

class SSTableReader:
    def lookup(self, key: bytes) -> Lookup: ...   # zone-map → bloom → block scan
    def get(self, key: bytes) -> bytes | None: ...# convenience: TOMBSTONE→None
    def scan(self, start: bytes | None, end: bytes | None
             ) -> Iterator[tuple[bytes, Lookup]]: ...  # [start,end); tombstones included
    def items(self) -> Iterator[tuple[bytes, Lookup]]: ...  # all, for compaction merge
    # observable counters, reset per lookup/scan:
    last_blocks_scanned: int      # 0 == pruned (zone map or bloom) without reading a block
    last_bloom_skipped: bool      # True == bloom said "absent" and we skipped the block scan
    min_key / max_key / num_entries / block_zone_maps()  # unchanged
```
`lookup` order: (1) whole-table zone-map prune → `None`; (2) bloom
`might_contain`? no → `last_bloom_skipped=True`, `None`; (3) block scan.

## 3. `bloom.py` — per-SSTable bloom filter

Dependency-free double hashing over a bit array (blake2b digest split into two
32-bit halves; `idx_i = (h1 + i*h2) % m`).
```python
class BloomFilter:
    @staticmethod
    def build(keys: list[bytes], fp_rate: float = 0.01) -> "BloomFilter": ...
    def might_contain(self, key: bytes) -> bool: ...   # False == definitely absent
    def to_bytes(self) -> bytes: ...                    # bit array only
    @staticmethod
    def from_bytes(bits: bytes, k: int) -> "BloomFilter": ...
    m_bits: int   # = len(bits)*8 ;  k: int
```
`m = ceil(-n·ln p / (ln2)^2)`, `k = max(1, round(m/n·ln2))`. `might_contain`
never false-negatives (correctness invariant, unit-tested).

## 4. `memtable.py` — delete/tombstone

Backed by `dict[bytes, Lookup]`. Adds:
```python
def delete(self, key: bytes) -> None: ...          # store TOMBSTONE
def lookup(self, key: bytes) -> Lookup: ...        # raw (bytes|TOMBSTONE|None)
def get(self, key: bytes) -> bytes | None          # live value; TOMBSTONE→None
def sorted_items(self) -> list[tuple[bytes, Lookup]]   # includes tombstones (to flush)
```
`size_bytes`: tombstone contributes `len(key)` (0-length value).

## 5. `manifest.py` — levels, created_seq, obsolete GC list

```python
@dataclass(frozen=True)
class SSTableMeta:
    key: str; min_key: bytes; max_key: bytes; num_entries: int
    size_bytes: int; level: int = 0; created_seq: int = 0

@dataclass(frozen=True)
class ObsoleteEntry:
    key: str; obsolete_at: str   # iso8601; when it left the live set

@dataclass(frozen=True)
class Manifest:
    seq: int; sstables: tuple[SSTableMeta, ...]; created_at: str
    obsolete: tuple[ObsoleteEntry, ...] = ()
    def with_added_sstable(self, meta) -> Manifest      # flush; sets created_seq=new seq
    def with_compaction(self, input_keys: set[str], outputs: list[SSTableMeta],
                        now: str) -> Manifest            # swap inputs→outputs, inputs→obsolete
    def with_gc(self, deleted_keys: set[str]) -> Manifest# drop obsolete entries
    def live_by_recency(self) -> list[SSTableMeta]       # sstables newest first (§0)
```
`format_version`→2; JSON adds `level`, `created_seq`, `obsolete[]`.
`ManifestStore.commit(apply_fn)` is unchanged and reused by flush/compaction/gc.

## 6. `compaction.py` — strategies + executor

```python
@dataclass(frozen=True)
class CompactionJob:
    inputs: tuple[SSTableMeta, ...]; output_level: int

class CompactionStrategy(Protocol):
    def plan(self, manifest: Manifest) -> CompactionJob | None: ...

@dataclass(frozen=True)
class TieredStrategy:          # size-tiered
    fanout: int = 4           # merge a level once it holds >= fanout sstables
@dataclass(frozen=True)
class LeveledStrategy:
    l0_max: int = 4; level_fanout: int = 10   # L0 by count; deeper by count budget (skeleton)

@dataclass(frozen=True)
class CompactionStats:
    inputs_read: int; entries_in: int; entries_out: int; tombstones_dropped: int

def execute_compaction(job, store, config, *, drop_tombstones: bool
                       ) -> tuple[list[SSTableMeta], CompactionStats]: ...
```
> Changed 2026-12-30: with `EngineConfig.compaction_target_file_bytes` > 0 (leveled only, off
> by default) the executor cuts the output into several files. Level L then holds up to
> `level_fanout ** L` files instead of `level_fanout`, and all files over the limit move down
> in one job. With the old rule, one merge that wrote 100 files needed 451 compactions and
> ended on level 10; with this rule it needs 2 and ends on level 2 (fanout 10).

Executor: read every input blob (counter `inputs_read` must equal `len(inputs)`),
k-way merge by key, the newest input wins per key (§0, changed 2026-12-29); output
`level = job.output_level`, `created_seq` = the seq of the commit.
**Tombstone GC rule (conservative, ADR-0003):** `drop_tombstones` is True only
when the job's inputs are **all** live SSTables (full compaction) — then a
tombstone cannot be shadowing an older value elsewhere. Otherwise tombstones are
preserved. Engine decides the flag and passes it in.

## 7. Delayed deletion / GC protocol (ADR-0003)

- Compaction commit moves input keys → `obsolete` (with `obsolete_at=now`); the
  objects are **NOT deleted** (a reader may still hold the pre-compaction manifest).
- `Engine.collect_garbage(grace_seconds, now=None)`: delete obsolete objects with
  `now - obsolete_at >= grace`, then commit `with_gc(deleted_keys)`. Clock is
  injectable for deterministic tests.

## 8. WAL / durability (`wal.py`) + ADR-0004

Opt-in via `EngineConfig.durability` ∈ {`"none"` (default, = Phase 1),
`"batched_wal"`}. Chosen provisional option = batched WAL object.
```python
# wal object key: {prefix}/wal/{wal_seq:020d}-{uuid8}.json  → {"ops":[["put"|"del", key_hex, val_hex?], ...]}
class WalWriter:
    def append(self, op: str, key: bytes, value: bytes | None) -> None
    def flush_batch(self) -> str | None    # write pending batch as one object; None if empty
def replay(store, config) -> list[tuple[str, bytes, bytes | None]]  # ops from live WAL objects, ordered
```
- `put`/`delete` append to the WAL batch; batch of `wal_batch_size` ops (default
  configurable; tests use 1) is written as one immutable WAL object.
- Memtable `flush()` retires WAL: after the SSTable commit succeeds, the WAL
  objects written since the last flush are **deleted immediately** (safe — WAL is
  only ever read at `open()`; no live reader holds it, unlike SSTables).
- `Engine.open()` with `batched_wal` replays live (non-retired) WAL objects into
  the MemTable before serving.
- **Durability win (the headline):** a crash at the Phase-1 seam (SSTable PUT
  done, manifest commit NOT done) now recovers the batch from WAL instead of
  losing it. Test asserts exactly this contrast.

## 9. Engine additions (`engine.py`)

```python
def delete(self, key) -> None                       # memtable.delete + WAL append
def scan(self, start=None, end=None) -> Iterator[tuple[bytes, bytes]]  # merged, tombstones skipped
def maybe_compact(self) -> CompactionStats | None   # ask strategy, execute+commit one job
def collect_garbage(self, grace_seconds=0, now=None) -> list[str]
# observable counters:
last_sstables_read: int          # get(): readers consulted (existing)
last_scan_sstables_opened: int   # scan(): sstables whose reader was opened (zone-map skip proof)
last_compaction_stats: CompactionStats | None
```
`get`/`scan` iterate `manifest.live_by_recency()`; zone-map skip at manifest
level (don't open a reader for a non-overlapping SSTable) → counter proves it.

## 10. Test plan (red first; ⚠ = anti-fraud/mechanism assertion)

| File | Asserts |
|---|---|
| `test_bloom.py` | no false negatives over 1k keys; fp rate in ballpark; to/from_bytes roundtrip |
| `test_record.py` | TOMBSTONE identity/repr; distinct from None/bytes |
| `test_sstable.py` (extend) | tombstone entry roundtrips as TOMBSTONE via lookup; ⚠ bloom skips block scan for an **in-range absent** key (`last_bloom_skipped and last_blocks_scanned==0`); present key scans 1 block; v1 magic rejected; scan(range) yields sorted subset |
| `test_memtable.py` (extend) | delete→lookup TOMBSTONE, get→None; sorted_items includes tombstone |
| `test_manifest.py` (extend) | created_seq/level/obsolete json roundtrip; with_compaction swaps + records obsolete; live_by_recency order; with_gc drops |
| `test_compaction.py` | tiered plan triggers at fanout; leveled plan differs; ⚠ `stats.inputs_read == len(inputs)` and merged output contains keys from ALL inputs (full-scan-also-correct can't fake read count); newest-wins across inputs; full compaction drops tombstone, partial preserves |
| `test_gc.py` (integration) | ⚠ after compaction input objects **physically present** (delayed); after `collect_garbage(grace=0, now=future)` physically **gone**; a reader holding the pre-compaction manifest still reads before GC |
| `test_engine.py` (extend) | delete then get→None across flush; ⚠ scan over a narrow range opens only overlapping SSTables (`last_scan_sstables_opened`); compaction via engine reduces sstable count and keeps data |
| `test_crash_recovery_wal.py` | ⚠ real subprocess SIGKILL at the after-sstable seam WITH `batched_wal`; restart **recovers** the victim batch (contrast Phase 1's loss); WAL object was physically present at crash |

Mutation self-checks (run, confirm red, revert; report results):
- bloom: `might_contain` → always `True` ⇒ bloom-skip test red.
- compaction read: executor reads only first input ⇒ inputs_read / merged-keys test red.
- scan zone-map: manifest-level overlap skip → always open ⇒ scan-opened test red.
- WAL replay: `open()` skips replay ⇒ crash-recovery-wal test red.
- (Phase 1 zone-map prune mutation already covered by `last_sstables_read`.)

## 11. Dependency lock

No new runtime deps (bloom is stdlib `hashlib`). Versions unchanged from Phase 1.

## 12. Task list (≤1 hr granularity)

- [x] T1 record.py + memtable delete/lookup
- [x] T2 bloom.py + test_bloom
- [x] T3 sstable v2 (flag + bloom + scan/items + counters)
- [x] T4 manifest levels/created_seq/obsolete + live_by_recency
- [x] T5 compaction.py (tiered/leveled/executor) + test_compaction
- [x] T6 engine delete/scan/maybe_compact/collect_garbage + counters
- [x] T7 wal.py + engine durability wiring + replay
- [x] T8 gc + crash-recovery-wal integration tests
- [x] T9 mutation self-checks (all mechanisms)
- [x] T10 ADR-0003/0004 finalize, FINDINGS, README/roadmap/PROGRESS, full suite + report

## 13. Open decisions surfaced to ADRs (conservative default chosen, flagged)

- **ADR-0003** delayed deletion by grace window (chosen) — GC never on the commit
  path; input objects retire to `obsolete`, deleted after a grace ≥ max reader
  lifetime. Tombstone-drop-only-on-full-compaction is the conservative safe rule.
- **ADR-0004** WAL: batched WAL object (chosen provisional) vs defer-ack vs local
  buffer. The batch window is the durability/latency knob; its cost was not measured.
