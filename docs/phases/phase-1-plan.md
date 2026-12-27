# Phase 1 Plan — Walking Skeleton (interface contracts + task list)

> Status: implemented 2026-07-11 (`57c898c`). Kept as written before the build.

> Layer ① of the two-layer execution protocol: this
> document freezes the interface contracts, file formats, and task list BEFORE
> any implementation. Layer ② turns the red tests green without touching them.
>
> Scope (SPEC.md Phase 1): `put(k,v)` → MemTable → flush → SSTable on MinIO →
> manifest CAS commit → `get(k)`. **Explicitly NOT in Phase 1**: delete/tombstone,
> compaction, WAL, cache, range scan. Coverage relaxed to critical path +
> crash/concurrency (Walking Skeleton rule).

## 1. Bucket key layout

One engine instance is namespaced by a `prefix` (so tests isolate cleanly).
All keys below are relative to `{prefix}`.

```
{prefix}/CURRENT                              # mutable pointer, swapped via If-Match (CAS)
{prefix}/manifest/{seq:020d}-{uuid8}.json     # immutable, versioned manifest objects
{prefix}/sstable/{uuid}.sst                   # immutable SSTable objects (one object = one SSTable)
```

Design note (spec-underdefined → ADR-0002): manifest objects are written under a
**unique key** (seq + uuid) and are immutable; the live version is selected by a
**mutable `CURRENT` pointer** swapped with `If-Match`. This is the conservative
default chosen for Phase 1; the rejected alternative (monotonic
`manifest/{seq}.json` created with `If-None-Match:*`, no pointer, current = max
seq via LIST) is written up in ADR-0002. Unique-key manifests make a lost commit
a harmless **orphan** rather than a corrupting overwrite; orphan cleanup is
explicitly deferred (ADR-0003, Phase 2).

## 2. File formats (frozen)

### 2.1 SSTable binary layout (`sstable.py`)

Row-oriented KV blocks (ADR-0001 records why row- not columnar for Phase 1).
All integers little-endian. Keys and values are opaque `bytes`.

```
┌───────────────────────────────────────────────┐
│ BLOCKS       block_0 ‖ block_1 ‖ … ‖ block_M-1 │
├───────────────────────────────────────────────┤
│ INDEX        index_entry_0 … index_entry_M-1   │
├───────────────────────────────────────────────┤
│ FOOTER       index_off:u64  index_len:u64      │
│              num_blocks:u32  magic:4="S3LT"     │
└───────────────────────────────────────────────┘

entry (within a block):  key_len:u32 ‖ key ‖ val_len:u32 ‖ val
block:  entries concatenated; a new block starts once the running block
        size would exceed `block_size` (default 4096). Keys are globally
        sorted, so blocks partition the key range in order.

index_entry:  first_key_len:u32 ‖ first_key ‖ last_key_len:u32 ‖ last_key ‖
              block_off:u64 ‖ block_len:u64 ‖ num_entries:u32
```

- `first_key == block.min_key`, `last_key == block.max_key` (sorted) → the index
  entry IS the per-block **zone map**.
- Empty SSTable (0 entries) is illegal — a flush of an empty MemTable is a no-op.

**Contract:**
```python
def encode_sstable(items: list[tuple[bytes, bytes]], block_size: int = 4096) -> bytes: ...
    # items MUST be sorted by key, keys unique. Raises ValueError otherwise.

class SSTableReader:
    def __init__(self, blob: bytes): ...          # parses footer + index (not blocks)
    @property
    def min_key(self) -> bytes: ...
    @property
    def max_key(self) -> bytes: ...
    @property
    def num_entries(self) -> int: ...
    def get(self, key: bytes) -> bytes | None: ...  # zone-map prune → block scan
    def block_zone_maps(self) -> list[tuple[bytes, bytes]]: ...  # for FINDINGS pruning stats
```

`get` MUST NOT scan blocks whose `[min,max]` cannot contain `key` (zone-map
prune) — this is asserted in tests via a pruning counter.

### 2.2 Manifest JSON (`manifest.py`)

```json
{
  "format_version": 1,
  "seq": 2,
  "created_at": "2026-07-11T15:00:00Z",
  "sstables": [
    {"key": "p/sstable/ab12.sst", "min_key": "6b31", "max_key": "6b39",
     "num_entries": 100, "size_bytes": 4096}
  ]
}
```
- `min_key`/`max_key` are **hex-encoded** bytes (keys may be non-UTF-8).
- `sstables` is ordered **oldest → newest** (append on flush). Read path scans
  **newest → oldest**, first hit wins (no compaction/tombstones in Phase 1).

### 2.3 CURRENT pointer JSON

```json
{"format_version": 1, "manifest_key": "p/manifest/00000000000000000002-ab12cd.json", "seq": 2}
```

## 3. Module contracts (`src/s3lsm/`)

Many small files (coding-style: 200–400 lines each). No mutation of inputs;
functions return new objects.

### 3.1 `errors.py`
```python
class S3LSMError(Exception): ...
class NotFound(S3LSMError): ...          # object missing
class CommitConflict(S3LSMError): ...    # 412 PreconditionFailed on CAS
class CorruptSSTable(S3LSMError): ...
```

### 3.2 `config.py`
```python
@dataclass(frozen=True)
class EngineConfig:
    bucket: str
    prefix: str = ""                     # per-engine namespace
    endpoint_url: str = "http://localhost:9000"
    access_key: str = "minioadmin"
    secret_key: str = "minioadmin"
    region: str = "us-east-1"
    block_size: int = 4096
    memtable_flush_threshold_bytes: int = 1 << 20   # 1 MiB; explicit flush also allowed
```

### 3.3 `store.py` — `ObjectStore` (isolates boto3; the only CAS surface)
```python
class ObjectStore:
    def __init__(self, config: EngineConfig): ...
    def ensure_bucket(self) -> None: ...
    def put(self, key: str, body: bytes) -> str: ...                     # returns etag
    def put_if_absent(self, key: str, body: bytes) -> str: ...           # If-None-Match:* ; CommitConflict on 412
    def put_if_match(self, key: str, body: bytes, etag: str) -> str: ... # If-Match ; CommitConflict on 412
    def get(self, key: str) -> bytes: ...                                # NotFound on 404
    def try_get_with_etag(self, key: str) -> tuple[bytes, str] | None: ...# None on 404
    def exists(self, key: str) -> bool: ...
    def list_keys(self, prefix: str) -> list[str]: ...                   # debug/tests only, not read path
```
`put_if_absent`/`put_if_match` are the two CAS primitives validated in Phase 0.

### 3.4 `memtable.py` — `MemTable`
```python
class MemTable:
    def __init__(self): ...
    def put(self, key: bytes, value: bytes) -> None: ...  # overwrites; last-write-wins in-memory
    def get(self, key: bytes) -> bytes | None: ...
    def sorted_items(self) -> list[tuple[bytes, bytes]]: ...
    def __len__(self) -> int: ...
    @property
    def size_bytes(self) -> int: ...      # running estimate for flush threshold
```
Backed by a sorted structure (Phase 1: dict + sort on flush is fine; skiplist is
v1-proven and explicitly not re-done, per SPEC.md).

### 3.5 `manifest.py` — `Manifest` + `ManifestStore`
```python
@dataclass(frozen=True)
class SSTableMeta:
    key: str; min_key: bytes; max_key: bytes; num_entries: int; size_bytes: int

@dataclass(frozen=True)
class Manifest:
    seq: int
    sstables: tuple[SSTableMeta, ...]
    created_at: str
    def with_added_sstable(self, meta: SSTableMeta) -> "Manifest": ...  # returns NEW manifest, seq+1
    def to_json(self) -> bytes: ...
    @staticmethod
    def from_json(blob: bytes) -> "Manifest": ...
    @staticmethod
    def empty() -> "Manifest": ...       # seq=0, no sstables

class ManifestStore:
    def __init__(self, store: ObjectStore, config: EngineConfig): ...
    def load_current(self) -> tuple[Manifest, str] | None: ...   # (manifest, current_etag) or None if uninitialised
    def commit(self, apply_fn: Callable[[Manifest], Manifest]) -> Manifest: ...
```
`commit` is the optimistic-CAS loop (the heart of the engine):
```
loop:
  cur = load_current()                       # (base_manifest, current_etag) | None
  new = apply_fn(base_manifest or empty)     # pure; re-applied on every retry (rebase)
  mkey = f"{prefix}/manifest/{new.seq:020d}-{uuid8}.json"
  put_if_absent(mkey, new.to_json())         # immutable manifest object (unique key)
  pointer = {manifest_key: mkey, seq: new.seq}
  if cur is None:  put_if_absent(CURRENT, pointer)      # bootstrap
  else:            put_if_match(CURRENT, pointer, etag) # advance
  on CommitConflict: continue                # someone else committed; rebase & retry
  else: return new
```
`commit` MUST expose an attempt counter (`store`/return or attribute) so the
concurrency test can assert a retry actually happened.

### 3.6 `engine.py` — `Engine`
```python
class Engine:
    def __init__(self, config: EngineConfig): ...
    @classmethod
    def open(cls, config: EngineConfig) -> "Engine": ...  # ensure_bucket; lazy manifest load
    def put(self, key: str | bytes, value: str | bytes) -> None: ...   # → memtable
    def get(self, key: str | bytes) -> bytes | None: ...  # memtable → sstables newest→oldest
    def flush(self) -> SSTableMeta | None: ...            # memtable → sstable object → commit; None if empty
    # crash-injection seam (default no-op; ONLY tests set it):
    on_after_sstable_put: Callable[[], None]              # called after sstable PUT, before commit
```
`get` order: MemTable (unflushed) first, then live SSTables newest→oldest via the
current manifest, first hit wins. Returns `bytes` or `None`.

## 4. Test plan (red first; anti-fraud assertions marked ⚠)

`tests/conftest.py`: session fixture that skips all integration tests if MinIO
`http://localhost:9000` is unreachable; per-test unique `prefix` for isolation.

| File | Asserts |
|---|---|
| `test_sstable.py` | encode→read roundtrip; get hit/miss; ⚠ zone-map prune counter proves skipped blocks; rejects unsorted input; multi-block boundary |
| `test_memtable.py` | put/get, last-write-wins, sorted_items order, size estimate |
| `test_manifest.py` | Manifest json roundtrip (non-utf8 keys via hex); with_added_sstable immutability (original unchanged); empty()/seq |
| `test_engine.py` | put/get before & after flush; get across ≥2 SSTables newest-wins; flush of empty memtable = no-op; reopen Engine sees committed data |
| `test_crash_recovery.py` | ⚠ spawn real subprocess (`_crash_child.py`); parent `SIGKILL`s it at the after-sstable seam; assert `returncode == -SIGKILL` (real kill, not mock); orphan sstable object physically present in bucket; orphan NOT in CURRENT manifest; committed baseline still readable from a fresh Engine |
| `test_concurrent_commit.py` | ⚠ 2+ writers flush concurrently behind a barrier; final manifest contains ALL sstables (no lost update); every key readable; ⚠ total commit attempts > writers (proves a CAS conflict + retry actually occurred, not a serialized fluke) |

## 5. Dependency version lock

| Dep | Version | Notes |
|---|---|---|
| Python | ≥3.11 (dev on 3.14.5) | |
| boto3 / botocore | 1.35.99 | exposes `IfNoneMatch`/`IfMatch` natively (Phase 0 finding) |
| pytest | 8.3.4 | |
| MinIO | `RELEASE.2025-04-08T15-41-24Z` | conditional-write support confirmed (Phase 0) |

## 6. Task list (≤1 hr granularity)

- [x] T1. `errors.py` + `config.py`
- [x] T2. `store.py` `ObjectStore` (put / put_if_absent / put_if_match / get / try_get_with_etag / exists / list_keys)
- [x] T3. `memtable.py`
- [x] T4. `sstable.py` encode + `SSTableReader` (zone-map prune)
- [x] T5. `manifest.py` `Manifest` + `ManifestStore.commit` CAS loop (+ attempt counter)
- [x] T6. `engine.py` put/get/flush + crash seam
- [x] T7. red tests for T1–T6 (unit) → green
- [x] T8. `test_crash_recovery.py` + `_crash_child.py` (real SIGKILL)
- [x] T9. `test_concurrent_commit.py` (barrier, lost-update + retry assertions)
- [x] T10. README quickstart (≤5 lines) + CI workflow (lint + pytest against MinIO service)

## 7. Open decisions surfaced to ADRs (conservative default chosen, flagged)

- **ADR-0001** SSTable layout row-block (chosen) vs columnar (deferred; ColumnStore heritage).
- **ADR-0002** manifest commit: unique-key immutable manifest + mutable CURRENT `If-Match` (chosen) vs monotonic `If-None-Match` no-pointer.
- **ADR-0003** orphaned objects from lost commits are not cleaned in Phase 1 (delayed-deletion, Phase 2).
- **ADR-0004** WAL/durability: Phase 1 has **no WAL** → an uncommitted flush loses that batch on crash (acceptable for skeleton; the real trade-off is Phase 2).
