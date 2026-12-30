"""Compaction — strategies (tiered / leveled) + the merge executor.

On object storage, compaction = read old objects + write a new object + swap the
manifest; the old objects are retired to ``obsolete`` and deleted later (delayed
deletion, ADR-0003). The executor merges by key; the newest input wins: the lower
level, inside a level the higher created_seq (docs/phases/phase-2-plan.md §0).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Protocol

from .config import EngineConfig
from .manifest import Manifest, SSTableMeta
from .record import TOMBSTONE, Lookup
from .sstable import SSTableReader, encode_sstable, entry_size
from .store import ObjectStore


@dataclass(frozen=True)
class CompactionJob:
    inputs: tuple[SSTableMeta, ...]
    output_level: int


@dataclass(frozen=True)
class CompactionStats:
    inputs_read: int
    entries_in: int
    entries_out: int
    tombstones_dropped: int


class CompactionStrategy(Protocol):
    def plan(self, manifest: Manifest) -> CompactionJob | None: ...


def _by_level(manifest: Manifest) -> dict[int, list[SSTableMeta]]:
    levels: dict[int, list[SSTableMeta]] = {}
    for s in manifest.sstables:
        levels.setdefault(s.level, []).append(s)
    return levels


def _overlaps(a: SSTableMeta, lo: bytes, hi: bytes) -> bool:
    return not (a.max_key < lo or a.min_key > hi)


def _with_overlaps(files: list[SSTableMeta], lo: bytes, hi: bytes) -> list[SSTableMeta]:
    """The files that overlap [lo, hi], and the files that overlap those, and so on.

    Leveled compaction keeps the files of a level apart, so one round is enough. Tiered
    does not. If it ran on this bucket before, taking one of two overlapping files would
    move old values past newer ones."""
    picked: list[SSTableMeta] = []
    while found := [s for s in files if s not in picked and _overlaps(s, lo, hi)]:
        picked += found
        lo = min(lo, *(s.min_key for s in found))
        hi = max(hi, *(s.max_key for s in found))
    return picked


@dataclass(frozen=True)
class TieredStrategy:
    """Size-tiered: once a level holds >= ``fanout`` SSTables, merge them all
    into a single SSTable at the next level."""

    fanout: int = 4

    def plan(self, manifest: Manifest) -> CompactionJob | None:
        levels = _by_level(manifest)
        for level in sorted(levels):
            group = levels[level]
            if len(group) >= self.fanout:
                return CompactionJob(inputs=tuple(group), output_level=level + 1)
        return None


@dataclass(frozen=True)
class LeveledStrategy:
    """Simplified leveled: L0 tolerates ``l0_max`` files (they may overlap); once
    exceeded, merge all of L0 with the overlapping L1 files into L1. Deeper levels
    are capped by file count (``level_fanout``); an over-budget level pushes one
    file plus its L+1 overlap down a level. Keeps deeper levels non-overlapping.

    ``split_output`` says that one merge can write many files (``EngineConfig.
    compaction_target_file_bytes``). Two rules change then. Level L may hold
    ``level_fanout ** L`` files, else a large merge would sink through one level per
    ``level_fanout`` files. And an over-budget level pushes all files over the budget in
    one job, else every one of them would cost a commit with the full file list. Each
    push moves files down and the budget grows, so repeated compaction ends."""

    l0_max: int = 4
    level_fanout: int = 10
    split_output: bool = False

    def plan(self, manifest: Manifest) -> CompactionJob | None:
        levels = _by_level(manifest)
        l0 = levels.get(0, [])
        if len(l0) >= self.l0_max:
            lo = min(s.min_key for s in l0)
            hi = max(s.max_key for s in l0)
            overlap = _with_overlaps(levels.get(1, []), lo, hi)
            return CompactionJob(inputs=(*l0, *overlap), output_level=1)
        for level in sorted(k for k in levels if k >= 1):
            group = levels[level]
            budget = self.level_fanout**level if self.split_output else self.level_fanout
            if len(group) > budget:
                over = len(group) - budget if self.split_output else 1
                first = sorted(group, key=lambda s: s.min_key)[:over]
                lo = first[0].min_key
                pushed = _with_overlaps(group, lo, max(s.max_key for s in first))
                hi = max(s.max_key for s in pushed)
                overlap = _with_overlaps(levels.get(level + 1, []), lo, hi)
                return CompactionJob(inputs=(*pushed, *overlap), output_level=level + 1)
        return None


def merge_entries(
    inputs: list[tuple[SSTableMeta, SSTableReader]], *, drop_tombstones: bool
) -> tuple[list[tuple[bytes, Lookup]], CompactionStats]:
    """Pure merge: the newest input (``SSTableMeta.recency``) wins per key.

    Separated from I/O so it can be unit-tested without a store.
    """
    merged: dict[bytes, tuple[tuple[int, int], Lookup]] = {}
    entries_in = 0
    inputs_read = 0
    for meta, reader in inputs:
        inputs_read += 1
        for key, value in reader.items():
            entries_in += 1
            prev = merged.get(key)
            if prev is None or meta.recency >= prev[0]:
                merged[key] = (meta.recency, value)

    out_items = [(k, v) for k, (_recency, v) in sorted(merged.items())]
    tombstones_dropped = 0
    if drop_tombstones:
        before = len(out_items)
        out_items = [(k, v) for k, v in out_items if v is not TOMBSTONE]
        tombstones_dropped = before - len(out_items)

    stats = CompactionStats(
        inputs_read=inputs_read,
        entries_in=entries_in,
        entries_out=len(out_items),
        tombstones_dropped=tombstones_dropped,
    )
    return out_items, stats


def split_items(
    items: list[tuple[bytes, Lookup]], target_bytes: int
) -> list[list[tuple[bytes, Lookup]]]:
    """Cut sorted, unique-key ``items`` into runs of about ``target_bytes`` of entries.

    The number of runs is the total divided by the target, rounded, and the cuts are
    spread evenly. So there is no small rest at the end, and a file of the target size
    whose values change but keep their size stays one file. A cut is always between two
    keys: an entry larger than the target makes its run larger. No run is empty."""
    if target_bytes <= 0:
        return [items] if items else []
    sizes = [entry_size(k, v) for k, v in items]
    total = sum(sizes)
    runs = max(1, (total + target_bytes // 2) // target_bytes)
    out: list[list[tuple[bytes, Lookup]]] = []
    start = done = 0
    next_cut = 1  # cuts are due at total * 1 / runs, total * 2 / runs, ...
    for i, size in enumerate(sizes, 1):
        done += size
        if done * runs >= total * next_cut:
            out.append(items[start:i])
            start = i
            next_cut = done * runs // total + 1  # one large entry can pass several cuts
    return out


def execute_compaction(
    job: CompactionJob,
    store: ObjectStore,
    config: EngineConfig,
    *,
    drop_tombstones: bool,
) -> tuple[list[SSTableMeta], CompactionStats]:
    """Read every input object, merge, and write the output object(s).

    Returns (outputs, stats). ``stats.inputs_read`` MUST equal len(inputs) — the
    compaction test asserts this so a mutation that skips reading an input is caught.
    """
    readers = [(meta, SSTableReader(store.get(meta.key))) for meta in job.inputs]
    out_items, stats = merge_entries(readers, drop_tombstones=drop_tombstones)

    # No output at all if everything was a dropped tombstone. A crash between two PUTs
    # leaves the files written so far as orphans: no manifest lists them yet.
    outputs = []
    for items in split_items(out_items, config.compaction_target_file_bytes):
        blob = encode_sstable(items, config.block_size)
        out_key = config.key("sstable", f"{uuid.uuid4().hex}.sst")
        store.put_if_absent(out_key, blob)
        outputs.append(
            SSTableMeta(
                key=out_key,
                min_key=items[0][0],
                max_key=items[-1][0],
                num_entries=len(items),
                size_bytes=len(blob),
                level=job.output_level,  # created_seq stamped by with_compaction
            )
        )
    return outputs, stats
