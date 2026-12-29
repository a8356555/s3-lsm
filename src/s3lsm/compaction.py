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
from .sstable import SSTableReader, encode_sstable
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
    file plus its L+1 overlap down a level. Keeps deeper levels non-overlapping."""

    l0_max: int = 4
    level_fanout: int = 10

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
            if len(group) > self.level_fanout:
                first = min(group, key=lambda s: s.min_key)
                pushed = _with_overlaps(group, first.min_key, first.max_key)
                hi = max(s.max_key for s in pushed)
                overlap = _with_overlaps(levels.get(level + 1, []), first.min_key, hi)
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

    if not out_items:
        return [], stats  # everything was a dropped tombstone

    blob = encode_sstable(out_items, config.block_size)
    out_key = config.key("sstable", f"{uuid.uuid4().hex}.sst")
    store.put_if_absent(out_key, blob)

    output = SSTableMeta(
        key=out_key,
        min_key=out_items[0][0],
        max_key=out_items[-1][0],
        num_entries=len(out_items),
        size_bytes=len(blob),
        level=job.output_level,  # created_seq stamped by with_compaction
    )
    return [output], stats
