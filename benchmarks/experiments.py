"""Eight experiments, in counts and bytes. No latency, no randomness between runs.

    ./.venv/bin/python benchmarks/experiments.py            # writes docs/experiments.json
    ./.venv/bin/python benchmarks/experiments.py --minio    # also repeats one cell on MinIO

E1 lost updates      two engines add 1 to the same counter, with and without
                     flush(expected_seq=...)
E2 damaged data      flip every byte of a small SSTable, before and after checksums
E3 log batch size    WAL objects, bytes, and acknowledged writes lost in a crash
E4 deletes           what a range scan and the bucket cost after deleting 90% of a range
E5 small files       the same 10,000 rows, flushed every 10 to 10,000 rows
E6 key order         the same 20,000 events under three key layouts, asked two questions
E7 number of files   the same 100,000 rows cut into 1 to 10,000 files: one get, and the
                     merge after changing 100 neighbouring or 100 spread rows
E8 transactions      transfers between accounts and a reader that adds up all accounts;
                     then what 1 to 8 writers on separate accounts pay for the check

Everything runs on the in-memory model of S3 from tests/ (tests/crash/faulty_store.py),
which counts requests and bytes at the store interface. That is a model, not MinIO:
--minio repeats one cell of E3 on MinIO and counts with botocore's hooks, as
benchmarks/engine_bench.py does. E2 "before" runs src/ of commit BEFORE, extracted with
git archive into a temporary directory, in its own process.
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import random
import signal
import subprocess
import sys
import tarfile
import tempfile
import uuid
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.append(str(REPO))  # for tests.*; s3lsm itself comes from PYTHONPATH or the venv

BEFORE = "0380162"  # last commit without checksums
NO_AUTO_FLUSH = 1 << 30
VALUE_BYTES = 100
BUCKET = "s3lsm-bench"


def key(i: int) -> str:
    return f"k{i:015d}"


def _seq(engine) -> int:
    manifest = engine.current_manifest()
    return manifest.seq if manifest is not None else 0


# -- E1: lost updates --------------------------------------------------------------


def lost_updates(rounds: int = 100) -> dict:
    """Two engines, A and B. Each round both read, both add 1, A flushes, B flushes.

    ``same key``: both work on one counter. ``unrelated keys``: A and B each have their
    own counter, so there is nothing to lose, but the check cannot tell."""
    from tests.crash.faulty_store import FaultyStore, InMemoryStore
    from tests.recording_store import engine_store

    from s3lsm import Engine, EngineConfig, VersionConflict

    cfg = EngineConfig(bucket="mem", prefix="e1", memtable_flush_threshold_bytes=NO_AUTO_FLUSH)

    def run(check: bool, keys: tuple[str, str]) -> dict:
        backing = InMemoryStore()
        store = FaultyStore(backing)  # no faults; used for its request counter
        rejected = 0
        with engine_store(store):
            a, b = Engine.open(cfg), Engine.open(cfg)
            for k in set(keys):
                a.put(k, "0")
            a.flush()
            setup_requests = store.op_count

            def read(engine, k: str) -> tuple[int, int]:
                seq = _seq(engine)  # the seq first, then the value it guards
                return seq, int(engine.get(k))

            def write(engine, k: str, seq: int, value: int) -> None:
                nonlocal rejected
                while True:
                    engine.put(k, str(value + 1))
                    try:
                        engine.flush(expected_seq=seq if check else None)
                        return
                    except VersionConflict:
                        rejected += 1
                        seq, value = read(engine, k)

            for _ in range(rounds):
                seq_a, x = read(a, keys[0])
                seq_b, y = read(b, keys[1])
                write(a, keys[0], seq_a, x)
                write(b, keys[1], seq_b, y)
            fresh = Engine.open(cfg)
            final = {k: int(fresh.get(k)) for k in sorted(set(keys))}
            manifest = fresh.current_manifest()
        listed = {s.key for s in manifest.sstables} | {o.key for o in manifest.obsolete}
        tables = [k for k in backing.objects if "/sstable/" in k]
        return {
            "increments": 2 * rounds,
            "final": final,
            "sum_of_counters": sum(final.values()),
            "rejected_flushes": rejected,
            "store_requests": store.op_count - setup_requests,
            "orphan_sstables": len([k for k in tables if k not in listed]),
        }

    return {
        "rounds": rounds,
        "same_key_no_check": run(False, ("n", "n")),
        "same_key_with_check": run(True, ("n", "n")),
        "unrelated_keys_no_check": run(False, ("a", "b")),
        "unrelated_keys_with_check": run(True, ("a", "b")),
    }


# -- E2: damaged data ---------------------------------------------------------------

OUTCOMES = ("wrong value", "wrong None", "error: other", "error: CorruptSSTable", "harmless")


class _Hang(Exception):
    pass


def _alarm(signum, frame):  # noqa: ARG001
    raise _Hang


def damaged_data() -> dict:
    """Flip each byte of one small SSTable in turn, then read everything through a new
    engine: a get of all 40 keys, a get of 39 absent keys inside the range, and a full
    scan. One outcome per flip, the worst one seen:

    wrong value > wrong None > error: other > error: CorruptSSTable > harmless

    "wrong value": a get or the scan returned bytes that were never written (also a
    value for an absent key, or an extra key in the scan). "wrong None": a stored key
    was reported absent. "error: other": an exception that is not CorruptSSTable
    (IndexError, struct.error, ...). Runs with whichever s3lsm is on the path."""
    from tests.crash.faulty_store import InMemoryStore
    from tests.recording_store import engine_store

    import s3lsm.sstable as sst
    from s3lsm import Engine, EngineConfig
    from s3lsm.errors import CorruptSSTable

    cfg = EngineConfig(
        bucket="mem", prefix="e2", block_size=128, memtable_flush_threshold_bytes=NO_AUTO_FLUSH
    )
    items = {f"k{i:03d}".encode(): f"value-{i:03d}".encode() for i in range(0, 80, 2)}
    absent = [f"k{i:03d}".encode() for i in range(1, 79, 2)]
    store = InMemoryStore()

    def read_all() -> str:
        seen: set[str] = set()

        def attempt(read) -> None:
            try:
                seen.add(read())
            except CorruptSSTable:
                seen.add("error: CorruptSSTable")
            except _Hang:
                raise
            except Exception:  # noqa: BLE001 - any other failure is the finding
                seen.add("error: other")

        def get(engine, k: bytes) -> str:
            got = engine.get(k)
            if got == items.get(k):
                return "harmless"
            return "wrong None" if got is None else "wrong value"

        def scan(engine) -> str:
            got = dict(engine.scan())
            if got == items:
                return "harmless"
            if any(items.get(k) != v for k, v in got.items()):
                return "wrong value"
            return "wrong None"

        engine = Engine.open(cfg)
        for k in (*items, *absent):
            attempt(lambda k=k: get(engine, k))
        attempt(lambda: scan(engine))
        return next(o for o in OUTCOMES if o in seen)

    with engine_store(store):
        e = Engine.open(cfg)
        for k, v in items.items():
            e.put(k, v)
        e.flush()
        (sst_key,) = [k for k in store.objects if "/sstable/" in k]
        blob, etag = store.objects[sst_key]
        assert read_all() == "harmless"

        footer_at = len(blob) - sst._FOOTER_LEN
        index_at, index_len, bloom_at = (
            int.from_bytes(blob[footer_at + 8 * i : footer_at + 8 * i + 8], "little")
            for i in range(3)
        )

        def region(pos: int) -> str:
            if pos >= footer_at:
                return "footer"
            if pos >= bloom_at:
                return "bloom filter"
            return "index" if pos >= index_at else "blocks"

        flips = {}
        signal.signal(signal.SIGALRM, _alarm)
        for name, mask in (("all 8 bits of a byte", 0xFF), ("lowest bit of a byte", 0x01)):
            total: Counter[str] = Counter()
            by_region: dict[str, Counter[str]] = {}
            for pos in range(len(blob)):
                bad = bytearray(blob)
                bad[pos] ^= mask
                store.objects[sst_key] = (bytes(bad), etag)
                signal.alarm(30)
                try:
                    outcome = read_all()
                except _Hang:
                    outcome = "error: other"  # did not finish in 30 s
                signal.alarm(0)
                total[outcome] += 1
                by_region.setdefault(region(pos), Counter())[outcome] += 1
            flips[name] = {
                "flips": len(blob),
                "outcomes": {o: total[o] for o in OUTCOMES},
                "by_region": {r: {o: c[o] for o in OUTCOMES if c[o]} for r, c in by_region.items()},
            }
        store.objects[sst_key] = (blob, etag)

    # Size of a flush at default settings: 8,000 entries, 16-byte keys, 100-byte values.
    rng = random.Random(2)
    big = [(key(i).encode(), rng.randbytes(VALUE_BYTES)) for i in range(8000)]
    big_blob = sst.encode_sstable(big, 4096)
    return {
        "small_file": {
            "keys": len(items),
            "bytes": len(blob),
            "blocks": len(sst.SSTableReader(blob).block_zone_maps()),
            "regions": {"blocks": index_at, "index": index_len, "footer": sst._FOOTER_LEN},
        },
        "flips": flips,
        "default_size_file": {
            "entries": len(big),
            "bytes": len(big_blob),
            "blocks": len(sst.SSTableReader(big_blob).block_zone_maps()),
        },
    }


# -- E3: how often to save the log ---------------------------------------------------


def wal_batches(writes: int = 1000, batch_sizes: tuple[int, ...] = (1, 10, 100, 1000)) -> dict:
    """``writes`` puts of distinct keys, no flush. For each batch size: the WAL objects and
    bytes written, then a crash before every storage operation (and one right after the
    last put). After each crash a new engine opens; a write is lost if its put had
    returned and its value is not there. Batch size 0 stands for the WAL turned off."""
    from tests.crash.faulty_store import FaultyStore, InMemoryStore, SimulatedCrash
    from tests.recording_store import engine_store

    from s3lsm import Engine, EngineConfig

    rng = random.Random(3)
    values = [rng.randbytes(VALUE_BYTES) for _ in range(writes)]
    keys = [key(i).encode() for i in range(writes)]
    payload = sum(len(k) + len(v) for k, v in zip(keys, values, strict=True))
    rows = []
    for batch in (0, *batch_sizes):
        cfg = EngineConfig(
            bucket="mem",
            prefix="e3",
            durability="batched_wal" if batch else "none",
            wal_batch_size=max(batch, 1),
            memtable_flush_threshold_bytes=NO_AUTO_FLUSH,
        )

        def run(crash_at: int | None, cfg=cfg) -> tuple[InMemoryStore, FaultyStore, int]:
            backing = InMemoryStore()
            store = FaultyStore(backing, crash_at=crash_at)
            acked = 0
            with engine_store(store):
                try:
                    engine = Engine.open(cfg)
                    for k, v in zip(keys, values, strict=True):
                        engine.put(k, v)
                        acked += 1
                except SimulatedCrash:
                    pass
            return backing, store, acked

        backing, store, _ = run(None)
        wal_sizes = [len(body) for k, (body, _) in backing.objects.items() if "/wal/" in k]
        worst = {"lost": -1}
        for crash_at in range(store.op_count + 1):
            backing, _, acked = run(crash_at)
            with engine_store(InMemoryStore(backing.objects)):
                got = dict(Engine.open(cfg).scan())
            kept = sum(1 for i in range(acked) if got.get(keys[i]) == values[i])
            if acked - kept > worst["lost"]:
                worst = {"lost": acked - kept, "acknowledged": acked, "crash_before_op": crash_at}
        rows.append(
            {
                "wal_batch_size": batch or None,
                "wal_objects": len(wal_sizes),
                "wal_bytes": sum(wal_sizes),
                # Scaled up from this run; WAL PUTs only, no flush and no WAL cleanup.
                "wal_puts_per_million_writes": len(wal_sizes) * 1_000_000 // writes,
                "storage_requests": store.op_count,
                "crashes": store.op_count + 1,
                "most_acknowledged_writes_lost": worst["lost"],
                "worst_crash": worst,
            }
        )
    return {"writes": writes, "key_plus_value_bytes": payload, "rows": rows}


def wal_cell_on_minio(batch: int = 10, writes: int = 1000) -> dict:
    """The same puts as one row of E3, on MinIO. PUTs of WAL objects and their
    Content-Length are counted in botocore's before-send hook."""
    from s3lsm import Engine, EngineConfig

    rng = random.Random(3)
    values = [rng.randbytes(VALUE_BYTES) for _ in range(writes)]
    cfg = EngineConfig(
        bucket=BUCKET,
        prefix=f"experiments/{uuid.uuid4().hex}",
        durability="batched_wal",
        wal_batch_size=batch,
        memtable_flush_threshold_bytes=NO_AUTO_FLUSH,
    )
    engine = Engine.open(cfg)
    puts: list[int] = []
    other: Counter[str] = Counter()

    def on_send(request, **_) -> None:
        if request.method == "PUT" and "/wal/" in request.url:
            puts.append(int(request.headers.get("Content-Length", 0)))
        else:
            other[request.method] += 1

    engine._store._client.meta.events.register("before-send.s3", on_send)
    for i in range(writes):
        engine.put(key(i), values[i])
    stored = engine._store.list_keys(cfg.prefix + "/")
    for k in stored:
        engine._store.delete(k)
    return {
        "wal_batch_size": batch,
        "writes": writes,
        "wal_objects": len(puts),
        "wal_bytes": sum(puts),
        "objects_listed_afterwards": len(stored),
        "other_requests_during_the_puts": sum(other.values()) - 1 - len(stored),
    }


# -- E4: deletes -----------------------------------------------------------------------


class _AllFiles:
    """A compaction plan with every live SSTable as input: a full compaction. The
    engine has no call for this; it drops tombstones only when a plan happens to
    include every file."""

    def plan(self, manifest):
        from s3lsm.compaction import CompactionJob

        tables = tuple(manifest.sstables)
        return CompactionJob(inputs=tables, output_level=max(1, *(s.level for s in tables)))


def deletes(n_keys: int = 20_000, per_flush: int = 2_000) -> dict:
    """Load ``n_keys`` in random order (a flush every ``per_flush`` puts, compacting
    after each flush until nothing is due). Then delete 9 of every 10 keys in the
    second quarter of the key space, flushing as before but without compacting.
    Measure a scan of that quarter by a new engine, and the bucket, at each stage."""
    from tests.recording_store import RecordingStore, engine_store

    from s3lsm import Engine, EngineConfig
    from s3lsm.record import TOMBSTONE
    from s3lsm.sstable import SSTableReader

    lo, hi = n_keys // 4, n_keys // 2
    doomed = [i for i in range(lo, hi) if i % 10]
    out = {
        "keys": n_keys,
        "range_keys": hi - lo,
        "deleted": len(doomed),
        "left_in_range": hi - lo - len(doomed),
        "strategies": {},
    }
    for strategy in ("tiered", "leveled"):
        cfg = EngineConfig(
            bucket="mem",
            prefix="e4",
            memtable_flush_threshold_bytes=NO_AUTO_FLUSH,
            compaction_strategy=strategy,
        )
        store = RecordingStore()
        rng = random.Random(4)
        stages = []

        def stage(name: str, compactions: int = 0, store=store, cfg=cfg, stages=stages) -> None:
            reader = Engine.open(cfg)
            store.reads.clear()
            rows = list(reader.scan(key(lo), key(hi)))
            requests, scan_bytes = len(store.reads), sum(n for _, n in store.reads)
            expected = hi - lo if name == "loaded" else hi - lo - len(doomed)
            assert len(rows) == expected, (name, len(rows))
            live = dict(reader.scan())
            manifest = reader.current_manifest()
            live_keys = {s.key for s in manifest.sstables}
            obsolete_keys = {o.key for o in manifest.obsolete}
            size = {k: len(body) for k, (body, _) in store.objects.items()}
            tables = [k for k in size if "/sstable/" in k]
            tombstones = sum(
                1
                for k in live_keys
                for _, v in SSTableReader(store.objects[k][0]).items()
                if v is TOMBSTONE
            )
            live_bytes = sum(len(k) + len(v) for k, v in live.items())
            stages.append(
                {
                    "stage": name,
                    "compactions_run": compactions,
                    "scan_requests": requests,
                    "scan_bytes": scan_bytes,
                    "scan_rows": len(rows),
                    "scan_sstables_opened": reader.last_scan_sstables_opened,
                    "live_sstables": len(live_keys),
                    "tombstones_in_live_sstables": tombstones,
                    "live_key_plus_value_bytes": live_bytes,
                    "bucket_bytes": sum(size.values()),
                    "bucket_over_live": round(sum(size.values()) / live_bytes, 3),
                    "bytes_live_sstables": sum(size[k] for k in live_keys),
                    "bytes_obsolete_sstables": sum(size[k] for k in tables if k in obsolete_keys),
                    "bytes_orphan_sstables": sum(
                        size[k] for k in tables if k not in live_keys | obsolete_keys
                    ),
                    "bytes_manifests": sum(n for k, n in size.items() if "/manifest/" in k),
                    "manifest_objects": sum(1 for k in size if "/manifest/" in k),
                }
            )

        def compact_until_done(engine) -> int:
            n = 0
            while engine.maybe_compact() is not None:
                n += 1
            return n

        with engine_store(store):
            e = Engine.open(cfg)
            order = list(range(n_keys))
            rng.shuffle(order)
            for n, i in enumerate(order, 1):
                e.put(key(i), rng.randbytes(VALUE_BYTES))
                if n % per_flush == 0:
                    e.flush()
                    compact_until_done(e)
            stage("loaded")
            rng.shuffle(doomed)
            for n, i in enumerate(doomed, 1):
                e.delete(key(i))
                if n % per_flush == 0:
                    e.flush()
            e.flush()
            stage("after the deletes")
            stage("after normal compaction", compact_until_done(e))
            strategy_obj, e._strategy = e._strategy, _AllFiles()
            assert e.maybe_compact() is not None
            e._strategy = strategy_obj
            stage("after a full compaction", 1)
            e.collect_garbage(grace_seconds=0, now=datetime.now(UTC) + timedelta(days=1))
            stage("after GC")
        out["strategies"][strategy] = stages
    return out


# -- E5: small files -------------------------------------------------------------------


def _compact_all(engine) -> None:
    while engine.maybe_compact() is not None:
        pass


def small_files(
    rows: int = 10_000, per_flush: tuple[int, ...] = (10, 100, 1_000, 10_000), gets: int = 20
) -> dict:
    """Load ``rows`` distinct keys in random order with a flush every n puts, without
    compaction and with it (tiered, after every flush until nothing is due). Then run GC.
    Before and after GC: what the bucket holds, a scan of the first 100 keys by a new
    engine, and ``gets`` gets of stored keys, each by a new engine."""
    from tests.recording_store import RecordingStore, engine_store

    from s3lsm import Engine, EngineConfig

    cfg = EngineConfig(bucket="mem", prefix="e5", memtable_flush_threshold_bytes=NO_AUTO_FLUSH)
    sample = random.Random(6).sample(range(rows), gets)

    def measure(store) -> dict:
        size = {k: len(body) for k, (body, _) in store.objects.items()}
        manifests = [n for k, n in size.items() if "/manifest/" in k]
        reader = Engine.open(cfg)
        live = reader.current_manifest().sstables
        store.reads.clear()
        reader = Engine.open(cfg)
        assert len(list(reader.scan(key(0), key(100)))) == 100
        scan = [n for _, n in store.reads]
        per_get = []
        for i in sample:
            store.reads.clear()
            assert Engine.open(cfg).get(key(i)) is not None
            per_get.append([n for _, n in store.reads])
        return {
            "live_sstables": len(live),
            "live_sstable_bytes": sum(s.size_bytes for s in live),
            "sstable_objects": sum(1 for k in size if "/sstable/" in k),
            "manifest_objects": len(manifests),
            "manifest_bytes": sum(manifests),
            "current_manifest_bytes": len(reader.current_manifest().to_json()),
            "bucket_bytes": sum(size.values()),
            "scan_requests": len(scan),
            "scan_bytes": sum(scan),
            "scan_sstables_opened": reader.last_scan_sstables_opened,
            "get_requests_mean": round(sum(len(g) for g in per_get) / gets, 2),
            "get_requests_min_max": [min(map(len, per_get)), max(map(len, per_get))],
            "get_bytes_mean": round(sum(map(sum, per_get)) / gets),
        }

    cells = []
    for compaction in (False, True):
        for n in per_flush:
            store = RecordingStore()
            rng = random.Random(5)
            with engine_store(store):
                engine = Engine.open(cfg)
                order = list(range(rows))
                rng.shuffle(order)
                for done, i in enumerate(order, 1):
                    engine.put(key(i), rng.randbytes(VALUE_BYTES))
                    if done % n == 0:
                        engine.flush()
                        if compaction:
                            _compact_all(engine)
                before = measure(store)
                later = datetime.now(UTC) + timedelta(days=1)
                deleted = engine.collect_garbage(grace_seconds=0, now=later)
                cells.append(
                    {
                        "compaction": compaction,
                        "rows_per_flush": n,
                        "before_gc": before,
                        "sstables_deleted_by_gc": len(deleted),
                        "after_gc": measure(store),
                    }
                )
    payload = rows * (len(key(0)) + VALUE_BYTES)
    return {"rows": rows, "key_plus_value_bytes": payload, "gets": gets, "cells": cells}


# -- E6: key order -----------------------------------------------------------------------


def key_order(events: int = 20_000, customers: int = 100, per_flush: int = 2_000) -> dict:
    """The same events, arriving in time order, stored under three keys. Two questions,
    each asked by a new engine: the last 1% of time, and one customer. The scan uses a
    key range when the layout allows one; else it reads everything and filters."""
    from tests.recording_store import RecordingStore, engine_store

    from s3lsm import Engine, EngineConfig

    cfg = EngineConfig(bucket="mem", prefix="e6", memtable_flush_threshold_bytes=NO_AUTO_FLUSH)
    rng = random.Random(7)
    data = [
        (t, rng.randrange(customers), f"{rng.getrandbits(64):016x}", rng.randbytes(80))
        for t in range(events)
    ]
    layouts = {
        "time first": lambda t, c, rid: f"{t:08d}/c{c:03d}",
        "customer first": lambda t, c, rid: f"c{c:03d}/{t:08d}",
        "random id": lambda t, c, rid: rid,
    }
    since, customer = events - events // 100, 7
    questions = {
        "last 1% of time": lambda t, c: t >= since,
        "one customer": lambda t, c: c == customer,
    }
    ranges = {
        ("time first", "last 1% of time"): (f"{since:08d}", None),
        ("customer first", "one customer"): (f"c{customer:03d}/", f"c{customer:03d}0"),
    }
    cells = []
    for compaction in (False, True):
        for layout, make_key in layouts.items():
            store = RecordingStore()
            with engine_store(store):
                engine = Engine.open(cfg)
                for n, (t, c, rid, noise) in enumerate(data, 1):
                    engine.put(make_key(t, c, rid), f"{t:08d}|{c:03d}|".encode() + noise)
                    if n % per_flush == 0:
                        engine.flush()
                        if compaction:
                            _compact_all(engine)
                live = engine.current_manifest().sstables
                for question, wanted in questions.items():
                    reader = Engine.open(cfg)
                    store.reads.clear()
                    found = 0
                    for _, v in reader.scan(*ranges.get((layout, question), (None, None))):
                        found += wanted(int(v[:8]), int(v[9:12]))
                    assert found == sum(wanted(t, c) for t, c, _, _ in data)
                    cells.append(
                        {
                            "compaction": compaction,
                            "layout": layout,
                            "question": question,
                            "uses_a_key_range": (layout, question) in ranges,
                            "rows_found": found,
                            "sstables_opened": reader.last_scan_sstables_opened,
                            "live_sstables": len(live),
                            "requests": len(store.reads),
                            "bytes": sum(n for _, n in store.reads),
                        }
                    )
    return {"events": events, "customers": customers, "per_flush": per_flush, "cells": cells}


# -- E7: number of files ------------------------------------------------------------------


def file_count(
    rows: int = 100_000,
    file_counts: tuple[int, ...] = (1, 10, 100, 1_000, 10_000),
    gets: int = 20,
    changed: int = 100,
) -> dict:
    """The same rows in one flush, then one leveled compaction that cuts its output into n
    files (``compaction_target_file_bytes``). All files stay on level 1: the limit on the
    files of a level is turned off, so that only the number of files differs.

    For each n: ``gets`` gets of stored keys, each by a new engine. Then, each time from
    the loaded state and with a new engine: change ``changed`` neighbouring rows, change as
    many rows spread evenly over the key range, or delete neighbouring rows; flush, merge.
    Bytes read and written cover the flush and the merge. Written means new SSTables and
    manifests; the pointer (two swaps of about 100 bytes) is left out.

    ``default_level_limit`` repeats the load with the default limit (leveled_fanout=10)."""
    from tests.recording_store import RecordingStore, engine_store

    from s3lsm import Engine, EngineConfig
    from s3lsm.record import TOMBSTONE
    from s3lsm.sstable import SSTableReader, entry_size

    rng = random.Random(8)
    data = [(key(i), rng.randbytes(VALUE_BYTES)) for i in range(rows)]
    entry_bytes = sum(entry_size(k.encode(), v) for k, v in data)
    sample = random.Random(9).sample(range(rows), gets)
    first = rows // 2 + changed // 2  # not the first row of a file
    near = range(first, first + changed)
    spread = range(rows // changed // 2, rows, rows // changed)

    def config(files: int, **options) -> EngineConfig:
        return EngineConfig(
            bucket="mem",
            prefix="e7",
            memtable_flush_threshold_bytes=NO_AUTO_FLUSH,
            compaction_strategy="leveled",
            leveled_l0_max=1,
            compaction_target_file_bytes=entry_bytes // files,
            **options,
        )

    def load(cfg: EngineConfig) -> tuple[RecordingStore, int]:
        store = RecordingStore()
        with engine_store(store):
            engine = Engine.open(cfg)
            for k, v in data:
                engine.put(k, v)
            engine.flush()
            jobs = 0
            while engine.maybe_compact() is not None:
                jobs += 1
        return store, jobs

    def change(cfg: EngineConfig, loaded: RecordingStore, touched: range, delete: bool) -> dict:
        store = RecordingStore()
        store.objects.update(loaded.objects)
        new = random.Random(10)
        with engine_store(store):
            engine = Engine.open(cfg)
            tables = engine.current_manifest().sstables
            keys = [key(i).encode() for i in touched]
            holding = sum(any(s.min_key <= k <= s.max_key for k in keys) for s in tables)
            engine = Engine.open(cfg)
            store.reads.clear()
            values = {}
            for i in touched:
                if delete:
                    engine.delete(key(i))
                else:
                    values[i] = new.randbytes(VALUE_BYTES)
                    engine.put(key(i), values[i])
            engine.flush()
            stats = engine.maybe_compact()
            assert engine.maybe_compact() is None
            reads = list(store.reads)
            written = {
                k: len(b) for k, (b, _) in store.objects.items() if k not in loaded.objects
            }
            reader = Engine.open(cfg)
            live = dict(reader.scan())
            assert len(live) == rows - (changed if delete else 0)
            assert all(live.get(key(i).encode()) == values.get(i) for i in touched)
            tombstones = sum(
                v is TOMBSTONE
                for s in reader.current_manifest().sstables
                for _, v in SSTableReader(store.objects[s.key][0]).items()
            )
        manifest_read = sum(n for k, n in reads if "/manifest/" in k)
        manifest_written = sum(n for k, n in written.items() if "/manifest/" in k)
        return {
            "files_holding_a_changed_row": holding,
            "files_merged": stats.inputs_read - 1,  # without the flushed file
            "read_requests": len(reads),
            "objects_written": len(written),
            "bytes_read": sum(n for _, n in reads),
            "bytes_written": sum(written.values()),
            "manifest_bytes_read": manifest_read,
            "manifest_bytes_written": manifest_written,
            "bytes_total": sum(n for _, n in reads) + sum(written.values()),
            "tombstones_left": tombstones,
        }

    cells = []
    for files in file_counts:
        cfg = config(files, leveled_fanout=10**9)
        loaded, _ = load(cfg)
        with engine_store(loaded):
            manifest = Engine.open(cfg).current_manifest()
            assert len(manifest.sstables) == files
            per_get = []
            for i in sample:
                loaded.reads.clear()
                assert Engine.open(cfg).get(key(i)) == data[i][1]
                per_get.append(list(loaded.reads))
        cells.append(
            {
                "files": files,
                "rows_per_file": rows // files,
                "largest_file_bytes": max(s.size_bytes for s in manifest.sstables),
                "sstable_bytes": sum(s.size_bytes for s in manifest.sstables),
                "manifest_bytes": len(manifest.to_json()),
                "get_requests_mean": round(sum(map(len, per_get)) / gets, 2),
                "get_bytes_mean": round(sum(n for g in per_get for _, n in g) / gets),
                "get_manifest_bytes_mean": round(
                    sum(n for g in per_get for k, n in g if "/manifest/" in k) / gets
                ),
                "change_neighbouring": change(cfg, loaded, near, delete=False),
                "change_spread": change(cfg, loaded, spread, delete=False),
                "delete_neighbouring": change(cfg, loaded, near, delete=True),
            }
        )
    limits = []
    for files in [n for n in file_counts if 10 < n <= 1_000]:
        cfg = config(files)
        store, jobs = load(cfg)
        with engine_store(store):
            levels = Counter(s.level for s in Engine.open(cfg).current_manifest().sstables)
        limits.append(
            {
                "files": files,
                "compactions_until_nothing_is_due": jobs,
                "files_per_level": {str(n): levels[n] for n in sorted(levels)},
            }
        )
    payload = sum(len(k) + len(v) for k, v in data)
    return {
        "rows": rows,
        "key_plus_value_bytes": payload,
        "gets": gets,
        "changed_rows": changed,
        "cells": cells,
        "default_level_limit": limits,
    }


# -- E8: transactions -------------------------------------------------------------------


def transactions(
    transfers: int = 200, accounts: int = 10, writer_counts: tuple[int, ...] = (1, 2, 4, 8)
) -> dict:
    """Two parts, both with engines that take turns, one step at a time.

    ``sums``: one or two writers move random amounts between the same accounts, in turn.
    After every step a reader adds up all accounts with one scan. A second reader gets one
    account per step and adds them up at the end of a round. The right sum never changes.

    ``writers``: each writer moves money between two accounts of its own, so nobody can
    disturb anybody. Which writer does its next step is random (fixed seed)."""
    from tests.crash.faulty_store import FaultyStore, InMemoryStore
    from tests.recording_store import engine_store

    from s3lsm import Engine, EngineConfig, VersionConflict

    base = EngineConfig(bucket="mem", prefix="e8", memtable_flush_threshold_bytes=NO_AUTO_FLUSH)
    small = EngineConfig(bucket="mem", prefix="e8", memtable_flush_threshold_bytes=64)
    names = [f"acct{i:02d}" for i in range(accounts)]
    right = 100 * accounts

    def fill(keys: list[str]) -> None:
        e = Engine.open(base)
        for k in keys:
            e.put(k, "100")
        e.flush()

    def transfer(engine, how: str, src: str, dst: str, amount: int, count: Counter):
        """One transfer; yields between its steps. A rejected transaction starts again."""
        if how != "transaction":
            a = int(engine.get(src))
            yield
            b = int(engine.get(dst))
            yield
            engine.put(src, str(a - amount))
            yield
            engine.put(dst, str(b + amount))
            if how == "flush":
                yield
                engine.flush()
            count["committed"] += 1
            return
        while True:
            try:
                with engine.transaction() as tx:
                    a = int(tx.get(src))
                    yield
                    b = int(tx.get(dst))
                    yield
                    tx.put(src, str(a - amount))
                    yield
                    tx.put(dst, str(b + amount))
                    yield
                count["committed"] += 1
                return
            except VersionConflict:
                count["rejected"] += 1
                yield

    def get_rounds(how: str, count: Counter):
        """The reader with one get per step; a transaction without writes if ``how`` is one."""
        engine = Engine.open(base)
        while True:
            if how == "transaction":
                with engine.transaction() as tx:
                    total = 0
                    for k in names:
                        total += int(tx.get(k))
                        yield
            else:
                total = 0
                for k in names:
                    total += int(engine.get(k))
                    yield
            count["get_sums"] += 1
            count["get_sums_wrong"] += total != right

    def sums(how: str, writers: int) -> dict:
        cfg = small if how == "small memtable" else base
        rng = random.Random(8)
        jobs = [(*rng.sample(names, 2), rng.randint(1, 50)) for _ in range(transfers)]
        count: Counter[str] = Counter()

        def work(engine, mine: list):
            for src, dst, amount in mine:
                yield from transfer(engine, how, src, dst, amount, count)
                yield

        with engine_store(InMemoryStore()):
            fill(names)
            engines = [Engine.open(cfg) for _ in range(writers)]
            running = [work(e, jobs[i::writers]) for i, e in enumerate(engines)]
            scanner, getter = Engine.open(base), get_rounds(how, count)
            while running:
                for w in list(running):
                    try:
                        next(w)
                    except StopIteration:
                        running.remove(w)
                    count["scans"] += 1
                    count["scans_wrong"] += sum(int(v) for _, v in scanner.scan()) != right
                    next(getter)
            getter.close()
            for e in engines:
                e.flush()
            final = sum(int(v) for _, v in Engine.open(base).scan())
        return {
            "how": how,
            "writers": writers,
            "transfers": count["committed"],
            "rejected": count["rejected"],
            "sums_by_scan": count["scans"],
            "sums_by_scan_wrong": count["scans_wrong"],
            "sums_by_gets": count["get_sums"],
            "sums_by_gets_wrong": count["get_sums_wrong"],
            "final_sum": final,
            "right_sum": right,
        }

    def separate(how: str, writers: int, compactor: bool = False) -> dict:
        rng = random.Random(9)
        backing = InMemoryStore()
        store = FaultyStore(backing)  # no faults; used for its request counter
        count: Counter[str] = Counter()
        compactor_requests = 0

        def work(i: int):
            engine = Engine.open(base)
            while True:
                yield from transfer(engine, how, f"w{i}-a", f"w{i}-b", 1, count)
                count[f"writer {i}"] += 1

        with engine_store(store):
            fill([f"w{i}-{x}" for i in range(writers) for x in "ab"])
            running = [work(i) for i in range(writers)]
            housekeeper = Engine.open(base)
            store.op_count = 0
            while count["committed"] < transfers:
                next(rng.choice(running))
                if compactor:
                    before = store.op_count
                    count["compactions"] += housekeeper.maybe_compact() is not None
                    compactor_requests += store.op_count - before
            requests = store.op_count - compactor_requests
            for w in running:
                w.close()
            fresh = Engine.open(base)
            assert sum(int(v) for _, v in fresh.scan()) == 200 * writers
            manifest = fresh.current_manifest()
        listed = {s.key for s in manifest.sstables} | {o.key for o in manifest.obsolete}
        tables = [k for k in backing.objects if "/sstable/" in k]
        per_writer = [count[f"writer {i}"] for i in range(writers)]
        return {
            "how": how,
            "writers": writers,
            "compactor": compactor,
            "committed": count["committed"],
            "rejected": count["rejected"],
            "requests_per_committed_transfer": round(requests / count["committed"], 2),
            "orphan_sstables": len([k for k in tables if k not in listed]),
            "compactions": count["compactions"],
            "fewest_and_most_per_writer": [min(per_writer), max(per_writer)],
        }

    return {
        "transfers": transfers,
        "accounts": accounts,
        "sums": [
            sums(how, writers)
            for writers in (1, 2)
            for how in ("small memtable", "flush", "transaction")
        ],
        "writers": [
            separate(how, writers) for how in ("flush", "transaction") for writers in writer_counts
        ]
        + [separate("transaction", 1, compactor=True)],
    }


# -- driver ----------------------------------------------------------------------------


def _git(*args: str) -> bytes:
    return subprocess.run(["git", *args], cwd=REPO, stdout=subprocess.PIPE, check=True).stdout


def run_worker(src: Path, name: str) -> dict:
    """Run one experiment in a new process with ``src`` first on the import path."""
    out = subprocess.run(
        [sys.executable, "-W", "ignore", __file__, "--worker", name],
        env={**os.environ, "PYTHONPATH": str(src)},
        stdout=subprocess.PIPE,
        check=True,
        text=True,
    ).stdout
    result = json.loads(out)
    assert result["src"] == str(src), f"measured {result['src']}, wanted {src}"
    return result["result"]


WORKERS = {"damaged_data": damaged_data}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--minio", action="store_true", help="repeat one cell of E3 on MinIO")
    parser.add_argument("--worker", help=argparse.SUPPRESS)
    parser.add_argument("--out", default=str(REPO / "docs" / "experiments.json"))
    args = parser.parse_args()
    logging.disable(logging.WARNING)  # the GC warning about grace_seconds=0

    if args.worker:
        import s3lsm

        src = str(Path(s3lsm.__file__).resolve().parent.parent)
        print(json.dumps({"src": src, "result": WORKERS[args.worker]()}))
        return

    report: dict = {
        "store": "in-memory model of S3 (tests/crash/faulty_store.py), not MinIO",
        "src_commit": _git("log", "-1", "--format=%h", "--", "src").decode().strip(),
        "before_commit": BEFORE,
    }
    print("E1 lost updates ...", flush=True)
    report["e1_lost_updates"] = lost_updates()
    print("E2 damaged data ...", flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        tarfile.open(fileobj=io.BytesIO(_git("archive", BEFORE, "src"))).extractall(tmp)
        report["e2_damaged_data"] = {
            "before": run_worker(Path(tmp) / "src", "damaged_data"),
            "after": run_worker(REPO / "src", "damaged_data"),
        }
    print("E3 log batch size ...", flush=True)
    report["e3_wal_batches"] = wal_batches()
    print("E4 deletes ...", flush=True)
    report["e4_deletes"] = deletes()
    print("E5 small files ...", flush=True)
    report["e5_small_files"] = small_files()
    print("E6 key order ...", flush=True)
    report["e6_key_order"] = key_order()
    print("E7 number of files ...", flush=True)
    report["e7_file_count"] = file_count()
    print("E8 transactions ...", flush=True)
    report["e8_transactions"] = transactions()
    if args.minio:
        print("E3 cell on MinIO ...", flush=True)
        report["e3_minio_cross_check"] = wal_cell_on_minio()
    Path(args.out).write_text(json.dumps(report, indent=2) + "\n")
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
