"""Ranged reads: a point get fetches SSTable metadata once, then one block.

Runs on the in-memory store, which logs the size of every read; the last test
repeats the main check over HTTP against MinIO.
"""

from __future__ import annotations

import random
from dataclasses import replace

import pytest

from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from s3lsm.errors import CorruptSSTable
from s3lsm.record import TOMBSTONE
from s3lsm.sstable import SSTableReader, encode_sstable
from tests.recording_store import RecordingStore, engine_store

CONFIG = EngineConfig(bucket="mem", prefix="t", memtable_flush_threshold_bytes=1 << 30)
VALUE = b"v" * 100
# One entry is 4 + 6 + 1 + 4 + 100 = 115 bytes, so a block overshoots 4096 by less.
MAX_BLOCK = CONFIG.block_size + 115


def _key(i: int) -> bytes:
    return f"{i:06d}".encode()


def _filled_store(n: int = 8000) -> RecordingStore:
    """One SSTable of about 0.9 MB holding the even keys below 2n."""
    store = RecordingStore()
    with engine_store(store):
        e = Engine.open(CONFIG)
        for i in range(n):
            e.put(_key(2 * i), VALUE)
        e.flush()
    store.reads.clear()
    return store


def _open(store: RecordingStore, config: EngineConfig = CONFIG) -> Engine:
    with engine_store(store):
        return Engine.open(config)


def test_cold_get_reads_metadata_and_one_block_not_the_whole_sstable():
    store = _filled_store()
    e = _open(store)
    size = e.current_manifest().sstables[0].size_bytes
    store.reads.clear()

    assert e.get(_key(5000)) == VALUE
    reads = store.reads_of("sstable/")
    assert sum(reads) < size // 10
    assert len(reads) == 2  # tail (footer + bloom + index), then the block
    assert reads[-1] <= MAX_BLOCK


def test_second_get_reuses_the_metadata():
    store = _filled_store()
    e = _open(store)
    e.get(_key(5000))
    store.reads.clear()

    assert e.get(_key(9000)) == VALUE
    reads = store.reads_of("sstable/")
    assert len(reads) == 1 and 0 < reads[0] <= MAX_BLOCK


def test_bloom_miss_reads_no_block():
    store = _filled_store()
    e = _open(store)
    e.get(_key(5000))  # metadata is cached now
    store.reads.clear()

    misses = [_key(2 * i + 1) for i in range(1000, 1300)]
    assert all(e.get(k) is None for k in misses)
    # Only bloom false positives (built for 1%) may read a block.
    assert len(store.reads_of("sstable/")) <= len(misses) * 0.05


def test_cold_bloom_miss_reads_metadata_only():
    store = _filled_store()
    e = _open(store)
    size = e.current_manifest().sstables[0].size_bytes
    store.reads.clear()

    assert e.get(_key(5001)) is None
    reads = store.reads_of("sstable/")
    assert len(reads) == 1 and reads[0] < size // 10


def test_narrow_scan_reads_only_overlapping_blocks_in_one_request():
    store = _filled_store()
    e = _open(store)
    e.get(_key(0))
    store.reads.clear()

    got = [k for k, _ in e.scan(_key(4000), _key(4200))]
    assert got == [_key(i) for i in range(4000, 4200, 2)]
    reads = store.reads_of("sstable/")
    assert len(reads) == 1 and reads[0] <= 5 * MAX_BLOCK


def test_metadata_cache_stays_within_its_byte_limit():
    store = RecordingStore()
    with engine_store(store):
        writer = Engine.open(CONFIG)
        for t in range(6):  # six SSTables with overlapping key ranges
            for i in range(500):
                writer.put(_key(6 * i + t), VALUE)
            writer.flush()
    probe = _open(store)
    probe.get(_key(305))  # in the newest SSTable, so only that one is opened
    one = probe._reader_cache.used_bytes
    assert one > 0

    limit = one * 7 // 2  # room for three SSTables' metadata, not for six
    e = _open(store, replace(CONFIG, sstable_metadata_cache_bytes=limit))
    for t in range(6):
        assert e.get(_key(600 + t)) == VALUE  # still correct while evicting
        assert e._reader_cache.used_bytes <= limit
    assert 0 < len(e._reader_cache) <= 3

    uncached = _open(store, replace(CONFIG, sstable_metadata_cache_bytes=0))
    assert uncached.get(_key(600)) == VALUE
    assert len(uncached._reader_cache) == 0


@pytest.mark.parametrize("tail_guess", [1, 64, 700, 1 << 20])
def test_ranged_reader_matches_whole_blob_reader(tail_guess):
    """Same answers for every key, whether the first read is too short, partly
    covers the metadata, or covers the whole object."""
    rng = random.Random(7)
    items = [
        (_key(i), TOMBSTONE if rng.random() < 0.2 else rng.randbytes(rng.randrange(60)))
        for i in sorted(rng.sample(range(3000), 1000))
    ]
    blob = encode_sstable(items, block_size=512)
    whole = SSTableReader(blob)
    ranged = SSTableReader.open_ranged(
        lambda off, n: blob[off : off + n], len(blob), tail_guess=tail_guess
    )
    for i in range(-1, 3001):
        k = b"" if i < 0 else _key(i)
        assert ranged.lookup(k) == whole.lookup(k)
    assert list(ranged.items()) == list(whole.items()) == items
    assert list(ranged.scan(_key(700), _key(900))) == list(whole.scan(_key(700), _key(900)))


def test_ranged_reader_rejects_an_object_of_the_wrong_size():
    blob = encode_sstable([(_key(i), VALUE) for i in range(100)])

    def read(off: int, n: int) -> bytes:
        return blob[off : off + n]

    for wrong in (len(blob) + 10, len(blob) - 10, 3):
        with pytest.raises(CorruptSSTable):
            SSTableReader.open_ranged(read, wrong)


def test_short_block_read_raises_instead_of_answering_absent():
    blob = encode_sstable([(_key(i), VALUE) for i in range(1000)])
    short = False

    def read(off: int, n: int) -> bytes:
        return blob[off : off + (0 if short else n)]

    reader = SSTableReader.open_ranged(read, len(blob), tail_guess=64)
    short = True
    with pytest.raises(CorruptSSTable):
        reader.lookup(_key(500))


def test_footer_offsets_must_match_the_object_size():
    shifted = b"x" * 10 + encode_sstable([(_key(i), VALUE) for i in range(100)])
    with pytest.raises(CorruptSSTable, match="offsets"):
        SSTableReader(shifted)


@pytest.mark.integration
def test_ranged_get_over_http(config):
    """Same check on real HTTP: count GETs and the Content-Length MinIO sends."""
    writer = Engine.open(config)
    for i in range(4000):
        writer.put(_key(2 * i), VALUE)
    size = writer.flush().size_bytes

    e = Engine.open(config)
    lengths: list[int] = []
    e._store._client.meta.events.register(
        "after-call.s3.GetObject", lambda parsed, **kw: lengths.append(parsed["ContentLength"])
    )
    assert e.get(_key(4000)) == VALUE
    assert len(lengths) == 4  # pointer, manifest, SSTable tail, block
    assert sum(lengths) < size // 5
    assert lengths[-1] <= MAX_BLOCK
