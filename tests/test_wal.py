"""WAL resurrection guard (ADR-0004 hardening). Requires MinIO.

The verifier showed that a stray/old WAL object (seq already made durable in a
committed SSTable) could resurrect superseded data if replayed. The guard: replay
skips WAL objects whose seq <= the committed ``flushed_wal_seq``. This test plants
exactly such a stale WAL object and asserts it does NOT resurrect.
"""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from s3lsm.engine import Engine
from s3lsm.store import ObjectStore

pytestmark = [pytest.mark.integration, pytest.mark.slow]


def test_replay_skips_superseded_wal_object(config):
    cfg = replace(config, durability="batched_wal", wal_batch_size=1)
    e = Engine.open(cfg)
    e.put("k", "committed")
    e.flush()  # commits the SSTable + records flushed_wal_seq; retires the WAL

    fw = e.current_manifest().flushed_wal_seq
    assert fw >= 0  # a WAL object really was flushed

    # Plant a STALE WAL object at a seq already made durable (<= flushed_wal_seq)
    # that tries to resurrect "k" with a different value.
    store = ObjectStore(cfg)
    stale_key = cfg.key("wal", f"{fw:020d}-stale000.json")
    stale = {"ops": [["put", b"k".hex(), b"RESURRECTED".hex()]]}
    store.put_if_absent(stale_key, json.dumps(stale).encode())

    # A fresh engine must SKIP the stale WAL (seq <= flushed_wal_seq) and return
    # the committed value — not the resurrected one.
    recovered = Engine.open(cfg)
    assert recovered.get("k") == b"committed"


def test_new_writes_after_reopen_are_not_treated_as_stale(config):
    # Guard against the seq-reuse footgun: after reopening, the WAL writer must
    # start ABOVE the committed flushed_wal_seq, so a genuinely new (unflushed)
    # write survives a subsequent crash rather than being filtered as superseded.
    cfg = replace(config, durability="batched_wal", wal_batch_size=1)
    e = Engine.open(cfg)
    e.put("a", "1")
    e.flush()
    fw = e.current_manifest().flushed_wal_seq

    e2 = Engine.open(cfg)
    e2.put("b", "2")  # new unflushed write; its WAL seq must be > fw
    # simulate crash: do NOT flush. A fresh reopen must still recover "b".
    e2._wal.flush_batch()  # ensure the batch is durable (already is at batch_size=1)
    recovered = Engine.open(cfg)
    assert recovered.get("a") == b"1"  # committed
    assert recovered.get("b") == b"2"  # unflushed but WAL-recovered
    assert e2._wal.last_written_seq > fw