"""Delayed deletion / garbage collection (ADR-0003). Requires MinIO.

Anti-fraud: assert the compaction inputs are PHYSICALLY present after compaction
(delayed, not eagerly deleted) and PHYSICALLY gone after GC — reading the bucket
directly, not just trusting the manifest.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from s3lsm.engine import Engine
from s3lsm.errors import NotFound
from s3lsm.store import ObjectStore

pytestmark = [pytest.mark.integration, pytest.mark.slow]


def test_compaction_delays_deletion_until_gc(config):
    cfg = replace(config, compaction_strategy="tiered", tiered_fanout=2)
    e = Engine.open(cfg)
    e.put("a", "1")
    e.flush()
    e.put("b", "2")
    e.flush()

    input_keys = {s.key for s in e.current_manifest().sstables}
    e.maybe_compact()
    store = ObjectStore(cfg)

    # after compaction: inputs are obsolete but MUST still physically exist
    obsolete = {o.key for o in e.current_manifest().obsolete}
    assert obsolete == input_keys
    present = set(store.list_keys(cfg.key("sstable")))
    assert input_keys <= present  # physically present (delayed deletion)
    # a reader holding the pre-compaction manifest can still fetch them
    for k in input_keys:
        assert store.get(k)  # does not raise

    # GC with a grace already elapsed (clock injected into the future)
    deleted = e.collect_garbage(grace_seconds=0, now=datetime.now(UTC) + timedelta(days=1))
    assert set(deleted) == input_keys
    assert e.current_manifest().obsolete == ()  # obsolete list pruned
    for k in input_keys:
        with pytest.raises(NotFound):
            store.get(k)  # physically gone


def test_gc_respects_grace_window(config):
    cfg = replace(config, compaction_strategy="tiered", tiered_fanout=2)
    e = Engine.open(cfg)
    e.put("a", "1")
    e.flush()
    e.put("b", "2")
    e.flush()
    input_keys = {s.key for s in e.current_manifest().sstables}
    e.maybe_compact()

    # grace not yet elapsed (now == just now, huge grace) → nothing deleted
    deleted = e.collect_garbage(grace_seconds=3600, now=datetime.now(UTC))
    assert deleted == []
    store = ObjectStore(cfg)
    for k in input_keys:
        assert store.get(k)  # still present
