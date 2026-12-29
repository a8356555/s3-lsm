"""GC grace when two branches stop using the same file at different times.

In-memory model of S3 (tests/crash/faulty_store.py), not MinIO.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import s3lsm.engine as engine_mod
from tests.flaky_store import _open


def test_gc_grace_counts_from_the_last_branch_that_stopped_using_a_file(store, monkeypatch):
    main = _open()
    main.put("a", "1")
    main.flush()
    main.put("b", "2")
    main.flush()
    dev = main.branch("dev")
    t0 = datetime.now(UTC)
    assert main.maybe_compact()  # main stops using both files at t0
    held_by_a_dev_reader = [s.key for s in dev.current_manifest().sstables]

    later = t0 + timedelta(hours=2)
    monkeypatch.setattr(engine_mod, "_now_iso", lambda: later.strftime(engine_mod._ISO))
    assert dev.maybe_compact()  # dev stops using them two hours later

    one_second_after = later + timedelta(seconds=1)
    assert main.collect_garbage(grace_seconds=3600, now=one_second_after) == []
    assert all(k in store.objects for k in held_by_a_dev_reader)

    after_grace = later + timedelta(seconds=3600)
    assert sorted(main.collect_garbage(grace_seconds=3600, now=after_grace)) == sorted(
        held_by_a_dev_reader
    )
