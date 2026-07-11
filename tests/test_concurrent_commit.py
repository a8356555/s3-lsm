"""Concurrent commit: N writers flush at once, none lost, CAS retries happen.

Anti-fraud design: we assert (a) every writer's SSTable survives in the final
manifest (no lost update from the CAS race), AND (b) the total number of commit
attempts exceeds the number of writers — proving at least one writer actually
hit a 412 conflict and retried, rather than the writers happening to serialize.
"""

from __future__ import annotations

import threading

import pytest

from s3lsm.engine import Engine

pytestmark = [pytest.mark.integration, pytest.mark.slow]


def test_concurrent_flushes_no_lost_update(config):
    n_writers = 4
    barrier = threading.Barrier(n_writers)
    engines: list[Engine] = [Engine.open(config) for _ in range(n_writers)]
    errors: list[BaseException] = []

    def writer(i: int) -> None:
        try:
            engines[i].put(f"key{i}", f"val{i}")
            barrier.wait()  # line everyone up so the first commit is contended
            engines[i].flush()
        except BaseException as e:  # noqa: BLE001 - surface any thread failure
            errors.append(e)

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(n_writers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert not errors, errors

    # every writer's SSTable must be present — no lost update from the race
    reader = Engine.open(config)
    current = reader._manifests.load_current()
    assert current is not None
    manifest = current[0]
    assert manifest.seq == n_writers
    assert len(manifest.sstables) == n_writers

    # every key readable through the committed manifest
    for i in range(n_writers):
        assert reader.get(f"key{i}") == f"val{i}".encode()

    # ⚠ anti-fraud: a real CAS conflict+retry occurred. With N writers and no
    # contention the total would be exactly N; strictly more proves ≥1 retry.
    total_attempts = sum(e._manifests.commit_attempts for e in engines)
    assert total_attempts > n_writers, total_attempts
