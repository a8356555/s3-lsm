"""WAL crash recovery (ADR-0004): the batch Phase 1 loses, WAL recovers.

Anti-fraud: a REAL child process is REALLY SIGKILL'd at the after-sstable-put
seam (SSTable written, manifest not committed). We assert the WAL object was
physically present at crash time, and that a fresh engine recovers the victim
write — the exact datum the Phase-1 crash test proves is LOST without a WAL.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from s3lsm.store import ObjectStore

pytestmark = [pytest.mark.integration, pytest.mark.slow]

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SRC = _REPO_ROOT / "src"
_CHILD = Path(__file__).with_name("_crash_child_wal.py")


def test_wal_recovers_batch_lost_without_wal(minio_available, tmp_path):
    bucket = "s3lsm-test"
    prefix = f"crashwal/{uuid.uuid4().hex}"
    sentinel = tmp_path / "reached"

    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(_SRC), env.get("PYTHONPATH", "")])

    proc = subprocess.Popen(
        [sys.executable, str(_CHILD), bucket, prefix, str(sentinel)], env=env
    )
    try:
        deadline = time.time() + 30
        while not sentinel.exists():
            if proc.poll() is not None:
                raise AssertionError(f"child exited early (rc={proc.returncode})")
            if time.time() > deadline:
                raise AssertionError("child never reached the crash seam within 30s")
            time.sleep(0.05)
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)

    assert proc.returncode == -signal.SIGKILL  # ⚠ really killed, not a clean return

    config = EngineConfig(
        bucket=bucket, prefix=prefix, durability="batched_wal", wal_batch_size=1
    )
    store = ObjectStore(config)

    # ⚠ the victim's WAL object physically survived the crash (retire happens
    # only AFTER commit, which never ran)
    wal_objects = store.list_keys(config.key("wal"))
    assert len(wal_objects) >= 1, wal_objects

    # ⚠ a fresh engine replays the WAL and recovers the victim — the datum the
    # Phase-1 (no-WAL) crash test proves is LOST
    recovered = Engine.open(config)
    assert recovered.get("baseline") == b"survives"
    assert recovered.get("victim") == b"recovered-by-wal"
