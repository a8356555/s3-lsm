"""Crash recovery: a crash mid-flush must never corrupt committed state.

Anti-fraud design: a REAL child process is spawned and REALLY killed with
SIGKILL at the after-sstable-put seam (no mocking of the store, no simulated
exception). We assert the child died by signal, that the orphan SSTable object
physically exists, and that it is NOT referenced by the committed manifest.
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
_CHILD = Path(__file__).with_name("_crash_child.py")


def test_crash_between_sstable_put_and_commit(minio_available, tmp_path):
    bucket = "s3lsm-test"
    prefix = f"crash/{uuid.uuid4().hex}"
    sentinel = tmp_path / "reached"

    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(_SRC), env.get("PYTHONPATH", "")])

    proc = subprocess.Popen(
        [sys.executable, str(_CHILD), bucket, prefix, str(sentinel)],
        env=env,
    )
    try:
        # wait for the child to reach the after-sstable-put seam
        deadline = time.time() + 30
        while not sentinel.exists():
            if proc.poll() is not None:
                raise AssertionError(
                    f"child exited early (rc={proc.returncode}) before reaching seam"
                )
            if time.time() > deadline:
                raise AssertionError("child never reached the crash seam within 30s")
            time.sleep(0.05)

        # kill it HARD, exactly at the seam
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)

    # ⚠ anti-fraud: the process really died from SIGKILL, not a clean return
    assert proc.returncode == -signal.SIGKILL

    config = EngineConfig(bucket=bucket, prefix=prefix)
    store = ObjectStore(config)

    # the crash happened AFTER the victim SSTable PUT → it must physically exist
    sstable_keys = store.list_keys(config.key("sstable"))
    assert len(sstable_keys) == 2, sstable_keys  # baseline + orphan victim

    # ...but the committed manifest must reference only the baseline SSTable
    engine = Engine.open(config)
    current = engine._manifests.load_current()
    assert current is not None
    manifest = current[0]
    assert manifest.seq == 1
    assert len(manifest.sstables) == 1
    referenced = {s.key for s in manifest.sstables}
    orphans = set(sstable_keys) - referenced
    assert len(orphans) == 1  # the victim SSTable is a real, unreferenced orphan

    # committed data intact; uncommitted flush is simply absent (no WAL, Phase 1)
    assert engine.get("baseline") == b"survives"
    assert engine.get("victim") is None
