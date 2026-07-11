"""Child process for the WAL crash-recovery test. NOT a test module.

Same seam as the Phase 1 crash child, but with ``durability="batched_wal"`` and
``wal_batch_size=1`` so the victim write is persisted to a WAL object BEFORE the
flush. The parent SIGKILLs at the after-sstable-put seam (SSTable written,
manifest NOT committed). On restart, WAL replay must recover the victim batch
that Phase 1 lost.

Usage: python _crash_child_wal.py <bucket> <prefix> <sentinel_path>
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

from s3lsm.config import EngineConfig
from s3lsm.engine import Engine


def main() -> None:
    bucket, prefix, sentinel_path = sys.argv[1], sys.argv[2], sys.argv[3]
    config = EngineConfig(
        bucket=bucket, prefix=prefix, durability="batched_wal", wal_batch_size=1
    )
    engine = Engine.open(config)

    engine.put("baseline", "survives")
    engine.flush()  # baseline committed AND its WAL retired

    def crash_seam() -> None:
        Path(sentinel_path).write_text("reached-after-sstable-put")
        while True:  # hang until the parent SIGKILLs us
            time.sleep(0.05)

    engine.on_after_sstable_put = crash_seam

    # victim: with wal_batch_size=1 this write is a durable WAL object immediately,
    # THEN flush() PUTs the SSTable and hangs in the seam before the commit.
    engine.put("victim", "recovered-by-wal")
    engine.flush()  # unreachable past the seam


if __name__ == "__main__":
    main()
