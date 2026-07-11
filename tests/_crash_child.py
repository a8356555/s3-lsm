"""Child process for the crash-recovery test. NOT a test module itself.

Sequence:
  1. commit a baseline batch (must survive the crash)
  2. arm the after-sstable-put seam to write a sentinel file and then hang
  3. flush a victim batch → PUTs the SSTable object, hits the seam, hangs

The parent watches for the sentinel and SIGKILLs this process at that exact
point: after the victim SSTable object is durably written but before the
manifest commit. This is a real OS process being really killed — no mocking of
the storage layer.

Usage: python _crash_child.py <bucket> <prefix> <sentinel_path>
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

from s3lsm.config import EngineConfig
from s3lsm.engine import Engine


def main() -> None:
    bucket, prefix, sentinel_path = sys.argv[1], sys.argv[2], sys.argv[3]
    config = EngineConfig(bucket=bucket, prefix=prefix)
    engine = Engine.open(config)

    # 1. baseline — committed, must survive
    engine.put("baseline", "survives")
    engine.flush()

    # 2. arm the crash seam
    def crash_seam() -> None:
        Path(sentinel_path).write_text("reached-after-sstable-put")
        while True:  # hang until the parent SIGKILLs us
            time.sleep(0.05)

    engine.on_after_sstable_put = crash_seam

    # 3. victim flush — will PUT the SSTable then hang in the seam
    engine.put("victim", "lost")
    engine.flush()  # unreachable past the seam


if __name__ == "__main__":
    main()
