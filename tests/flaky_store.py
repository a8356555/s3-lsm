"""A store whose pointer swaps and log writes can fail.

The ``store`` fixture in conftest.py installs one for a test.

In-memory model of S3 (tests/crash/faulty_store.py), not MinIO.
"""

from __future__ import annotations

from s3lsm.config import EngineConfig
from s3lsm.engine import Engine
from tests.crash.faulty_store import InMemoryStore

BASE = EngineConfig(bucket="mem", prefix="t", tiered_fanout=2)


class FlakyStore(InMemoryStore):
    """Pointer swaps can lose their reply or never arrive; reads and writes can fail."""

    def __init__(self) -> None:
        super().__init__()
        self.lose_swap_reply = 0  # the swap happens, then the caller gets an error
        self.drop_swap = 0  # the swap never reaches the store
        self.fail_reads = 0  # the next pointer reads fail
        self.fail_wal_puts = 0  # the next log writes fail and write nothing

    def _swap(self, do):
        if self.drop_swap:
            self.drop_swap -= 1
            raise TimeoutError("request lost")
        result = do()
        if self.lose_swap_reply:
            self.lose_swap_reply -= 1
            raise TimeoutError("reply lost")
        return result

    def put_if_match(self, key: str, body: bytes, etag: str) -> str:
        return self._swap(lambda: InMemoryStore.put_if_match(self, key, body, etag))

    def put_if_absent(self, key: str, body: bytes) -> str:
        if key.endswith("CURRENT"):
            return self._swap(lambda: InMemoryStore.put_if_absent(self, key, body))
        if "/wal/" in key and self.fail_wal_puts:
            self.fail_wal_puts -= 1
            raise TimeoutError("log write failed")
        return super().put_if_absent(key, body)

    def try_get_with_etag(self, key: str):
        if self.fail_reads:
            self.fail_reads -= 1
            raise TimeoutError("read failed")
        return super().try_get_with_etag(key)

    def sstables(self) -> list[str]:
        return [k for k in self._objects if "/sstable/" in k]



def _open(config: EngineConfig = BASE) -> Engine:
    return Engine.open(config)
