"""In-memory store that logs every read as (key, bytes returned).

Counts requests and bytes at the store surface, so a test can assert what a read
costs and not only what it returns.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import s3lsm.engine as engine_mod

from .crash.faulty_store import InMemoryStore


class RecordingStore(InMemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.reads: list[tuple[str, int]] = []
        self._nested = False

    def get(self, key: str) -> bytes:
        body = super().get(key)
        if not self._nested:
            self.reads.append((key, len(body)))
        return body

    def get_range(self, key: str, offset: int, length: int) -> bytes:
        self._nested = True  # the model's get_range calls get; log one read, not two
        try:
            body = super().get_range(key, offset, length)
        finally:
            self._nested = False
        self.reads.append((key, len(body)))
        return body

    def try_get_with_etag(self, key: str) -> tuple[bytes, str] | None:
        result = super().try_get_with_etag(key)
        self.reads.append((key, len(result[0]) if result else 0))
        return result

    def reads_of(self, kind: str) -> list[int]:
        """Sizes of the logged reads whose key contains ``/<kind>``."""
        return [n for key, n in self.reads if f"/{kind}" in key]


@contextmanager
def engine_store(store: InMemoryStore) -> Iterator[None]:
    """Make every Engine opened inside the block use ``store``."""
    original = engine_mod.ObjectStore
    engine_mod.ObjectStore = lambda config: store
    try:
        yield
    finally:
        engine_mod.ObjectStore = original
