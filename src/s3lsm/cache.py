"""A least-recently-used cache of SSTable readers, bounded by bytes.

The readers it holds keep only an SSTable's index and bloom filter, not its data.
Entries never go stale: an SSTable is immutable and its key is never reused.
"""

from __future__ import annotations

from collections import OrderedDict

from .sstable import SSTableReader


class ReaderCache:
    def __init__(self, max_bytes: int) -> None:
        self._max_bytes = max_bytes
        self._readers: OrderedDict[str, SSTableReader] = OrderedDict()
        self.used_bytes = 0  # encoded size of the cached metadata

    def __len__(self) -> int:
        return len(self._readers)

    def get(self, key: str) -> SSTableReader | None:
        reader = self._readers.get(key)
        if reader is not None:
            self._readers.move_to_end(key)
        return reader

    def add(self, key: str, reader: SSTableReader) -> None:
        self.discard(key)
        self._readers[key] = reader
        self.used_bytes += reader.metadata_bytes
        while self.used_bytes > self._max_bytes:
            self.discard(next(iter(self._readers)))  # oldest first

    def discard(self, key: str) -> None:
        reader = self._readers.pop(key, None)
        if reader is not None:
            self.used_bytes -= reader.metadata_bytes
