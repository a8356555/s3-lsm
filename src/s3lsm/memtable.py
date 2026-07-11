"""MemTable — the in-memory write buffer.

Phase 1 used a plain dict sorted on flush (skiplist was proven in the v1
local-disk LSMTree and is not re-implemented). Phase 2 adds tombstones: a
deleted key stores ``TOMBSTONE`` so the deletion can be flushed into an SSTable
and shadow older values.
"""

from __future__ import annotations

from .record import TOMBSTONE, Lookup


class MemTable:
    def __init__(self) -> None:
        self._data: dict[bytes, Lookup] = {}
        self._size_bytes = 0

    def put(self, key: bytes, value: bytes) -> None:
        if not isinstance(key, bytes) or not isinstance(value, bytes):
            raise TypeError("MemTable keys and values must be bytes")
        self._set(key, value)

    def delete(self, key: bytes) -> None:
        if not isinstance(key, bytes):
            raise TypeError("MemTable keys must be bytes")
        self._set(key, TOMBSTONE)

    def _set(self, key: bytes, value: Lookup) -> None:
        prev = self._data.get(key)
        if prev is not None:
            self._size_bytes -= len(key) + (len(prev) if isinstance(prev, bytes) else 0)
        self._data[key] = value
        self._size_bytes += len(key) + (len(value) if isinstance(value, bytes) else 0)

    def lookup(self, key: bytes) -> Lookup:
        """Raw 3-valued lookup: bytes | TOMBSTONE | None (absent)."""
        return self._data.get(key)

    def get(self, key: bytes) -> bytes | None:
        """Live value or None. A tombstone reads back as None."""
        v = self._data.get(key)
        return v if isinstance(v, bytes) else None

    def sorted_items(self) -> list[tuple[bytes, Lookup]]:
        """All entries sorted by key, INCLUDING tombstones (they must flush)."""
        return sorted(self._data.items())

    def __len__(self) -> int:
        return len(self._data)

    def __contains__(self, key: bytes) -> bool:
        return key in self._data

    @property
    def size_bytes(self) -> int:
        return self._size_bytes
