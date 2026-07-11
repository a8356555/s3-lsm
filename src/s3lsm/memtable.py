"""MemTable — the in-memory write buffer.

Phase 1 uses a plain dict sorted on flush. A skiplist was proven in the v1
local-disk LSMTree and is explicitly not re-implemented here (SPEC.md).
"""

from __future__ import annotations


class MemTable:
    def __init__(self) -> None:
        self._data: dict[bytes, bytes] = {}
        self._size_bytes = 0

    def put(self, key: bytes, value: bytes) -> None:
        if not isinstance(key, bytes) or not isinstance(value, bytes):
            raise TypeError("MemTable keys and values must be bytes")
        prev = self._data.get(key)
        if prev is not None:
            self._size_bytes -= len(key) + len(prev)
        self._data[key] = value
        self._size_bytes += len(key) + len(value)

    def get(self, key: bytes) -> bytes | None:
        return self._data.get(key)

    def sorted_items(self) -> list[tuple[bytes, bytes]]:
        return sorted(self._data.items())

    def __len__(self) -> int:
        return len(self._data)

    def __contains__(self, key: bytes) -> bool:
        return key in self._data

    @property
    def size_bytes(self) -> int:
        return self._size_bytes
