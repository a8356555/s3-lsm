"""Value / tombstone algebra shared across MemTable and SSTable.

A ``lookup`` against any single source (MemTable, one SSTable) returns a
``Lookup``:

- ``bytes``     — a live value
- ``TOMBSTONE`` — the key was deleted in this source (shadows older values)
- ``None``      — the key is absent from this source; keep looking in older ones

The read path consults sources newest → oldest and stops at the first non-``None``
result: a ``TOMBSTONE`` means "deleted", any ``bytes`` means "found".
"""

from __future__ import annotations


class _Tombstone:
    """Singleton deletion marker, distinct from both ``None`` and ``bytes``."""

    _instance: _Tombstone | None = None

    def __new__(cls) -> _Tombstone:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "TOMBSTONE"


TOMBSTONE = _Tombstone()

# bytes = live value · TOMBSTONE = deleted · None = absent in this source
Lookup = bytes | _Tombstone | None
