"""Fault-injection store for the A3 crash-consistency scan.

``InMemoryStore`` models the exact surface + conditional-write semantics of
``s3lsm.store.ObjectStore`` (S3 ``If-None-Match`` / ``If-Match``) over a plain
dict, so a "crash" is a Python exception mid-operation while the backing dict —
the durable medium — survives untouched.

``FaultyStore`` wraps any such store, counts EVERY IO op, and raises
``SimulatedCrash`` deterministically before the op at index ``crash_at``. It is
injected into the engine by monkeypatching ``s3lsm.engine.ObjectStore`` (see
workloads.py) — the engine, manifest, wal and compaction code are unmodified.
"""

from __future__ import annotations

import hashlib

from s3lsm.errors import CommitConflict, NotFound


class SimulatedCrash(Exception):
    """Raised by FaultyStore before executing the op at ``crash_at`` (deterministic)."""

    def __init__(self, op_index: int, method: str) -> None:
        super().__init__(f"simulated crash before op #{op_index} ({method})")
        self.op_index = op_index
        self.method = method


class ReplyLost(Exception):
    """Raised by FaultyStore AFTER executing the op at ``lose_reply_at``: the op took
    effect in the store, but the caller sees an error (a timeout, a dropped
    connection). The engine object lives on and the caller retries."""


def _etag(body: bytes) -> str:
    # Content-addressed, stable across runs — mirrors S3's ETag being the MD5 of
    # the object body for simple PUTs.
    return hashlib.md5(body, usedforsecurity=False).hexdigest()


class InMemoryStore:
    """S3-faithful conditional-write store over a dict. Constructor takes a shared
    backing so a post-crash "reopen" sees exactly what survived the crash."""

    def __init__(self, backing: dict[str, tuple[bytes, str]] | None = None) -> None:
        # key -> (body, etag). This dict IS the durable medium; it outlives crashes.
        self._objects: dict[str, tuple[bytes, str]] = backing if backing is not None else {}

    # -- bucket -------------------------------------------------------------
    def ensure_bucket(self) -> None:
        return None

    # -- writes -------------------------------------------------------------
    def put_if_absent(self, key: str, body: bytes) -> str:
        if key in self._objects:
            raise CommitConflict(key)  # 412 If-None-Match:* failed
        etag = _etag(body)
        self._objects[key] = (body, etag)
        return etag

    def put_if_match(self, key: str, body: bytes, etag: str) -> str:
        current = self._objects.get(key)
        if current is None or current[1] != etag:
            raise CommitConflict(key)  # 412 If-Match failed (absent or moved)
        new_etag = _etag(body)
        self._objects[key] = (body, new_etag)
        return new_etag

    def put(self, key: str, body: bytes) -> str:
        """Unconditional PUT (a real S3 op). The engine never calls this; only the
        M0 blind-put mutation harness does."""
        etag = _etag(body)
        self._objects[key] = (body, etag)
        return etag

    # -- reads --------------------------------------------------------------
    def get(self, key: str) -> bytes:
        current = self._objects.get(key)
        if current is None:
            raise NotFound(key)
        return current[0]

    def get_range(self, key: str, offset: int, length: int) -> bytes:
        # Like S3: a range that runs past the end returns the bytes that exist.
        return self.get(key)[offset : offset + length]

    def try_get_with_etag(self, key: str) -> tuple[bytes, str] | None:
        current = self._objects.get(key)
        if current is None:
            return None
        return current[0], current[1]

    def delete(self, key: str) -> None:
        self._objects.pop(key, None)  # idempotent

    def list_keys(self, prefix: str) -> list[str]:
        return sorted(k for k in self._objects if k.startswith(prefix))

    # -- test helpers (never used by the engine) ----------------------------
    @property
    def objects(self) -> dict[str, tuple[bytes, str]]:
        return self._objects


class FaultyStore:
    """Wraps a store, counts every IO op, crashes deterministically at ``crash_at``.

    ``lose_reply_at`` is the second fault mode: the op at that index is executed and
    logged, then ``ReplyLost`` is raised instead of returning its result.

    ``crash_at=None`` never crashes (used for the instrumented no-crash run that
    measures ``total_ops`` and for the recovery reopen). ``op_log`` records the
    ordered (method, key) of every op that COMPLETED — the oracle correlates it.
    """

    def __init__(
        self,
        backing: InMemoryStore,
        crash_at: int | None = None,
        lose_reply_at: int | None = None,
    ) -> None:
        self._backing = backing
        self._crash_at = crash_at
        self._lose_reply_at = lose_reply_at  # second fault mode, fires once
        self.op_count = 0
        self.op_log: list[tuple[str, str]] = []

    def _guard(self, method: str, key: str) -> None:
        if self._crash_at is not None and self.op_count == self._crash_at:
            raise SimulatedCrash(self.op_count, method)

    def _record(self, method: str, key: str) -> None:
        self.op_count += 1
        self.op_log.append((method, key))
        if self._lose_reply_at == self.op_count - 1:
            raise ReplyLost(f"reply lost after op #{self.op_count - 1} ({method} {key})")

    # Each wrapper: crash-check (before) -> delegate -> count (after success).
    def ensure_bucket(self) -> None:
        self._guard("ensure_bucket", "")
        self._backing.ensure_bucket()
        self._record("ensure_bucket", "")

    def put_if_absent(self, key: str, body: bytes) -> str:
        self._guard("put_if_absent", key)
        etag = self._backing.put_if_absent(key, body)
        self._record("put_if_absent", key)
        return etag

    def put_if_match(self, key: str, body: bytes, etag: str) -> str:
        self._guard("put_if_match", key)
        new_etag = self._backing.put_if_match(key, body, etag)
        self._record("put_if_match", key)
        return new_etag

    def put(self, key: str, body: bytes) -> str:
        self._guard("put", key)
        etag = self._backing.put(key, body)
        self._record("put", key)
        return etag

    def get(self, key: str) -> bytes:
        self._guard("get", key)
        body = self._backing.get(key)
        self._record("get", key)
        return body

    def get_range(self, key: str, offset: int, length: int) -> bytes:
        self._guard("get_range", key)
        body = self._backing.get_range(key, offset, length)
        self._record("get_range", key)
        return body

    def try_get_with_etag(self, key: str) -> tuple[bytes, str] | None:
        self._guard("try_get_with_etag", key)
        result = self._backing.try_get_with_etag(key)
        self._record("try_get_with_etag", key)
        return result

    def delete(self, key: str) -> None:
        self._guard("delete", key)
        self._backing.delete(key)
        self._record("delete", key)

    def list_keys(self, prefix: str) -> list[str]:
        self._guard("list_keys", prefix)
        keys = self._backing.list_keys(prefix)
        self._record("list_keys", prefix)
        return keys
