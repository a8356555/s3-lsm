"""Shared fixtures. Integration tests need a running MinIO on :9000."""

from __future__ import annotations

import socket
import uuid

import pytest

from s3lsm.config import EngineConfig
from s3lsm.engine import Engine

BUCKET = "s3lsm-test"
ENDPOINT_HOST = "localhost"
ENDPOINT_PORT = 9000


def _minio_reachable() -> bool:
    try:
        with socket.create_connection((ENDPOINT_HOST, ENDPOINT_PORT), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.fixture(scope="session")
def minio_available() -> bool:
    if not _minio_reachable():
        pytest.skip("MinIO not reachable on localhost:9000 (run: docker compose up -d)")
    return True


@pytest.fixture
def config(minio_available) -> EngineConfig:
    # Unique prefix per test → full isolation without teardown.
    return EngineConfig(bucket=BUCKET, prefix=f"t/{uuid.uuid4().hex}")


@pytest.fixture
def engine(config) -> Engine:
    return Engine.open(config)


@pytest.fixture
def store(monkeypatch):
    """An in-memory store with injectable faults; every Engine opened in the test
    uses it. No MinIO."""
    import s3lsm.engine as engine_mod
    from tests.flaky_store import FlakyStore

    s = FlakyStore()
    monkeypatch.setattr(engine_mod, "ObjectStore", lambda config: s)
    return s
