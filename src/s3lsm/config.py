"""Engine configuration."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EngineConfig:
    """Immutable engine configuration.

    ``prefix`` namespaces every object key so multiple engines (and tests) can
    share one bucket without collision. Credentials default to the local MinIO
    from ``docker-compose.yml``; no cloud credentials are ever read here.
    """

    bucket: str
    prefix: str = ""
    endpoint_url: str = "http://localhost:9000"
    access_key: str = "minioadmin"
    secret_key: str = "minioadmin"
    region: str = "us-east-1"
    block_size: int = 4096
    memtable_flush_threshold_bytes: int = 1 << 20  # 1 MiB

    # -- Phase 2: compaction --
    compaction_strategy: str = "tiered"  # "tiered" | "leveled"
    tiered_fanout: int = 4
    leveled_l0_max: int = 4
    leveled_fanout: int = 10

    # -- Phase 2: durability (WAL) --
    durability: str = "none"  # "none" (Phase 1 behaviour) | "batched_wal"
    wal_batch_size: int = 1  # ops per WAL object; 1 = durable-per-write

    def key(self, *parts: str) -> str:
        """Build a fully-qualified object key under this engine's prefix."""
        segments = [p for p in (self.prefix, *parts) if p]
        return "/".join(segments)

    @property
    def current_key(self) -> str:
        return self.key("CURRENT")
