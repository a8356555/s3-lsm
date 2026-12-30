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

    # Limit for the cached index + bloom filter of recently read SSTables (encoded
    # size; the decoded Python objects take more memory). 0 turns the cache off.
    sstable_metadata_cache_bytes: int = 8 << 20  # 8 MiB

    # -- Commit retry (ManifestStore.commit) --
    # After a lost pointer swap, wait a random time between 0 and
    # min(max, base * 2**(failed attempts - 1)) seconds, then try again.
    commit_max_attempts: int = 10  # then raise CommitRetriesExhausted
    commit_backoff_base_seconds: float = 0.05
    commit_backoff_max_seconds: float = 2.0

    # -- Phase 2: compaction --
    compaction_strategy: str = "tiered"  # "tiered" | "leveled"
    tiered_fanout: int = 4
    leveled_l0_max: int = 4
    leveled_fanout: int = 10
    # Cut the output of a leveled compaction into files of about this size (bytes of
    # entries; index and bloom filter come on top). 0 = one file per compaction. Also
    # changes the size limit of the levels, see LeveledStrategy.
    compaction_target_file_bytes: int = 0

    # -- Phase 2: durability (WAL) --
    durability: str = "none"  # "none" (Phase 1 behaviour) | "batched_wal"
    wal_batch_size: int = 1  # ops per WAL object; 1 = durable-per-write

    # -- Phase A2: branching --
    # Which branch this engine operates on. "main" maps to the pre-A2 ``CURRENT``
    # key verbatim (backward compatibility: existing tests + the A3 crash suite
    # address exactly ``<prefix>/CURRENT``); named branches get ``CURRENT-<name>``.
    branch: str = "main"

    def __post_init__(self) -> None:
        if self.compaction_target_file_bytes < 0:
            raise ValueError("compaction_target_file_bytes must not be negative")
        if self.compaction_target_file_bytes and self.compaction_strategy != "leveled":
            # Tiered merges a level once it holds tiered_fanout files, so the parts of one
            # output would start the next merge, and so on down the levels.
            raise ValueError(
                "compaction_target_file_bytes needs compaction_strategy='leveled', "
                f"got {self.compaction_strategy!r}"
            )

    def key(self, *parts: str) -> str:
        """Build a fully-qualified object key under this engine's prefix."""
        segments = [p for p in (self.prefix, *parts) if p]
        return "/".join(segments)

    @property
    def current_key(self) -> str:
        if self.branch == "main":
            return self.key("CURRENT")
        return self.key(f"CURRENT-{self.branch}")

    @property
    def branch_pointer_prefix(self) -> str:
        """Prefix that ``list_keys`` uses to enumerate every branch pointer
        (``CURRENT`` for main and ``CURRENT-<name>`` for the rest)."""
        return self.key("CURRENT")
