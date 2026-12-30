"""Which files a strategy picks: the conditions of the proof in spec/Compaction.lean.

The conditions on ``created_seq``, later flushes and tombstones are not checked here. A key
range stands for the keys, so this is stricter than the proof.
"""

from __future__ import annotations

import random

import pytest

from s3lsm.compaction import LeveledStrategy, TieredStrategy
from s3lsm.manifest import Manifest, SSTableMeta

LEVELED = LeveledStrategy(l0_max=2, level_fanout=2)
SPLIT = LeveledStrategy(l0_max=2, level_fanout=2, split_output=True)


def _random_manifest(rng: random.Random) -> Manifest:
    """Files at random places, so files of one level overlap, as tiered leaves them."""
    files = []
    for seq in range(1, rng.randrange(4, 16)):
        lo = rng.randrange(60)
        lo_key, hi_key = (f"{n:02d}".encode() for n in (lo, lo + rng.randrange(12)))
        files.append(SSTableMeta(str(seq), lo_key, hi_key, 1, 1, rng.randrange(4), seq))
    return Manifest(seq=len(files), sstables=tuple(files), created_at="")


def _share_a_key(a: SSTableMeta, b: SSTableMeta) -> bool:
    return a.min_key <= b.max_key and b.min_key <= a.max_key


@pytest.mark.parametrize("strategy", [LEVELED, SPLIT], ids=["leveled", "leveled, split output"])
def test_leveled_leaves_no_file_that_shares_a_key(strategy):
    rng, plans = random.Random(1), 0
    for _ in range(2000):
        manifest = _random_manifest(rng)
        if (job := strategy.plan(manifest)) is None:
            continue
        plans += 1
        upper = job.output_level - 1
        assert {f.level for f in job.inputs} <= {upper, upper + 1}
        for left in set(manifest.sstables) - set(job.inputs):
            if left.level == upper:
                assert not any(_share_a_key(left, f) for f in job.inputs if f.level == upper)
            if left.level == upper + 1:
                assert not any(_share_a_key(left, f) for f in job.inputs)
    assert plans > 1000


def test_tiered_takes_the_whole_level():
    rng, plans = random.Random(1), 0
    for _ in range(2000):
        manifest = _random_manifest(rng)
        if (job := TieredStrategy(fanout=3).plan(manifest)) is None:
            continue
        plans += 1
        upper = job.output_level - 1
        assert set(job.inputs) == {f for f in manifest.sstables if f.level == upper}
    assert plans > 1000
