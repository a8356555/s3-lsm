"""Engine benchmark on local MinIO: request and byte counts, then latency.

    docker compose up -d --wait
    ./.venv/bin/python benchmarks/engine_bench.py
    ./.venv/bin/python benchmarks/engine_bench.py --counts-only   # no latency, a few minutes

Compares two versions of src/: "before" (a git commit, extracted to a temporary
directory) and "after" (this working tree). Each version reads objects that it wrote
itself, with the same keys and values: the default baseline writes format S3L2, which
the current reader rejects. Each measurement runs in its own process.

Requests and bytes are counted in botocore's event hooks, outside the engine, so the
same counter works for every version. "Bytes" are object bytes in GET responses
(Content-Length), without HTTP headers. Engine.open is not counted.

Counts of gets and compaction do not depend on the machine. Latency and the number of
commit attempts do: they are repeated, before and after take turns, and the spread
between runs is reported.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import random
import statistics
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
BUCKET = "s3lsm-bench"
NO_AUTO_FLUSH = 1 << 30
VALUE_BYTES = 100

# Read workload: 60,000 keys spread at random over 8 SSTables of about 0.9 MB.
READ_TABLES = 8
READ_KEYS = 60_000
COLD_GETS = 20
WARM_GETS = 200
CUMULATIVE_AT = (1, 10, 100, 1000)

# Compaction workload: random overwrites of 20,000 keys.
COMPACT_FLUSHES = 60
COMPACT_OPS = 2_000
COMPACT_KEYS = 20_000

WRITERS = 8
CONTENTION_ROUNDS = 20


def key(i: int) -> str:
    return f"k{i:015d}"  # stored keys are even numbers, absent keys are odd


class Traffic:
    """Counts HTTP requests and object bytes of one engine, by kind of object."""

    def __init__(self, engine) -> None:
        self.reset()
        events = engine._store._client.meta.events
        events.register("before-send.s3", self._on_send)
        events.register("after-call.s3.GetObject", self._on_get_done)

    def reset(self) -> None:
        self.requests: Counter[str] = Counter()
        self.put_bytes: Counter[str] = Counter()
        self.get_bytes = 0

    def _on_send(self, request, **_) -> None:
        kind = next((k for k in ("sstable", "manifest", "CURRENT") if f"/{k}" in request.url), "?")
        self.requests[f"{request.method} {kind}"] += 1
        if request.method == "PUT":
            self.put_bytes[kind] += int(request.headers.get("Content-Length", 0))

    def _on_get_done(self, parsed, **_) -> None:
        self.get_bytes += parsed.get("ContentLength", 0)


# -- workers (run in a subprocess, with one version of s3lsm on the path) -------


def load(prefix: str) -> dict:
    """Write the read data set twice: 8 overlapping SSTables, and 1 compacted one."""
    from s3lsm import Engine, EngineConfig

    rng = random.Random(1)
    keys = [2 * i for i in range(READ_KEYS)]
    rng.shuffle(keys)
    sizes = {}
    for layout in ("overlapping", "compacted"):
        e = Engine.open(
            EngineConfig(
                bucket=BUCKET,
                prefix=f"{prefix}/{layout}",
                memtable_flush_threshold_bytes=NO_AUTO_FLUSH,
                tiered_fanout=READ_TABLES,
            )
        )
        for t in range(READ_TABLES):
            for k in keys[t::READ_TABLES]:
                e.put(key(k), rng.randbytes(VALUE_BYTES))
            e.flush()
        if layout == "compacted":
            e.maybe_compact()
        sizes[layout] = [s.size_bytes for s in e.current_manifest().sstables]
    return sizes


def _measure(engine, traffic: Traffic, k: int, expect_hit: bool) -> tuple[int, int, float]:
    traffic.reset()
    start = time.perf_counter()
    value = engine.get(key(k))
    elapsed = (time.perf_counter() - start) * 1000
    assert (value is not None) == expect_hit
    return sum(traffic.requests.values()), traffic.get_bytes, elapsed


def _summary(samples: list[tuple[int, int, float]]) -> dict:
    ms = sorted(s[2] for s in samples)
    return {
        "gets": len(samples),
        "requests_per_get": statistics.mean(s[0] for s in samples),
        "bytes_per_get": statistics.mean(s[1] for s in samples),
        "p50_ms": statistics.median(ms),
        "p95_ms": ms[int(len(ms) * 0.95)],
    }


def _held_bytes(engine) -> int:
    """SSTable bytes (encoded size) the engine keeps in memory between gets."""
    cache = engine._reader_cache
    if isinstance(cache, dict):  # before: whole objects
        return sum(len(r._blob) for r in cache.values())
    return cache.used_bytes


def reads(prefix: str) -> dict:
    from s3lsm import Engine, EngineConfig

    out = {}
    for layout in ("overlapping", "compacted"):
        config = EngineConfig(bucket=BUCKET, prefix=f"{prefix}/{layout}")
        rng = random.Random(2)
        result = {}
        for kind, odd in (("hit", 0), ("miss", 1)):
            cold = []
            for _ in range(COLD_GETS):  # a new engine each time: nothing cached
                e = Engine.open(config)
                k = 2 * rng.randrange(READ_KEYS - 1) + odd
                cold.append(_measure(e, Traffic(e), k, not odd))
            result[f"cold {kind}"] = _summary(cold)

        warm = Engine.open(config)
        traffic = Traffic(warm)
        for _ in range(20):  # a miss consults every SSTable, so all are opened here
            warm.get(key(2 * rng.randrange(READ_KEYS - 1) + 1))
        for kind, odd in (("hit", 0), ("miss", 1)):
            result[f"warm {kind}"] = _summary(
                [
                    _measure(warm, traffic, 2 * rng.randrange(READ_KEYS - 1) + odd, not odd)
                    for _ in range(WARM_GETS)
                ]
            )
        result["held_bytes"] = _held_bytes(warm)

        # Total traffic of the first n gets (hits) of one engine.
        fresh = Engine.open(config)
        traffic = Traffic(fresh)
        cumulative = {}
        for n in range(1, max(CUMULATIVE_AT) + 1):
            fresh.get(key(2 * rng.randrange(READ_KEYS)))
            if n in CUMULATIVE_AT:
                cumulative[n] = [sum(traffic.requests.values()), traffic.get_bytes]
        result["first_n_gets"] = cumulative
        out[layout] = result
    return out


def compaction(prefix: str, strategy: str, seed: int) -> dict:
    """Flush random overwrites; after every flush compact until nothing is due, then
    do gets with a long-lived reader and with new engines."""
    from s3lsm import Engine, EngineConfig

    config = EngineConfig(
        bucket=BUCKET,
        prefix=f"{prefix}/{strategy}-{seed}",
        memtable_flush_threshold_bytes=NO_AUTO_FLUSH,
        compaction_strategy=strategy,
    )
    rng = random.Random(seed)
    writer, reader = Engine.open(config), Engine.open(config)
    written, read = Traffic(writer), Traffic(reader)
    live: dict[int, bool] = {}
    flushed = compactions = 0
    files: list[int] = []
    samples: dict[str, list] = {"warm hit": [], "warm miss": [], "cold hit": [], "cold miss": []}
    for _ in range(COMPACT_FLUSHES):
        for _ in range(COMPACT_OPS):
            k = 2 * rng.randrange(COMPACT_KEYS)
            live[k] = True
            writer.put(key(k), rng.randbytes(VALUE_BYTES))
        flushed += writer.flush().size_bytes
        while writer.maybe_compact() is not None:
            compactions += 1
        files.append(len(writer.current_manifest().sstables))
        present = list(live)
        for kind, hit in (("hit", True), ("miss", False)):
            def pick(hit: bool = hit, present: list[int] = present) -> int:
                return rng.choice(present) if hit else 2 * rng.randrange(COMPACT_KEYS - 1) + 1

            samples[f"warm {kind}"] += [_measure(reader, read, pick(), hit) for _ in range(10)]
            cold = Engine.open(config)
            samples[f"cold {kind}"].append(_measure(cold, Traffic(cold), pick(), hit))
    return {
        "flushed_bytes": flushed,
        "sstable_bytes_written": written.put_bytes["sstable"],
        "write_amplification": written.put_bytes["sstable"] / flushed,
        "compactions": compactions,
        "compaction_sstable_gets": written.requests["GET sstable"],
        "live_sstables_mean": statistics.mean(files),
        "live_sstables_max": max(files),
        "gets": {name: _summary(s) for name, s in samples.items()},
    }


def contention(prefix: str) -> dict:
    """8 writers flush at the same moment, one commit each per round."""
    from s3lsm import Engine, EngineConfig
    from s3lsm.errors import S3LSMError

    attempts, seconds, gave_up = [], [], 0
    for r in range(CONTENTION_ROUNDS):
        config = EngineConfig(bucket=BUCKET, prefix=f"{prefix}/contention-{uuid.uuid4().hex}")
        engines = [Engine.open(config) for _ in range(WRITERS)]
        barrier = threading.Barrier(WRITERS + 1)
        failures: list[S3LSMError] = []

        def work(i: int, engines=engines, barrier=barrier, failures=failures, r=r) -> None:
            engines[i].put(key(i), str(r))
            barrier.wait()
            try:
                engines[i].flush()
            except S3LSMError as error:
                failures.append(error)

        threads = [threading.Thread(target=work, args=(i,)) for i in range(WRITERS)]
        for t in threads:
            t.start()
        barrier.wait()
        start = time.perf_counter()
        for t in threads:
            t.join()
        seconds.append(time.perf_counter() - start)
        attempts.append(sum(e._manifests.commit_attempts for e in engines))
        gave_up += len(failures)
        assert len(engines[0].current_manifest().sstables) == WRITERS - len(failures)
    return {
        "attempts_per_commit": sum(attempts) / (WRITERS * CONTENTION_ROUNDS),
        "attempts_min_max_per_round": [min(attempts), max(attempts)],
        "gave_up": gave_up,
        "commits": WRITERS * CONTENTION_ROUNDS,
        "round_p50_ms": statistics.median(seconds) * 1000,
        "round_max_ms": max(seconds) * 1000,
    }


def cleanup(prefix: str) -> None:
    from s3lsm import EngineConfig
    from s3lsm.store import ObjectStore

    store = ObjectStore(EngineConfig(bucket=BUCKET))
    for k in store.list_keys(prefix + "/"):
        store.delete(k)


WORKERS = {
    "load": load,
    "reads": reads,
    "compaction": compaction,
    "contention": contention,
    "cleanup": cleanup,
}


# -- driver ---------------------------------------------------------------------


def run_worker(src: Path, name: str, *args: object) -> dict:
    out = subprocess.run(
        [sys.executable, "-W", "ignore", __file__, "--worker", name, *map(str, args)],
        env={**os.environ, "PYTHONPATH": str(src)},
        stdout=subprocess.PIPE,
        check=True,
        text=True,
    ).stdout
    result = json.loads(out)
    assert result["src"] == str(src), f"measured {result['src']}, wanted {src}"
    return result["result"]


def worker_main(name: str, args: list[str]) -> None:
    import s3lsm

    parsed = [int(a) if a.isdigit() else a for a in args]
    result = WORKERS[name](*parsed)
    src = str(Path(s3lsm.__file__).resolve().parent.parent)
    print(json.dumps({"src": src, "result": result}))


def git(*args: str) -> bytes:
    return subprocess.run(["git", "-C", REPO, *args], stdout=subprocess.PIPE, check=True).stdout


def spread(values: list[float]) -> str:
    return f"{statistics.median(values):.1f} ({min(values):.1f}–{max(values):.1f})"


def merge_reads(runs: list[dict]) -> dict:
    """Counts must be the same in every run; latencies keep every run's value."""
    merged = {}
    for layout, first in runs[0].items():
        merged[layout] = {k: first[k] for k in ("held_bytes", "first_n_gets")}
        for case in ("cold hit", "cold miss", "warm hit", "warm miss"):
            cells = [r[layout][case] for r in runs]
            for field in ("requests_per_get", "bytes_per_get"):
                assert len({c[field] for c in cells}) == 1, f"{layout} {case} {field} varies"
            merged[layout][case] = {
                **{k: cells[0][k] for k in ("gets", "requests_per_get", "bytes_per_get")},
                "p50_ms_runs": [c["p50_ms"] for c in cells],
                "p95_ms_runs": [c["p95_ms"] for c in cells],
            }
    return merged


def _without_latency(value):
    """The report without everything that depends on the machine."""
    if isinstance(value, dict):
        machine = ("contention", "machine_load_1min_start_end", "cpus")
        return {
            k: _without_latency(v)
            for k, v in value.items()
            if k not in machine and not k.startswith(("p50_ms", "p95_ms"))
        }
    return [_without_latency(v) for v in value] if isinstance(value, list) else value


def print_report(report: dict) -> None:
    before, after = report["reads"]["before"], report["reads"]["after"]
    print("\n| data | get | requests before → after | bytes before → after "
          "| p50 ms before (runs) | p50 ms after (runs) |\n|---|---|---|---|---|---|")
    for layout in before:
        for case in ("cold hit", "cold miss", "warm hit", "warm miss"):
            b, a = before[layout][case], after[layout][case]
            print(
                f"| {layout} | {case} "
                f"| {b['requests_per_get']:.2f} → {a['requests_per_get']:.2f} "
                f"| {b['bytes_per_get']:,.0f} → {a['bytes_per_get']:,.0f} "
                f"| {spread(b['p50_ms_runs'])} | {spread(a['p50_ms_runs'])} |"
            )
    print("\n| data | first n gets of one engine | requests before → after "
          "| bytes before → after |\n|---|---|---|---|")
    for layout in before:
        for n, (requests, size) in before[layout]["first_n_gets"].items():
            r2, s2 = after[layout]["first_n_gets"][n]
            print(f"| {layout} | {n} | {requests:,} → {r2:,} | {size:,} → {s2:,} |")
        print(f"{layout}: SSTable bytes held in memory "
              f"{before[layout]['held_bytes']:,} → {after[layout]['held_bytes']:,}")
    print("\n| strategy | seed | write amp. | compactions | live SSTables mean / max "
          "| warm hit / miss requests | cold hit / miss requests |\n|---|---|---|---|---|---|---|")
    for c in report["compaction"]:
        g = {name: s["requests_per_get"] for name, s in c["gets"].items()}
        print(
            f"| {c['strategy']} | {c['seed']} | {c['write_amplification']:.2f} "
            f"| {c['compactions']} | {c['live_sstables_mean']:.2f} / {c['live_sstables_max']} "
            f"| {g['warm hit']:.2f} / {g['warm miss']:.2f} "
            f"| {g['cold hit']:.2f} / {g['cold miss']:.2f} |"
        )
    print("\n| 8 writers | attempts per commit | gave up | round p50 ms | round max ms |"
          "\n|---|---|---|---|---|")
    for version, runs in report["contention"].items():
        for c in runs:
            print(f"| {version} | {c['attempts_per_commit']:.2f} | {c['gave_up']}/{c['commits']} "
                  f"| {c['round_p50_ms']:.0f} | {c['round_max_ms']:.0f} |")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--baseline", default="6f46930", help='git commit used as "before"')
    parser.add_argument("--runs", type=int, default=6, help="latency runs per version")
    parser.add_argument("--out", type=Path, default=REPO / "docs" / "engine-benchmark.json")
    parser.add_argument(
        "--counts-only",
        action="store_true",
        help="one run, no contention, no latency in the output (docs/engine-counts.json)",
    )
    parser.add_argument("--worker", choices=sorted(WORKERS), help=argparse.SUPPRESS)
    parser.add_argument("args", nargs="*", help=argparse.SUPPRESS)
    opts = parser.parse_args()
    if opts.worker:
        worker_main(opts.worker, opts.args)
        return

    if opts.counts_only:
        opts.runs, opts.out = 1, REPO / "docs" / "engine-counts.json"

    prefix = f"bench-{uuid.uuid4().hex[:8]}"
    load_start = os.getloadavg()[0]
    with tempfile.TemporaryDirectory() as tmp:
        archive = tarfile.open(fileobj=io.BytesIO(git("archive", opts.baseline, "src")))
        archive.extractall(tmp, filter="data")
        src = {"before": Path(tmp).resolve() / "src", "after": REPO / "src"}
        try:
            sizes = {v: run_worker(src[v], "load", f"{prefix}/{v}") for v in src}
            read_runs: dict[str, list] = {"before": [], "after": []}
            contended: dict[str, list] = {"before": [], "after": []}
            for name, results in (("reads", read_runs), ("contention", contended)):
                if opts.counts_only and name == "contention":
                    continue
                for i in range(opts.runs):
                    # Swap the order every run, so neither version always goes second.
                    for version in ("before", "after") if i % 2 == 0 else ("after", "before"):
                        print(f"{name} {i + 1}/{opts.runs}: {version}", file=sys.stderr)
                        own = f"{prefix}/{version}"
                        results[version].append(run_worker(src[version], name, own))
            compactions = []
            for strategy in ("tiered", "leveled"):
                for seed in (1, 2, 3):
                    print(f"compaction: {strategy} seed {seed}", file=sys.stderr)
                    result = run_worker(src["after"], "compaction", prefix, strategy, seed)
                    compactions.append({"strategy": strategy, "seed": seed, **result})
        finally:
            run_worker(src["after"], "cleanup", prefix)

    report = {
        "before_commit": git("rev-parse", opts.baseline).decode().strip(),
        "after_commit": git("rev-parse", "HEAD").decode().strip(),
        "after_src_has_uncommitted_changes": bool(git("status", "--porcelain", "src")),
        "date": time.strftime("%Y-%m-%d"),
        "machine_load_1min_start_end": [load_start, os.getloadavg()[0]],
        "cpus": os.cpu_count(),
        "read_sstable_sizes": sizes,
        "reads": {v: merge_reads(runs) for v, runs in read_runs.items()},
        "compaction": compactions,
        "contention": contended,
    }
    if opts.counts_only:
        report = _without_latency(report)
        opts.out.write_text(json.dumps(report, indent=1) + "\n")
        return
    opts.out.write_text(json.dumps(report, indent=1) + "\n")
    print_report(report)


if __name__ == "__main__":
    main()
