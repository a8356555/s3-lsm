"""Phase 0 spike — S3 conditional-write (CAS) feasibility on MinIO.

THROWAWAY code (ai-dev-workflow spike rule). Its job is to produce numbers and
a go/no-go signal for building an object-storage-native manifest commit
protocol on top of `PUT If-None-Match` / `PUT If-Match`. It is NOT production
code and is deliberately excluded from the package under src/.

What it validates (see SPEC.md Phase 0):
  A. Capability probe   — do the CAS preconditions behave per the S3 contract?
  B. Latency profile    — p50/p99 for PUT / GET / CAS-success / CAS-conflict.
  C. Concurrency race   — N writers contend to swap one manifest pointer via
                          If-Match; assert exactly one wins per round; measure
                          retry cost.

IMPORTANT CAVEAT baked into the interpretation: this runs against MinIO on
loopback. Absolute latencies are a LOWER BOUND / mechanism check, NOT a
prediction of real S3 (research puts S3 metadata p50 ~10ms). Real-S3
measurement is deferred to a human operator under the $10 cost cap.

Usage:
    python spikes/conditional_write_spike.py --iters 1000 --writers 8 --rounds 20
Writes a machine-readable summary to docs/spike-raw-results.json.
"""

from __future__ import annotations

import argparse
import json
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ENDPOINT = "http://localhost:9000"
ACCESS_KEY = "minioadmin"
SECRET_KEY = "minioadmin"
REGION = "us-east-1"


def make_client():
    # max_attempts=1: we want to measure and drive retries ourselves, not have
    # botocore silently retry underneath the latency numbers.
    return boto3.session.Session().client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name=REGION,
        config=Config(signature_version="s3v4", retries={"max_attempts": 1}),
    )


def ensure_bucket(client, bucket: str):
    try:
        client.create_bucket(Bucket=bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            raise


def pct(samples_ms: list[float], p: float) -> float:
    if not samples_ms:
        return float("nan")
    xs = sorted(samples_ms)
    k = max(0, min(len(xs) - 1, int(round((p / 100.0) * (len(xs) - 1)))))
    return xs[k]


def summarize(samples_ms: list[float]) -> dict:
    return {
        "n": len(samples_ms),
        "p50": round(pct(samples_ms, 50), 3),
        "p90": round(pct(samples_ms, 90), 3),
        "p99": round(pct(samples_ms, 99), 3),
        "p999": round(pct(samples_ms, 99.9), 3),
        "min": round(min(samples_ms), 3) if samples_ms else float("nan"),
        "max": round(max(samples_ms), 3) if samples_ms else float("nan"),
        "mean": round(statistics.mean(samples_ms), 3) if samples_ms else float("nan"),
    }


# ---------------------------------------------------------------------------
# A. Capability probe
# ---------------------------------------------------------------------------

@dataclass
class ProbeResult:
    minio_version: str
    put_object_exposes_if_none_match: bool
    put_object_exposes_if_match: bool
    if_none_match_fresh_ok: bool
    if_none_match_existing_412: bool
    if_match_correct_ok: bool
    if_match_stale_412: bool
    losing_write_rejected: bool  # final value must be the winner's, not the loser's

    @property
    def all_pass(self) -> bool:
        return all(
            [
                self.put_object_exposes_if_none_match,
                self.put_object_exposes_if_match,
                self.if_none_match_fresh_ok,
                self.if_none_match_existing_412,
                self.if_match_correct_ok,
                self.if_match_stale_412,
                self.losing_write_rejected,
            ]
        )


def probe_capability(client, bucket: str, minio_version: str) -> ProbeResult:
    op = client.meta.service_model.operation_model("PutObject")
    members = op.input_shape.members
    key = f"probe/{uuid.uuid4().hex}"

    def is_412(fn) -> bool:
        try:
            fn()
            return False
        except ClientError as e:
            return e.response["ResponseMetadata"]["HTTPStatusCode"] == 412

    # 1. fresh key with If-None-Match: * must succeed
    fresh_ok = True
    try:
        client.put_object(Bucket=bucket, Key=key, Body=b"v1", IfNoneMatch="*")
    except ClientError:
        fresh_ok = False

    # 2. existing key with If-None-Match: * must 412
    existing_412 = is_412(
        lambda: client.put_object(Bucket=bucket, Key=key, Body=b"v2", IfNoneMatch="*")
    )

    etag = client.head_object(Bucket=bucket, Key=key)["ETag"]

    # 3. If-Match correct etag must succeed
    match_ok = True
    try:
        client.put_object(Bucket=bucket, Key=key, Body=b"v3", IfMatch=etag)
    except ClientError:
        match_ok = False

    # 4. If-Match stale etag must 412
    stale_412 = is_412(
        lambda: client.put_object(Bucket=bucket, Key=key, Body=b"v4", IfMatch='"deadbeef"')
    )

    # 5. the rejected writes must not have mutated the object
    final = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    losing_rejected = final == b"v3"

    return ProbeResult(
        minio_version=minio_version,
        put_object_exposes_if_none_match="IfNoneMatch" in members,
        put_object_exposes_if_match="IfMatch" in members,
        if_none_match_fresh_ok=fresh_ok,
        if_none_match_existing_412=existing_412,
        if_match_correct_ok=match_ok,
        if_match_stale_412=stale_412,
        losing_write_rejected=losing_rejected,
    )


# ---------------------------------------------------------------------------
# B. Latency profile
# ---------------------------------------------------------------------------

def profile_latency(client, bucket: str, iters: int, obj_bytes: int) -> dict:
    payload = b"x" * obj_bytes
    put_ms, get_ms, cas_ok_ms, cas_conflict_ms = [], [], [], []

    # plain PUT (overwrite same key) and GET
    warm_key = f"lat/warm/{uuid.uuid4().hex}"
    client.put_object(Bucket=bucket, Key=warm_key, Body=payload)
    for _ in range(iters):
        t = time.perf_counter()
        client.put_object(Bucket=bucket, Key=warm_key, Body=payload)
        put_ms.append((time.perf_counter() - t) * 1000)

        t = time.perf_counter()
        client.get_object(Bucket=bucket, Key=warm_key)["Body"].read()
        get_ms.append((time.perf_counter() - t) * 1000)

    # CAS success: If-None-Match on a unique fresh key each time
    for _ in range(iters):
        k = f"lat/cas/{uuid.uuid4().hex}"
        t = time.perf_counter()
        client.put_object(Bucket=bucket, Key=k, Body=payload, IfNoneMatch="*")
        cas_ok_ms.append((time.perf_counter() - t) * 1000)

    # CAS conflict: repeatedly hit the SAME existing key with If-None-Match: *
    conflict_key = f"lat/conflict/{uuid.uuid4().hex}"
    client.put_object(Bucket=bucket, Key=conflict_key, Body=payload)
    for _ in range(iters):
        t = time.perf_counter()
        try:
            client.put_object(Bucket=bucket, Key=conflict_key, Body=payload, IfNoneMatch="*")
        except ClientError:
            pass
        cas_conflict_ms.append((time.perf_counter() - t) * 1000)

    return {
        "object_bytes": obj_bytes,
        "put": summarize(put_ms),
        "get": summarize(get_ms),
        "cas_success": summarize(cas_ok_ms),
        "cas_conflict": summarize(cas_conflict_ms),
    }


# ---------------------------------------------------------------------------
# C. Concurrency race — N writers contend to swap one manifest pointer
# ---------------------------------------------------------------------------

@dataclass
class RoundResult:
    round_idx: int
    winners: int
    total_attempts: int
    commit_latency_ms: float  # wall time from round start until pointer advanced once
    per_writer_attempts: list[int] = field(default_factory=list)


def _cas_commit_once(client, bucket: str, ptr_key: str, expected_etag: str, new_body: bytes):
    """One CAS attempt to swap the pointer object. Returns new etag or raises 412."""
    return client.put_object(Bucket=bucket, Key=ptr_key, Body=new_body, IfMatch=expected_etag)


def race_round(
    clients, bucket: str, ptr_key: str, initial_etag: str, round_idx: int
) -> RoundResult:
    """Safety invariant test. Every writer captures the SAME initial etag, then
    all fire a single CAS PUT simultaneously (released by a barrier) with
    If-Match=<that same etag>. Exactly one must win; the rest must observe 412.

    The barrier is what makes this a real test of "exactly one winner": without
    it, a writer could read the post-commit etag and legitimately win too, which
    is correct CAS behaviour but not the invariant we want to pin down.
    """
    writers = len(clients)
    barrier = threading.Barrier(writers)

    def one_writer(i: int) -> bool:
        c = clients[i]
        new_body = json.dumps({"committed_by": i}).encode()
        barrier.wait()  # release all writers at once against the shared etag
        try:
            _cas_commit_once(c, bucket, ptr_key, initial_etag, new_body)
            return True
        except ClientError as e:
            if e.response["ResponseMetadata"]["HTTPStatusCode"] == 412:
                return False
            raise

    t0 = time.perf_counter()
    winners = 0
    with ThreadPoolExecutor(max_workers=writers) as ex:
        futs = [ex.submit(one_writer, i) for i in range(writers)]
        for f in as_completed(futs):
            if f.result():
                winners += 1
    dt = (time.perf_counter() - t0) * 1000

    return RoundResult(
        round_idx=round_idx,
        winners=winners,
        total_attempts=writers,
        commit_latency_ms=round(dt, 3),
    )


def race_round_with_retry(clients, bucket: str, ptr_key: str, round_idx: int) -> RoundResult:
    """Realistic commit: every writer RETRIES (re-read etag, rebuild, re-CAS)
    until it lands its own increment. All writers must eventually succeed and
    the final seq must advance by exactly `writers`. Measures retry amplification
    under contention — the number that maps to real commit cost. A barrier lines
    the writers up so the first attempt is genuinely contended.
    """
    writers = len(clients)
    attempts = [0] * writers
    barrier = threading.Barrier(writers)

    def one_writer(i: int):
        c = clients[i]
        barrier.wait()
        while True:
            etag = c.head_object(Bucket=bucket, Key=ptr_key)["ETag"]
            body = json.loads(c.get_object(Bucket=bucket, Key=ptr_key)["Body"].read())
            new_body = json.dumps({"seq": body["seq"] + 1, "committed_by": i}).encode()
            attempts[i] += 1
            try:
                _cas_commit_once(c, bucket, ptr_key, etag, new_body)
                return
            except ClientError as e:
                if e.response["ResponseMetadata"]["HTTPStatusCode"] == 412:
                    continue
                raise

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=writers) as ex:
        futs = [ex.submit(one_writer, i) for i in range(writers)]
        for f in as_completed(futs):
            f.result()
    dt = (time.perf_counter() - t0) * 1000

    return RoundResult(
        round_idx=round_idx,
        winners=writers,  # with retry, all eventually commit
        total_attempts=sum(attempts),
        commit_latency_ms=round(dt, 3),
        per_writer_attempts=attempts,
    )


def run_concurrency(bucket: str, writers: int, rounds: int) -> dict:
    c = make_client()
    # Pre-create one client per writer, ONCE, so client construction (which is
    # expensive) never lands inside a timed CAS region.
    clients = [make_client() for _ in range(writers)]

    # --- single-attempt rounds: assert exactly one winner against shared etag ---
    single_ptr = f"race/single/{uuid.uuid4().hex}.json"
    single = []
    single_winner_invariant_ok = True
    for r in range(rounds):
        # reset pointer to a known single-object state, capture its etag
        put_resp = c.put_object(Bucket=bucket, Key=single_ptr, Body=json.dumps({"seq": r}).encode())
        initial_etag = put_resp["ETag"]
        rr = race_round(clients, bucket, single_ptr, initial_etag, r)
        single.append(rr)
        if rr.winners != 1:
            single_winner_invariant_ok = False

    # --- retry rounds: assert all commit, seq advances by exactly `writers` ---
    retry_ptr = f"race/retry/{uuid.uuid4().hex}.json"
    retry = []
    retry_conservation_ok = True
    for r in range(rounds):
        c.put_object(Bucket=bucket, Key=retry_ptr, Body=json.dumps({"seq": 0}).encode())
        rr = race_round_with_retry(clients, bucket, retry_ptr, r)
        final_seq = json.loads(c.get_object(Bucket=bucket, Key=retry_ptr)["Body"].read())["seq"]
        if final_seq != writers:
            retry_conservation_ok = False
        retry.append(rr)

    single_latencies = [x.commit_latency_ms for x in single]
    retry_latencies = [x.commit_latency_ms for x in retry]
    retry_attempts = [x.total_attempts for x in retry]

    return {
        "writers": writers,
        "rounds": rounds,
        "single_attempt": {
            "exactly_one_winner_every_round": single_winner_invariant_ok,
            "winners_per_round": [x.winners for x in single],
            "commit_latency_ms": summarize(single_latencies),
        },
        "with_retry": {
            "all_writers_commit_and_seq_conserved": retry_conservation_ok,
            "total_attempts_per_round": retry_attempts,
            "attempt_amplification_mean": round(statistics.mean(retry_attempts) / writers, 3),
            "commit_latency_ms": summarize(retry_latencies),
        },
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--iters", type=int, default=1000)
    ap.add_argument("--writers", type=int, default=8)
    ap.add_argument("--rounds", type=int, default=20)
    ap.add_argument("--obj-bytes", type=int, default=1024)
    ap.add_argument("--out", default="docs/spike-raw-results.json")
    args = ap.parse_args()

    client = make_client()
    bucket = "s3lsm-spike"
    ensure_bucket(client, bucket)

    # MinIO version from the container image tag (best-effort; recorded for repro)
    minio_version = "RELEASE.2025-04-08T15-41-24Z"

    print("== A. capability probe ==")
    probe = probe_capability(client, bucket, minio_version)
    for k, v in asdict(probe).items():
        print(f"  {k}: {v}")
    print(f"  ALL_PASS: {probe.all_pass}")

    print(f"\n== B. latency profile (iters={args.iters}, obj={args.obj_bytes}B) ==")
    latency = profile_latency(client, bucket, args.iters, args.obj_bytes)
    for op in ("put", "get", "cas_success", "cas_conflict"):
        s = latency[op]
        print(
            f"  {op:13s} p50={s['p50']:.3f} p99={s['p99']:.3f} "
            f"p999={s['p999']:.3f} max={s['max']:.3f} (ms)"
        )

    print(f"\n== C. concurrency race (writers={args.writers}, rounds={args.rounds}) ==")
    conc = run_concurrency(bucket, args.writers, args.rounds)
    sa = conc["single_attempt"]
    wr = conc["with_retry"]
    sa_lat, wr_lat = sa["commit_latency_ms"], wr["commit_latency_ms"]
    print(f"  single-attempt: exactly_one_winner={sa['exactly_one_winner_every_round']}")
    print(f"                  commit p50={sa_lat['p50']} p99={sa_lat['p99']} ms")
    print(f"  with-retry:     seq_conserved={wr['all_writers_commit_and_seq_conserved']}")
    print(f"                  attempt_amplification_mean={wr['attempt_amplification_mean']}x")
    print(f"                  commit p50={wr_lat['p50']} p99={wr_lat['p99']} ms")

    out = {
        "meta": {
            "minio_version": minio_version,
            "endpoint": ENDPOINT,
            "note": "MinIO on loopback — latencies are a LOWER BOUND, not real S3.",
            "iters": args.iters,
            "writers": args.writers,
            "rounds": args.rounds,
            "obj_bytes": args.obj_bytes,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        },
        "capability_probe": asdict(probe),
        "capability_all_pass": probe.all_pass,
        "latency": latency,
        "concurrency": conc,
    }
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2))
    print(f"\nWrote raw results -> {out_path}")


if __name__ == "__main__":
    main()
