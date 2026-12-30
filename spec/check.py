"""Check spec/Commit.tla with TLC, then take out one check at a time and expect TLC to object.

    python spec/check.py                         # the model as it is, then six broken versions
    python spec/check.py --trace CHECK_INPUTS    # print the steps that lead to that failure
    python spec/check.py --size 3 2 1            # the model as it is, larger; takes long

Needs Java 11 or newer, or Docker. Downloads tla2tools.jar once and checks its hash.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
JAR = HERE / ".cache" / "tla2tools.jar"
JAR_URL = "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
JAR_SHA256 = "660e7b331afbf57249801377f8352d12d953c838bf94e1dedd6b4c42bc6766c8"
IMAGE = "eclipse-temurin:21-jre"

INVARIANTS = (
    "ReadsTheLatestWrite",
    "EachBatchCommitsOnce",
    "NoLostUpdate",
    "CallersAreToldTheTruth",
)
# (writes, merges, timeouts) in one run. All three limits at their highest take too long.
SIZES = ((2, 2, 1), (3, 1, 1), (3, 2, 0))
# Without this check: the rule that breaks, and a size that is large enough to show it.
BROKEN = {
    "CHECK_INPUTS": ("ReadsTheLatestWrite", (2, 2, 0)),
    "CHECK_PLAN": ("ReadsTheLatestWrite", (3, 2, 0)),
    "CHECK_LANDED": ("EachBatchCommitsOnce", (2, 0, 1)),
    "CHECK_VERSION": ("NoLostUpdate", (2, 0, 0)),
    "LEVEL_FIRST": ("ReadsTheLatestWrite", (2, 1, 0)),
    "ONE_SEND": ("EachBatchCommitsOnce", (2, 0, 1)),
}


def config(size: tuple[int, int, int], without: str | None) -> str:
    rules = [BROKEN[without][0]] if without else INVARIANTS
    limits = zip(("MaxWrites", "MaxMerges", "MaxTimeouts"), size, strict=True)
    lines = [
        "SPECIFICATION Spec",
        "CHECK_DEADLOCK FALSE",
        "SYMMETRY Same",
        "CONSTANTS",
        "  Writers = {w1, w2}",
        "  Compactors = {c1, c2}",
        "  w1 = w1",
        "  w2 = w2",
        "  c1 = c1",
        "  c2 = c2",
        "  MaxLevel = 2",
        *(f"  {name} = {value}" for name, value in limits),
        *(f"  {name} = {'FALSE' if name == without else 'TRUE'}" for name in BROKEN),
        *(f"INVARIANT {name}" for name in rules),
    ]
    return "\n".join(lines) + "\n"


def fetch_jar() -> None:
    if not JAR.exists():
        JAR.parent.mkdir(exist_ok=True)
        with urllib.request.urlopen(JAR_URL, timeout=60) as reply:
            JAR.write_bytes(reply.read())
    if hashlib.sha256(JAR.read_bytes()).hexdigest() != JAR_SHA256:
        JAR.unlink()
        sys.exit("tla2tools.jar has the wrong hash; deleted it")


def run_tlc(size: tuple[int, int, int], without: str | None, workers: int) -> str:
    with tempfile.TemporaryDirectory(dir=JAR.parent) as tmp:
        shutil.copy(HERE / "Commit.tla", tmp)
        Path(tmp, "Commit.cfg").write_text(config(size, without))
        java, jar, limits = ["java"], str(JAR), []
        if not shutil.which("java"):
            user = f"{os.getuid()}:{os.getgid()}"
            mounts = ["-v", f"{JAR.parent}:/jar:ro", "-v", f"{tmp}:/work"]
            limits = ["docker", "run", "--rm", "-m", "2g", "-u", user, *mounts, "-w", "/work"]
            java, jar = [os.environ.get("TLC_IMAGE", IMAGE), "java"], "/jar/tla2tools.jar"
        args = ["-Xmx1500m", "-XX:+UseParallelGC", "-cp", jar, "tlc2.TLC"]
        args += ["-workers", str(workers), "-config", "Commit.cfg", "Commit.tla"]
        log = JAR.parent / "tlc.log"
        with log.open("w") as out:
            subprocess.run([*limits, *java, *args], cwd=tmp, stdout=out, stderr=out, check=False)
        return log.read_text()


def verdict(output: str) -> str:
    """'ok', the name of the violated invariant, or 'error'."""
    if found := re.search(r"Invariant (\w+) is violated", output):
        return found[1]
    return "ok" if "No error has been found" in output else "error"


def states(output: str) -> str:
    found = re.findall(r"([\d,]+) distinct states found", output)
    return found[-1] if found else "?"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", choices=BROKEN, help="print the steps of one failure")
    parser.add_argument("--size", type=int, nargs=3, metavar=("WRITES", "MERGES", "TIMEOUTS"))
    args = parser.parse_args()
    fetch_jar()
    if args.trace:
        print(run_tlc(BROKEN[args.trace][1], args.trace, workers=1))
        return 0

    runs = [(None, "ok", size) for size in ([tuple(args.size)] if args.size else SIZES)]
    if not args.size:
        runs += [(name, rule, size) for name, (rule, size) in BROKEN.items()]
    failed = False
    for without, want, size in runs:
        output = run_tlc(size, without, workers=1 if without else 2)
        got = verdict(output)
        name = f"without {without}" if without else "all checks in place"
        limits = "{} writes, {} merges, {} timeouts".format(*size)
        mark = "PASS" if got == want else "FAIL"
        print(f"{mark}  {name}: {got} ({states(output)} states; {limits})", flush=True)
        if got != want:
            failed = True
            print(output[-3000:])
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
