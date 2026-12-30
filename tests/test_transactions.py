"""engine.transaction(): several reads and writes as one unit (Finding 24, ADR-0006).

In-memory model of S3 (tests/crash/faulty_store.py), except the last two tests (MinIO).
"""

from __future__ import annotations

import random
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest

from s3lsm import CommitOutcomeUnknown, Engine, NotFound, VersionConflict
from s3lsm.sstable import SSTableReader
from tests.crash.faulty_store import FaultyStore, InMemoryStore, SimulatedCrash
from tests.flaky_store import BASE, _open
from tests.recording_store import engine_store

WAL = replace(BASE, durability="batched_wal")


def _accounts(config=BASE, **values) -> Engine:
    e = _open(config)
    for k, v in (values or {"A": 100, "B": 100}).items():
        e.put(k, str(v))
    e.flush()
    return e


def _transfer(engine: Engine, amount: int = 30) -> None:
    with engine.transaction() as tx:
        a, b = int(tx.get("A")), int(tx.get("B"))
        tx.put("A", str(a - amount))
        tx.put("B", str(b + amount))


def _balances(engine: Engine) -> dict[str, int]:
    return {k.decode(): int(v) for k, v in engine.scan()}


def _seq(engine: Engine) -> int:
    return engine.current_manifest().seq


# -- what the block sees and what others see -----------------------------------------


def test_reads_stay_on_the_start_version_while_others_commit(store):
    a, b = _accounts(), _open()
    with a.transaction() as tx:
        assert tx.get("A") == b"100"
        _transfer(b)
        assert tx.get("B") == b"100"  # two plain gets here add up to 230
        assert dict(tx.scan()) == {b"A": b"100", b"B": b"100"}
    assert _balances(a) == {"A": 70, "B": 130}


def test_reads_see_the_own_writes_and_deletes(store):
    e = _accounts()
    with e.transaction() as tx:
        tx.put("A", "1")
        tx.delete("B")
        tx.put("C", "3")
        assert (tx.get("A"), tx.get("B"), tx.get("C")) == (b"1", None, b"3")
        assert dict(tx.scan()) == {b"A": b"1", b"C": b"3"}
        assert dict(tx.scan("B", "D")) == {b"C": b"3"}
    assert _balances(_open()) == {"A": 1, "C": 3}


def test_nothing_is_visible_before_the_end_even_with_a_tiny_memtable(store):
    config = replace(BASE, memtable_flush_threshold_bytes=1)  # a plain put flushes at once
    w, r = _accounts(config), _open()
    before = _seq(r)
    with w.transaction() as tx:
        tx.put("A", "70")
        assert _balances(r) == {"A": 100, "B": 100}
        assert w.get("A") == b"100"  # the engine itself reads committed data only
        tx.put("B", "130")
        assert _balances(r) == {"A": 100, "B": 100}
    assert _balances(r) == {"A": 70, "B": 130}
    assert _seq(r) == before + 1  # one pointer swap
    newest = r.current_manifest().live_by_recency()[0]
    assert [k for k, _ in SSTableReader(store.get(newest.key)).items()] == [b"A", b"B"]


def test_an_exception_in_the_block_discards_everything(store):
    e = _accounts()
    objects = set(store.objects)
    with pytest.raises(ZeroDivisionError):
        with e.transaction() as tx:
            tx.put("A", "0")
            1 / 0  # noqa: B018
    assert e.flush() is None
    assert set(store.objects) == objects  # nothing was written at all
    _transfer(e)  # the engine is usable again
    assert _balances(e) == {"A": 70, "B": 130}


def test_a_finished_transaction_refuses_every_call(store):
    e = _accounts()
    with e.transaction() as tx:
        pass
    for call in (
        lambda: tx.get("A"),
        lambda: tx.scan(),
        lambda: tx.put("A", "1"),
        lambda: tx.delete("A"),
    ):
        with pytest.raises(RuntimeError, match="has ended"):
            call()


def test_first_commit_of_an_empty_store(store):
    a, b = _open(), _open()
    with a.transaction() as tx:
        assert tx.get("A") is None and list(tx.scan()) == []
        tx.put("A", "1")
    with pytest.raises(VersionConflict):
        with b.transaction() as tx:
            tx.put("B", "1")
            _transfer_from_nothing(a)
    assert _balances(b) == {"A": 2}


def _transfer_from_nothing(engine: Engine) -> None:
    with engine.transaction() as tx:
        tx.put("A", "2")


# -- conflicts -----------------------------------------------------------------------


def test_a_commit_by_someone_else_rejects_the_whole_transaction(store):
    a, b = _accounts(), _open()
    with pytest.raises(VersionConflict):
        with a.transaction() as tx:
            old = int(tx.get("A"))
            _transfer(b, 10)
            tx.put("A", str(old - 30))
            tx.put("B", "130")
    assert _balances(_open()) == {"A": 90, "B": 110}
    assert a.flush() is None  # nothing left behind in the engine
    _transfer(a, 30)
    assert _balances(_open()) == {"A": 60, "B": 140}


def test_write_skew_is_stopped(store):
    """Rule: A + B must stay at or above 100. Each writer alone keeps it; both would not."""
    a, b = _accounts(), _open()
    with pytest.raises(VersionConflict):
        with a.transaction() as ta, b.transaction() as tb:
            for tx, key in ((ta, "A"), (tb, "B")):
                if int(tx.get("A")) + int(tx.get("B")) >= 200:
                    tx.put(key, "0")
        # b ends first and commits; a ends second and is rejected
    assert _balances(_open()) == {"A": 100, "B": 0}


def test_a_transaction_without_writes_commits_nothing_and_never_conflicts(store):
    a, b = _accounts(), _open()
    with a.transaction() as tx:
        first = tx.get("A")
        _transfer(b)
        objects = set(store.objects)
        assert int(first) + int(tx.get("B")) == 200
    assert set(store.objects) == objects


def test_a_compaction_by_someone_else_rejects_although_no_data_changed(store):
    a, b = _accounts(), _open()
    _transfer(b, 1)
    with pytest.raises(VersionConflict):
        with a.transaction() as tx:
            tx.put("A", "0")
            assert b.maybe_compact() is not None
    # The same for a GC, which commits its shorter list of old files.
    with pytest.raises(VersionConflict):
        with a.transaction() as tx:
            tx.put("A", "0")
            assert b.collect_garbage(grace_seconds=0)
    assert _balances(a) == {"A": 99, "B": 101}


# -- the engine's own MemTable -------------------------------------------------------


def test_buffered_writes_are_committed_before_the_transaction_starts(store):
    e = _accounts()
    e.put("A", "500")
    with e.transaction() as tx:
        assert _balances(_open())["A"] == 500
        assert tx.get("A") == b"500"
        tx.put("A", "470")
    assert e.get("A") == b"470"
    assert e.flush() is None  # the old buffered value cannot come back
    assert _open().get("A") == b"470"


def test_the_engine_refuses_writes_and_a_second_transaction_while_one_is_open(store):
    e = _accounts()
    with e.transaction() as tx:
        for call in (
            lambda: e.put("A", "1"),
            lambda: e.delete("A"),
            lambda: e.flush(),
            lambda: e.transaction().__enter__(),
        ):
            with pytest.raises(RuntimeError, match="transaction is open"):
                call()
        tx.put("A", "2")
    e.put("B", "3")
    e.flush()
    assert _balances(_open()) == {"A": 2, "B": 3}


# -- a commit without an answer --------------------------------------------------------


def test_lost_reply_cannot_move_the_money_twice(store):
    a, b = _accounts(), _open()
    store.lose_swap_reply = 1
    with pytest.raises(CommitOutcomeUnknown, match="flush"):
        _transfer(a)
    assert _balances(_open()) == {"A": 70, "B": 130}  # it did take effect
    for call in (lambda: _transfer(a), lambda: a.put("A", "1"), lambda: a.delete("A")):
        with pytest.raises(CommitOutcomeUnknown):
            call()
    b.put("other", "0")
    b.flush()
    assert a.flush() is not None  # settled: committed
    assert _balances(_open()) == {"A": 70, "B": 130, "other": 0}
    _transfer(a)
    assert _balances(_open())["A"] == 40


def test_swap_that_never_arrived_is_committed_once_by_flush(store):
    a = _accounts()
    store.drop_swap = 1
    with pytest.raises(CommitOutcomeUnknown):
        _transfer(a)
    assert _balances(_open()) == {"A": 100, "B": 100}
    a.flush()
    assert a.flush() is None
    assert _balances(_open()) == {"A": 70, "B": 130}


def test_swap_that_never_arrived_is_a_conflict_if_someone_committed_since(store):
    a, b = _accounts(), _open()
    store.drop_swap = 1
    with pytest.raises(CommitOutcomeUnknown):
        _transfer(a)
    _transfer(b, 1)
    store.fail_reads = 1
    with pytest.raises(CommitOutcomeUnknown):
        a.flush()  # still no answer
    with pytest.raises(VersionConflict):
        a.flush()  # settled: not committed
    _transfer(a)
    assert _balances(_open()) == {"A": 69, "B": 131}


def test_an_unknown_checked_flush_is_not_settled_by_a_new_transaction(store):
    """Its VersionConflict would look like one of the transaction."""
    a, b = _accounts(), _open()
    seq = _seq(a)
    a.put("A", "1")
    store.drop_swap = 1
    with pytest.raises(TimeoutError):
        a.flush(expected_seq=seq)
    _transfer(b)
    with pytest.raises(CommitOutcomeUnknown):
        _transfer(a)
    with pytest.raises(VersionConflict):
        a.flush()
    _transfer(a)
    assert _balances(_open()) == {"A": 40, "B": 160}


# -- write-ahead log -------------------------------------------------------------------


def test_a_crash_at_any_request_with_the_log_on_never_shows_half(store):
    seen: Counter[tuple[int, int]] = Counter()
    crash_at = 0
    while True:
        backing = InMemoryStore()
        with engine_store(backing):
            _accounts(WAL)
        victim = FaultyStore(backing, crash_at=crash_at)
        crashed = True
        with engine_store(victim):
            try:
                e = Engine.open(WAL)
                e.put("note", "0")
                _transfer(e)
                crashed = False
            except (SimulatedCrash, CommitOutcomeUnknown):
                pass
        with engine_store(backing):
            after = _balances(Engine.open(WAL))  # replays the log
        seen[after["A"], after["B"]] += 1
        if not crashed:
            break
        crash_at += 1
    assert set(seen) == {(100, 100), (70, 130)}
    assert crash_at > 10


def test_a_failed_put_in_the_log_cannot_hide_a_committed_transaction(store, monkeypatch):
    """The log write of a put reaches the store but its reply is lost, so put raises."""
    e = _accounts(WAL)
    real = store.put_if_absent

    def lose_reply(key, body):
        real(key, body)
        raise TimeoutError("reply lost")

    monkeypatch.setattr(store, "put_if_absent", lose_reply)
    with pytest.raises(TimeoutError):
        e.put("A", "999")
    monkeypatch.setattr(store, "put_if_absent", real)
    _transfer(e)
    assert _balances(_open(WAL)) == {"A": 70, "B": 130}


def test_failed_log_cleanup_is_not_reported_after_the_commit(store, monkeypatch):
    """An error other than CommitOutcomeUnknown must mean: nothing was committed."""
    e = _accounts(WAL)
    real, calls = store.list_keys, []

    def fail_call(n):
        def list_keys(prefix):
            calls.append(prefix)
            if len(calls) == n:
                raise TimeoutError("list failed")
            return real(prefix)

        return list_keys

    monkeypatch.setattr(store, "list_keys", fail_call(1))
    with pytest.raises(TimeoutError):
        _transfer(e)
    assert _balances(_open()) == {"A": 100, "B": 100}
    calls.clear()
    monkeypatch.setattr(store, "list_keys", fail_call(2))
    _transfer(e)  # one cleanup, before the commit; a second one would fail here
    assert _balances(_open()) == {"A": 70, "B": 130}


# -- GC, branches, restore ---------------------------------------------------------------


@pytest.mark.parametrize("read", [lambda tx: tx.get("A"), lambda tx: list(tx.scan())])
def test_a_file_deleted_by_gc_raises_instead_of_a_wrong_answer(store, read):
    a, b = _accounts(), _open()
    _transfer(b)
    with pytest.raises(NotFound):
        with a.transaction() as tx:
            tx.put("C", "1")
            b.maybe_compact()
            b.collect_garbage(grace_seconds=0)
            read(tx)
    assert _balances(_open()) == {"A": 70, "B": 130}


def test_a_transaction_belongs_to_one_branch(store):
    main = _accounts()
    dev = main.branch("dev")
    with main.transaction() as tx:
        tx.put("A", "1")
        _transfer(dev)  # a commit on another branch is no conflict
    assert _balances(main) == {"A": 1, "B": 100}
    assert _balances(dev) == {"A": 70, "B": 130}


def test_a_restore_during_a_transaction_is_a_conflict(store):
    a, b = _accounts(), _open()
    first = b.snapshots()[0].manifest_key
    _transfer(b)
    with pytest.raises(VersionConflict):
        with a.transaction() as tx:
            tx.put("A", str(int(tx.get("A")) - 30))
            b.restore(first)
    assert _balances(a) == {"A": 100, "B": 100}


# -- random runs against a serial model ----------------------------------------------------

LEVELED = {"compaction_strategy": "leveled", "leveled_l0_max": 2, "leveled_fanout": 2}
RUNS = {
    "tiered": BASE,
    "leveled": replace(BASE, **LEVELED),
    "split": replace(BASE, **LEVELED, compaction_target_file_bytes=24),
}
KEYS = [f"acct{i}" for i in range(6)]


class _Run:
    """Four engines take turns, one step at a time, in a random order. Two transfer
    between accounts, one adds up all accounts, one writes unrelated keys with plain
    flushes, compacts and collects garbage. ``model`` holds the committed transfers applied
    one after another, in commit order."""

    def __init__(self, store, config, seed: int) -> None:
        self.store, self.config = store, config
        self.rng = random.Random(seed)
        self.count: Counter[str] = Counter()
        self.model = dict.fromkeys(KEYS, 100)
        setup = _open(config)
        for k in KEYS:
            setup.put(k, "100")
        setup.flush()

    def committed(self, src: str, dst: str, amount: int, read: tuple[int, int]) -> None:
        assert read == (self.model[src], self.model[dst])  # as if it had run alone
        self.model[src] -= amount
        self.model[dst] += amount
        self.count["commits"] += 1

    def transfers(self):
        e = _open(self.config)
        while True:
            src, dst = self.rng.sample(KEYS, 2)
            amount = self.rng.randint(1, 60)
            fault = self.rng.choice(["lose_swap_reply", "drop_swap", *[None] * 8])
            try:
                with e.transaction() as tx:
                    yield
                    a = int(tx.get(src) or 0)
                    yield
                    b = int(tx.get(dst) or 0)
                    yield
                    for k, v in ((src, a - amount), (dst, b + amount)):
                        if v:
                            tx.put(k, str(v))
                        else:
                            tx.delete(k)
                            self.count["deletes"] += 1
                        assert int(tx.get(k) or 0) == v
                        yield
                    if fault:
                        setattr(self.store, fault, 1)
                self.committed(src, dst, amount, (a, b))
            except VersionConflict:
                self.count["conflicts"] += 1
            except NotFound:
                self.count["file gone"] += 1
            except CommitOutcomeUnknown:
                if fault == "lose_swap_reply":  # it did commit, before anybody else runs
                    self.committed(src, dst, amount, (a, b))
                yield
                try:
                    e.flush()
                    self.count[f"{fault}: committed"] += 1
                    if fault == "drop_swap":
                        self.committed(src, dst, amount, (a, b))
                except VersionConflict:
                    assert fault == "drop_swap"
                    self.count["drop_swap: conflict"] += 1
            self.store.lose_swap_reply = self.store.drop_swap = 0
            yield

    def audits(self):
        e = _open(self.config)
        while True:
            try:
                with e.transaction() as tx:
                    expected = dict(self.model)
                    got = {}
                    for k in KEYS:
                        yield
                        got[k] = int(tx.get(k) or 0)
                    assert got == expected and sum(got.values()) == 600
                    scanned = {k.decode(): int(v) for k, v in tx.scan("acct", "accu")}
                    assert scanned == {k: v for k, v in expected.items() if v}
                self.count["audits"] += 1
            except NotFound:
                self.count["file gone"] += 1
            yield

    def housekeeping(self):
        e = _open(self.config)
        while True:
            for _ in range(self.rng.randint(5, 25)):
                yield
            what = self.rng.choice(["flush", "compact", "compact", "gc"])
            if what == "flush":
                e.put(f"note{self.rng.randint(0, 3)}", "x")
                e.flush()
            elif what == "compact":
                self.count["compactions"] += e.maybe_compact() is not None
            else:
                self.count["files deleted"] += len(e.collect_garbage(grace_seconds=0))

    def go(self, steps: int) -> Counter[str]:
        parts = [self.transfers(), self.transfers(), self.audits(), self.housekeeping()]
        for _ in range(steps):
            next(self.rng.choice(parts))
        for p in parts:
            p.close()
        final = {k.decode(): int(v) for k, v in _open(self.config).scan("acct", "accu")}
        assert final == {k: v for k, v in self.model.items() if v}
        assert sum(final.values()) == 600
        return self.count


@pytest.mark.parametrize("name", sorted(RUNS))
def test_random_interleaved_transactions_equal_a_serial_run(name, monkeypatch):
    import s3lsm.engine as engine_mod
    from tests.flaky_store import FlakyStore

    total: Counter[str] = Counter()
    for seed in range(20):
        store = FlakyStore()
        monkeypatch.setattr(engine_mod, "ObjectStore", lambda config, s=store: s)
        total += _Run(store, RUNS[name], seed).go(steps=600)
    print(name, dict(total))
    for what in (
        "commits",
        "conflicts",
        "audits",
        "deletes",
        "compactions",
        "files deleted",
        "file gone",
        "lose_swap_reply: committed",
        "drop_swap: committed",
        "drop_swap: conflict",
    ):
        assert total[what] > 0, (what, total)


# -- MinIO ---------------------------------------------------------------------------------


@pytest.mark.integration
def test_transactions_on_minio(config):
    a, b = _accounts(config), Engine.open(config)
    _transfer(a)
    with pytest.raises(VersionConflict):
        with a.transaction() as tx:
            _transfer(b, 5)
            assert (tx.get("A"), tx.get("B")) == (b"70", b"130")
            tx.put("A", "40")
    assert _balances(Engine.open(config)) == {"A": 65, "B": 135}


@pytest.mark.integration
def test_transfers_from_four_threads_at_the_same_time_on_minio(config):
    """One engine per thread. A fifth thread adds up all accounts in one transaction."""
    _accounts(config, **dict.fromkeys(KEYS, 100))
    done = threading.Event()

    def transfers(seed: int) -> Counter[str]:
        rng, e, moved = random.Random(seed), Engine.open(config), Counter()
        for _ in range(10):
            src, dst = rng.sample(KEYS, 2)
            while True:
                try:
                    with e.transaction() as tx:
                        a, b = int(tx.get(src)), int(tx.get(dst))
                        tx.put(src, str(a - 7))
                        tx.put(dst, str(b + 7))
                    break
                except VersionConflict:
                    done.wait(rng.random() * 0.03)
            moved[src] -= 7
            moved[dst] += 7
        return moved

    def sums() -> list[int]:
        e, seen = Engine.open(config), []
        while not done.is_set():
            with e.transaction() as tx:
                seen.append(sum(int(tx.get(k)) for k in KEYS))
        return seen

    with ThreadPoolExecutor(5) as pool:
        reader = pool.submit(sums)
        try:
            moved = list(pool.map(transfers, range(4)))
        finally:
            done.set()
    assert set(reader.result()) == {600}
    want = {k: 100 + sum(m[k] for m in moved) for k in KEYS}
    assert _balances(Engine.open(config)) == want
