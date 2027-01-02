"""Item (t), fixed in P9: expiry is decided by the log, the same on every replica.

Each log entry carries the leader's timestamp (never below the previous entry's) and
every node applies it at that time, never at its own clock; reads never change the
store and treat an expired key as absent; only the leader removes expired keys, by
proposing conditional DEL entries. The seeded check across replicas, with its
mutations, is ``tests/test_raft_apply_sim.py``; here: the pieces, the ledger and wire
formats (old entries without a timestamp stay readable), snapshots, and a real cluster.
"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

from miniredis.ledger import WriteLedger
from miniredis.ledger_log import TS_VERSION
from miniredis.ledger_replay import replay_log
from miniredis.replication import expiry
from miniredis.replication.append_service import entry_from_proto, entry_to_proto
from miniredis.replication.node_log import NodeLog, Write, entry_from_record
from miniredis.replication.raft_log import Entry
from miniredis.replication.state_machine import EXPIRED_ONLY, apply_write
from miniredis.state_snapshot import StateMachine
from miniredis.storage import Store
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    STEADY_LEADER_TIMEOUT_MS,
    _wait_until,
    cluster_factory,
)
from tests.test_raft import raft_cluster, wait_for_leader  # noqa: F401


class Clock:
    def __init__(self, now: float) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


# ── the store ────────────────────────────────────────────────────────────────


def test_a_read_treats_an_expired_key_as_absent_and_changes_nothing() -> None:
    clock = Clock(100.0)
    store = Store(clock=clock)
    store.set(b"k", b"v", expires_at=105.0)
    assert store.get(b"k") == b"v" and store.exists(b"k")
    clock.now = 105.0
    before = (store.mutation_count, store.merkle_key_count())
    assert store.get(b"k") is None and not store.exists(b"k")
    assert store.snapshot_items() == [] and store.version(b"k")[2] is False
    assert (store.mutation_count, store.merkle_key_count()) == before, "a read removed nothing"
    assert store.snapshot_items(include_expired=True) == [(b"k", b"v", 105.0)]


def test_read_time_never_goes_back_and_never_below_the_log_clock() -> None:
    clock = Clock(100.0)
    store = Store(clock=clock)
    store.advance_log_clock(200_000)  # an applied entry stamped 200 s (a leader ahead of us)
    store.set(b"k", b"v", expires_at=150.0)
    assert store.get(b"k") is None, "expired for the entry that applied at 200 s: stays absent here"
    assert store.read_time() == 200.0
    clock.now = 300.0
    assert store.read_time() == 300.0
    clock.now = 250.0  # this node's clock stepped back
    assert store.read_time() == 300.0


def test_a_write_applies_at_the_entry_time_not_the_node_clock() -> None:
    """Two replicas whose clocks disagree apply the same entries at the same times."""
    replies = []
    for node_clock in (0.0, 10_000.0):
        store = Store(clock=Clock(node_clock))
        apply_write(store, "SET", b"k", b"v", 0, 105_000, now=100.0)
        replies.append(
            (
                apply_write(store, "EXPIRE", b"k", b"", 10, 0, now=104.0).reply,  # live: TTL from 104 s
                store.snapshot_items(include_expired=True),
                apply_write(store, "DEL", b"k", b"", 0, 0, now=114.0).reply,  # expired at 114 s
                store.merkle_key_count(),
            )
        )
    assert replies[0] == replies[1] == (b":1\r\n", [(b"k", b"v", 114.0)], b":0\r\n", 0)


def test_the_leaders_expiry_entry_keeps_a_key_written_after_it_chose_the_key() -> None:
    store = Store(clock=Clock(0.0))
    apply_write(store, "SET", b"k", b"old", 0, 100_000, now=50.0)
    apply_write(store, "SET", b"k", b"new", 0, 0, now=120.0)  # reached the key first
    assert apply_write(store, "DEL", b"k", EXPIRED_ONLY, 0, 0, now=121.0).reply == b":0\r\n"
    assert store.get(b"k") == b"new"
    apply_write(store, "SET", b"j", b"v", 0, 100_000, now=50.0)
    assert store.expired_keys(130.0, 10) == [b"j"]
    assert apply_write(store, "DEL", b"j", EXPIRED_ONLY, 0, 0, now=130.0).reply == b":1\r\n"
    assert store.snapshot_items(include_expired=True) == [(b"k", b"new", None)]


# ── timestamps: the leader, the wire, the ledger, replay ─────────────────────


async def test_the_leader_stamps_entries_with_its_clock_never_going_back() -> None:
    clock = Clock(10.0)
    store = Store(clock=clock)
    log = NodeLog(store)
    log.leader_term = 1
    entry, _, _ = log.append(1, Write("SET", b"a", b"1"))
    assert entry.data.ts_ms == 10_000
    clock.now = 5.0  # a slower clock (as a new leader's can be)
    entry, _, _ = log.append(1, Write("SET", b"b", b"1"))
    assert entry.data.ts_ms == 10_000, "never below the previous entry's timestamp"
    store.advance_log_clock(20_000)  # e.g. a snapshot from a leader ahead of this one
    log.log.entries.clear()
    entry, _, _ = log.append(1, Write("SET", b"c", b"1"))
    assert entry.data.ts_ms == 20_000, "never below the log clock"


def test_the_timestamp_travels_in_append_entries() -> None:
    entry = Entry(3, 4, Write("EXPIRE", b"k", b"", 10, 0, "", 123_456))
    assert entry_from_proto(entry_to_proto(entry)).data == entry.data


async def test_the_ledger_records_a_timestamped_entry_as_version_3(tmp_path: Path) -> None:
    ledger = WriteLedger(tmp_path)
    ledger.open()
    await ledger.start()
    ledger.append_op(epoch=1, seq=1, op="SET", key=b"k", value=b"v", deadline_ms=105_000, entry=True, ts_ms=1)
    ledger.append_op(epoch=1, seq=2, op="SET", key=b"old", value=b"v", ttl_seconds=100, entry=True)
    ledger.append_op(epoch=1, seq=3, op="EXPIRE", key=b"k", ttl_seconds=10, entry=True, ts_ms=110_000)
    ledger.append_commit((1, 3))
    await ledger.settle()
    assert ledger.verify().ok
    await ledger.close()
    records = [json.loads(line) for line in (tmp_path / "ledger.jsonl").read_bytes().splitlines()]
    assert [(r["v"], r.get("ts_ms")) for r in records[:3]] == [
        (TS_VERSION, 1),
        (2, None),
        (TS_VERSION, 110_000),
    ]

    reopened = WriteLedger(tmp_path)
    opened = reopened.open()
    assert [entry_from_record(r.payload).data.ts_ms for r in opened[:3]] == [1, 0, 110_000]
    # Replayed on a node whose own clock is far off: the entry's time decides. At 110 s
    # the key (deadline 105 s) has expired, so EXPIRE finds nothing and removes it; the
    # version 2 entry in between applies at the log clock (1 ms): its TTL runs to 100.001 s.
    store = Store(clock=Clock(0.0))
    replay_log(opened, store)
    assert store.snapshot_items(include_expired=True) == [(b"old", b"v", 100.001)]
    assert store.log_clock_ms == 110_000
    if reopened._lock is not None:
        reopened._lock.release()


def test_a_log_with_no_timestamp_applies_at_the_node_clock_as_before() -> None:
    """A version 2 log (written wholly before P9): no log clock yet."""
    store = Store(clock=Clock(500.0))
    assert store.advance_log_clock(0) is None
    log = NodeLog(store)
    log._result(Entry(1, 1, Write("SET", b"k", b"v", 100)))
    assert store.snapshot_items() == [(b"k", b"v", 600.0)]


# ── snapshots ────────────────────────────────────────────────────────────────


def test_a_snapshot_keeps_absolute_deadlines_and_the_log_clock() -> None:
    store = Store(clock=Clock(0.0))
    apply_write(store, "SET", b"live", b"1", 0, 500_000, now=100.0)
    apply_write(store, "SET", b"gone", b"2", 0, 150_000, now=100.0)
    store.advance_log_clock(200_000)
    snap = StateMachine(store).capture((1, 3), "head", (1, 3), (1, 3))
    restored = Store(clock=Clock(0.0))  # a node whose clock is far behind
    StateMachine(restored).restore(snap)
    assert restored.snapshot_items(include_expired=True) == store.snapshot_items(include_expired=True)
    assert restored.log_clock_ms == 200_000
    assert restored.get(b"live") == b"1" and restored.get(b"gone") is None


# ── a real cluster ───────────────────────────────────────────────────────────


async def test_only_the_leader_removes_an_expired_key_through_the_log(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    logs = {n: cluster.nodes[n].election.node_log for n in NODE_IDS}
    applied: dict[str, list[Write]] = {n: [] for n in NODE_IDS}
    for n, log in logs.items():
        log.on_result = lambda entry, result, n=n: applied[n].append(entry.data)

    assert await cluster.command(leader, "SET", "t", "v", "EX", "1") == b"+OK"
    stamped = logs[leader].log.entries[-1].data
    assert stamped.op == "SET" and stamped.ts_ms > 0 and stamped.expiry_deadline_ms == 0

    def removed_everywhere() -> bool:
        return all(cluster.nodes[n].store.merkle_key_count() == 0 for n in NODE_IDS)

    await _wait_until(removed_everywhere, 5, "the expired key removed on every node")
    for n in NODE_IDS:
        expiry = [w for w in applied[n] if w.op == "DEL" and w.value == EXPIRED_ONLY]
        assert [w.key for w in expiry] == [b"t"], f"{n} removed it by the leader's entry"
        assert expiry[0].ts_ms >= stamped.ts_ms + 1000


# ── background expiry: adaptive, never starving writes ───────────────────────


class FakeReplicator:
    """Applies a proposed entry at once (as a commit would); records when it came."""

    ready, speculative = True, False

    def __init__(self, store: Store) -> None:
        self.node_log = NodeLog(store)
        self.turns = 0  # bumped by another task: proposals at different values were interleaved
        self.proposed: list[tuple[int, bytes]] = []

    def propose(self, write: Write, speculative: bool = False) -> tuple[Any, asyncio.Future[Any], Any]:
        self.proposed.append((self.turns, write.key))
        store = self.node_log.store
        apply_write(store, write.op, write.key, write.value, 0, 0, now=store.read_time())
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        future.set_result(b":1\r\n")
        return None, future, None


async def test_background_expiry_keeps_going_while_batches_are_full_and_yields_between_them() -> None:
    store = Store(clock=Clock(1_000.0))
    for i in range(1_000):
        store.set(b"k%d" % i, b"v", expires_at=10.0)
    store.set(b"live", b"v", expires_at=5_000.0)
    fake = FakeReplicator(store)
    task = asyncio.create_task(expiry.run(fake, interval_s=0.01, batch=64, budget_s=1.0))

    async def other_work() -> None:
        while True:
            fake.turns += 1
            await asyncio.sleep(0)

    other = asyncio.create_task(other_work())
    try:
        start = time.monotonic()
        while store.merkle_key_count() > 1 and time.monotonic() - start < 5:
            await asyncio.sleep(0.005)
    finally:
        task.cancel()
        other.cancel()
    assert store.snapshot_items(include_expired=True) == [(b"live", b"v", 5_000.0)]
    assert len(fake.proposed) == 1_000, "each expired key proposed once"
    turns = {t for t, _ in fake.proposed}
    assert len(turns) >= 1_000 // 64, "batch by batch, other tasks ran between batches"


class Uncommitted(FakeReplicator):
    """Its entries are never applied: they stay pending."""

    def propose(self, write: Write, speculative: bool = False) -> tuple[Any, asyncio.Future[Any], Any]:
        self.proposed.append((self.turns, write.key))
        return None, asyncio.get_running_loop().create_future(), None


async def test_background_expiry_stops_at_the_pending_cap_and_the_budget() -> None:
    store = Store(clock=Clock(1_000.0))
    for i in range(500):
        store.set(b"k%d" % i, b"v", expires_at=10.0)
    fake = Uncommitted(store)
    task = asyncio.create_task(expiry.run(fake, interval_s=0.01, batch=64, budget_s=1.0, max_pending=200))
    await asyncio.sleep(0.2)
    task.cancel()
    assert len(fake.proposed) == 200, "no more than max_pending entries are pending"
    assert len({k for _, k in fake.proposed}) == 200

    fake2 = FakeReplicator(store)
    task = asyncio.create_task(expiry.run(fake2, interval_s=0.05, batch=10, budget_s=0.0))
    await asyncio.sleep(0.08)
    task.cancel()
    assert len(fake2.proposed) == 10, "a spent budget ends the tick after one batch"


async def test_a_burst_of_expirations_is_cleared_without_starving_writes(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    # P9 (b): with ledger writes off the loop the leader clears 5,000 before 40 writes end
    burst = 20_000
    for n in NODE_IDS:  # the same replicated state on every node, as if each key was SET EX
        store = cluster.nodes[n].store
        for i in range(burst):
            store.set(b"b%d" % i, b"v", expires_at=1.0)
    latencies = []
    started = time.monotonic()
    for i in range(40):
        sent = time.monotonic()
        assert await cluster.command(leader, "SET", f"w{i}", "x") == b"+OK"
        latencies.append(time.monotonic() - sent)
    writes_s = time.monotonic() - started
    during = cluster.nodes[leader].store.merkle_key_count() - 40
    assert during > 0, "the writes ran while the burst was being cleared (raise the burst if not)"

    def cleared() -> bool:
        return all(cluster.nodes[n].store.merkle_key_count() == 40 for n in NODE_IDS)

    await _wait_until(cleared, 30, "the burst removed on every node")
    cleared_s = time.monotonic() - started
    print(
        f"burst {burst}: cleared in {cleared_s:.1f} s; 40 writes in {writes_s:.2f} s (max {max(latencies):.3f} s)"
    )
    assert max(latencies) < 1.0, f"a write waited {max(latencies):.2f} s behind the expiry entries"
