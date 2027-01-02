"""P7: snapshots and log compaction (``miniredis.compaction``).

A harness (ledger, NodeLog, state machine, compactor; recovery through the node's own
``log_wiring.recover``) checks every crash point: during the snapshot write, between
the durable snapshot and the log cut, during the cut, a corrupt newest snapshot, both
snapshots corrupt. Each "crash" leaves the files as the process left them; the
restart must rebuild exactly the state the node had applied. A real single node
checks the wiring: snapshots bound the log, a restart restores and VERIFY anchors.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from miniredis import ledger_segments as segs
from miniredis import sessions
from miniredis.compaction import Compactor, Thresholds
from miniredis.ledger import LedgerCorruptionError, WriteLedger
from miniredis.replication.log_wiring import open_ledger, recover
from miniredis.replication.node_log import NodeLog, Write
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.raft_log import Entry
from miniredis.sessions import Request
from miniredis.state_snapshot import StateMachine
from miniredis.state_snapshot_files import SnapshotFiles
from miniredis.storage import Store
from miniredis.txn.participant import Participant
from tests.test_leader_recovery import (
    NODE_IDS,
    LocalCluster,
    _free_ports,
    _wait_until,
    leader_write,
    steer_election,
)
from tests.test_persistence import PersistentCluster, _cmd, _single_node

NOW = 1_700_000_000.0


class Harness:
    """One follower's replicated state with a ledger and a compactor."""

    def __init__(
        self, directory: Path, entries: int = 20, segment_bytes: int = 1500, log_bytes: int = 1 << 40
    ) -> None:
        self.directory = directory
        self.store = Store(clock=lambda: NOW)
        self.progress = ReplicationProgress("n")
        self.participant = Participant("n", None, lambda: 0)
        self.ledger = WriteLedger(directory, "always", segment_bytes=segment_bytes)
        self.log = NodeLog(self.store, self.progress, self.ledger, "n")
        machine = StateMachine(self.store, self.progress, self.participant)
        self.compactor = Compactor(
            self.log, machine, SnapshotFiles(directory), self.ledger, Thresholds(log_bytes, entries, 5), "n"
        )
        self.log.on_applied_entries = self.compactor.on_applied
        self.ledger.anchor = self.compactor.anchor
        txn = SimpleNamespace(restore=self.participant.restore)
        self.node = SimpleNamespace(
            store=self.store,
            progress=self.progress,
            txn=txn,
            election=SimpleNamespace(node_log=self.log),
            compactor=self.compactor,
            ledger=self.ledger,
        )
        self.seq = 0
        self.client = ""

    async def open(self) -> Harness:
        recover(self.node, open_ledger(self.node))
        await self.ledger.start()
        self.seq = self.log.last()[1]
        return self

    def append(self, write: Write, commit: bool = True) -> None:
        self.seq += 1
        prev = self.log.last()
        commit_to = (1, self.seq) if commit else self.log.commit
        self.log.accept(prev, [Entry(1, self.seq, write)], commit_to)
        self.log.apply_committed()

    def commit(self) -> None:
        self.log.accept(self.log.last(), [], self.log.last())
        self.log.apply_committed()

    async def writes(self, count: int, start: int = 0) -> None:
        for i in range(start, start + count):
            key = b"k%d" % (i % 7)
            if i % 11 == 0:
                self.append(Write("SET", key, b"v%d" % i, 0, int(NOW * 1000) + i))
            elif i % 13 == 0:
                self.append(Write("DEL", key))
            elif i % 5 == 0 and self.client:
                value = sessions.req_value(Request(self.client, i, 0), i, "SET", key, b"s%d" % i, 0, 0)
                self.append(Write(sessions.REQ_OP, self.client.encode(), value))
            else:
                self.append(Write("SET", key, b"v%d" % i))
            while self.compactor.running:  # a steady pace: each trigger finds the last one done
                await asyncio.sleep(0.001)
        await self.settle()

    def open_session(self) -> None:
        self.append(Write(sessions.SESSION_OP, b"", sessions.session_value(1)))
        self.client = sessions.client_id(self.log.last())

    async def settle(self) -> None:
        while self.compactor.running:
            await asyncio.sleep(0.005)
        await self.ledger.wait_written()

    def state(self) -> dict[str, Any]:
        return {
            "data": dict(self.store._data),
            "expiries": dict(self.store._expiries),
            "sessions": self.store.sessions.state(),
            "digest": self.progress.snapshot().history_digest,
            "applied": self.log.applied,
            "last": self.log.last(),
            "uncommitted": [e.position for e in self.log.log.entries if e.position > self.log.commit],
        }

    async def close(self) -> None:
        await self.compactor.aclose()
        await self.ledger.close()


async def _restart(directory: Path, **kwargs: Any) -> Harness:
    return await Harness(directory, **kwargs).open()


async def test_snapshots_cut_the_log_and_a_restart_rebuilds_the_same_state(tmp_path: Path) -> None:
    node = await Harness(tmp_path).open()
    node.open_session()
    await node.writes(300)
    assert len(node.compactor.history) >= 10
    assert node.ledger.segments[0].first_record > 0, "old segments were deleted"
    assert len(node.compactor.files.positions()) == 2
    assert len(node.log.log.entries) <= 20 + 5, "memory keeps entries since the snapshot plus trailing ones"
    expected = node.state()
    await node.ledger.settle()
    report = node.ledger.verify()
    assert report.ok and report.snapshot is not None
    await node.close()

    restarted = await _restart(tmp_path)
    assert restarted.state() == expected
    await restarted.ledger.settle()
    assert restarted.ledger.verify().ok
    await restarted.writes(30, start=300)
    await restarted.close()


async def test_after_a_restart_the_triggers_count_from_the_restored_snapshot(tmp_path: Path) -> None:
    node = await Harness(tmp_path, entries=1000, log_bytes=3000).open()
    for start in range(0, 120, 10):  # settle: the byte trigger counts durable bytes
        await node.writes(10, start=start)
    assert node.compactor.history, "the byte threshold took snapshots"
    await node.close()

    restarted = await _restart(tmp_path, entries=1000, log_bytes=3000)
    await restarted.writes(1, start=120)
    await restarted.writes(1, start=121)
    assert not restarted.compactor.history, "the log kept before the restart is not new growth"
    for start in range(122, 242, 10):
        await restarted.writes(10, start=start)
    assert restarted.compactor.history, "growth after the restart still triggers"
    await restarted.close()

    small = await _restart(tmp_path, entries=8)
    assert small.compactor.latest is not None
    replayed = small.log.last()[1] - small.compactor.latest.position[1]
    assert replayed > 0
    await small.writes(max(1, 8 - replayed))
    assert small.compactor.history, "entries replayed after the snapshot count toward the threshold"
    await small.close()


async def test_entries_written_before_a_snapshot_but_not_committed_stay_in_the_log(tmp_path: Path) -> None:
    node = await Harness(tmp_path, entries=1_000).open()
    await node.writes(10)
    node.append(Write("SET", b"late", b"1"), commit=False)
    node.append(Write("SET", b"late", b"2"), commit=False)
    assert node.compactor.trigger()  # applied == commit; the tail is uncommitted
    await node.settle()
    node.append(Write("SET", b"after", b"x"), commit=False)
    expected = node.state()
    assert expected["uncommitted"] == [(1, 11), (1, 12), (1, 13)]
    await node.close()
    restarted = await _restart(tmp_path, entries=1_000)
    assert restarted.state() == expected
    restarted.commit()
    assert restarted.store.get(b"late") == b"2" and restarted.store.get(b"after") == b"x"
    await restarted.close()


async def test_an_async_leader_holds_early_applies_until_a_snapshot_can_capture(tmp_path: Path) -> None:
    """Correction 2: a snapshot holds committed state only. An async leader whose store
    is ahead of its commit is not captured; it applies new writes at commit until the
    commit catches up, then the snapshot is taken and early applies resume."""
    node = await Harness(tmp_path, entries=1).open()
    await node.writes(3)
    taken = len(node.compactor.history)
    node.log.ahead = (1, node.seq + 2)  # as if an async leader applied two entries at append
    node.compactor.on_applied(2)  # ... and reported them: a snapshot is due
    assert len(node.compactor.history) == taken and not node.compactor.running
    assert node.log.hold_speculative, "new writes are applied at commit meanwhile"
    node.append(Write("SET", b"x", b"1"))  # committed: still ahead of what was applied early
    assert node.log.hold_speculative and len(node.compactor.history) == taken
    node.log.ahead = (1, node.seq)  # the commit caught up with what it applied early
    assert node.compactor.trigger()
    assert not node.log.hold_speculative
    await node.settle()
    await node.close()


async def test_the_snapshot_a_follower_needs_is_taken_by_the_trigger_committed_state_only(
    tmp_path: Path,
) -> None:
    """InstallSnapshot's on-demand snapshot (none covers the log's base) goes through
    ``trigger``: an async leader ahead of its commit is not captured, its hold is bounded
    (abandoned after hold_s), and once the commit catches up the snapshot taken holds
    committed state only."""
    node = await Harness(tmp_path, entries=1_000).open()  # the threshold never comes due
    node.compactor.thresholds = dataclasses.replace(node.compactor.thresholds, hold_s=0.2)
    await node.writes(3)
    assert node.compactor.latest is None
    node.log.ahead = (1, node.seq + 2)  # as if an async leader applied two entries at append
    assert node.compactor.snapshot_for_follower() is None
    assert not node.compactor.running and node.compactor.history == [], "not captured ahead of the commit"
    assert node.log.hold_speculative and node.compactor.holds == 1, "the trigger's hold"
    await asyncio.sleep(0.4)
    assert not node.log.hold_speculative and node.compactor.holds_abandoned == 1, "bounded"
    node.log.ahead = (1, node.seq)  # the commit caught up with what it applied early
    assert node.compactor.snapshot_for_follower() is None
    assert node.compactor.running, "taken now, by the trigger"
    await node.settle()
    latest = node.compactor.snapshot_for_follower()
    assert latest is not None and latest.position == node.log.commit == (1, node.seq)
    await node.close()


async def _crash_during(tmp_path: Path, arm) -> dict[str, Any]:
    """Writes with snapshots until *arm* makes one step fail; returns the state the
    node had applied when it "crashed" (the files stay as they are)."""
    node = await Harness(tmp_path).open()
    await node.writes(120)
    arm(node)
    await node.writes(40, start=120)
    expected = node.state()
    await node.close()
    return expected


@pytest.mark.parametrize("step", ["writing", "written", "renamed", "durable"])
async def test_a_crash_while_writing_a_snapshot_loses_nothing(tmp_path: Path, step: str) -> None:
    def arm(node: Harness) -> None:
        def fault(name: str) -> None:
            if name == step:
                node.compactor.files.fault = None
                raise OSError(f"crash at {name}")

        node.compactor.files.fault = fault

    expected = await _crash_during(tmp_path, arm)
    restarted = await _restart(tmp_path)
    assert restarted.state() == expected
    await restarted.close()


async def test_a_crash_between_the_snapshot_and_the_log_cut_loses_nothing(tmp_path: Path) -> None:
    def arm(node: Harness) -> None:
        def fault(name: str) -> None:
            if name == "snapshot_durable":
                node.compactor.fault = None
                raise OSError("crash after the snapshot became durable")

        node.compactor.fault = fault

    expected = await _crash_during(tmp_path, arm)
    restarted = await _restart(tmp_path)
    assert restarted.state() == expected
    await restarted.close()


async def test_a_crash_during_the_log_cut_loses_nothing(tmp_path: Path, monkeypatch) -> None:
    def arm(node: Harness) -> None:
        real = Path.unlink
        deletions = 0

        def unlink(self: Path, missing_ok: bool = False) -> None:
            nonlocal deletions
            if self.name.startswith("ledger"):
                deletions += 1
                if deletions == 2:
                    monkeypatch.setattr(Path, "unlink", real)
                    raise OSError("crash during the cut")
            real(self, missing_ok=missing_ok)

        monkeypatch.setattr(Path, "unlink", unlink)

    expected = await _crash_during(tmp_path, arm)
    restarted = await _restart(tmp_path)
    assert restarted.state() == expected
    await restarted.ledger.settle()
    assert restarted.ledger.verify().ok
    await restarted.close()


def _corrupt(path: Path) -> None:
    data = bytearray(path.read_bytes())
    data[len(data) // 2] ^= 0xFF
    path.write_bytes(bytes(data))


async def test_a_corrupt_newest_snapshot_falls_back_to_the_previous_one(tmp_path: Path) -> None:
    node = await Harness(tmp_path).open()
    node.open_session()
    await node.writes(200)
    expected = node.state()
    newest, previous = node.compactor.files.positions()
    await node.close()
    _corrupt(node.compactor.files.path(newest))

    restarted = await _restart(tmp_path)
    assert restarted.state() == expected
    assert restarted.compactor.latest is not None and restarted.compactor.latest.position == previous
    assert list((tmp_path / "snapshots").glob("*.bad")), "the corrupt one is kept aside"
    await restarted.close()


async def test_with_every_snapshot_corrupt_a_cut_log_refuses_to_start(tmp_path: Path) -> None:
    node = await Harness(tmp_path).open()
    await node.writes(200)
    positions = node.compactor.files.positions()
    await node.close()
    for position in positions:
        _corrupt(node.compactor.files.path(position))
    with pytest.raises(LedgerCorruptionError, match="no snapshot is usable"):
        await _restart(tmp_path)


async def test_verify_checks_the_snapshot_and_the_log_that_continues_it(tmp_path: Path) -> None:
    node = await Harness(tmp_path).open()
    await node.writes(120)
    await node.ledger.settle()
    assert node.ledger.verify().ok
    latest = node.compactor.latest
    assert latest is not None and latest.path is not None
    _corrupt(latest.path)
    await node.ledger.settle()
    report = node.ledger.verify()
    assert not report.ok and "snapshot" in (report.error or "")
    await node.close()


async def test_a_single_node_with_frequent_snapshots_restarts_from_one(tmp_path: Path) -> None:
    port, grpc_port = _free_ports(2)
    overrides = {"snapshot_log_entries": 50, "ledger_segment_bytes": 4096, "snapshot_trailing_entries": 10}
    node = await _single_node(tmp_path, port, grpc_port, **overrides)
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        for i in range(400):
            command = [b"SET", b"key%d" % (i % 13), b"value%d" % i]
            writer.write(b"*3\r\n" + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in command))
        await writer.drain()
        for _ in range(400):
            assert await asyncio.wait_for(reader.readline(), 10) == b"+OK\r\n"
        writer.close()
        compactor = node.compactor
        await _wait_until(lambda: not compactor.running, 10, "the last snapshot finished")
        assert len(compactor.history) >= 5 and len(compactor.files.positions()) == 2
        assert node.ledger.segments[0].first_record > 0
        report = json.loads(await _cmd(port, "VERIFY"))
        assert report["ok"] and report["snapshot"]["records"] > 0 and report["segments"]
        data = dict(node.store._data)
    finally:
        await node.stop()
    node = await _single_node(tmp_path, port, grpc_port, **overrides)
    try:
        assert dict(node.store._data) == data
        assert await _cmd(port, "GET", "key3") == data[b"key3"]
        report = json.loads(await _cmd(port, "VERIFY"))
        assert report["ok"]
    finally:
        await node.stop()


def test_segment_listing_ignores_snapshot_files(tmp_path: Path) -> None:
    (tmp_path / "snapshots").mkdir()
    (tmp_path / "ledger-000003.jsonl").write_bytes(b"")
    assert [i for i, _ in segs.list_segments(tmp_path)] == [3]


class SnapCompactCluster(PersistentCluster):
    """Persistent nodes that snapshot every few dozen entries."""

    def config(self, node_id: str):
        config = super().config(node_id)
        config.snapshot_log_entries = 40
        config.snapshot_trailing_entries = 5
        config.ledger_segment_bytes = 4096
        return config


async def test_a_cluster_with_frequent_snapshots_catches_up_a_follower_and_restarts(tmp_path: Path) -> None:
    cluster = SnapCompactCluster(tmp_path)
    try:
        await cluster.start(*NODE_IDS)
        await steer_election(cluster, "node-a")
        await cluster.stop("node-c")
        for i in range(150):
            assert await leader_write(cluster, "node-a", "SET", f"k{i % 9}", str(i)) == b"+OK"
        leader_log = cluster.nodes["node-a"].election.node_log.log
        assert leader_log.base > (0, 0), "the leader compacted past node-c's log"
        await cluster.start("node-c")
        await _wait_until(
            lambda: all(cluster.in_sync(n, "node-a") for n in ("node-b", "node-c")), 20, "followers caught up"
        )
        for i in range(150, 200):
            assert await leader_write(cluster, "node-a", "SET", f"k{i % 9}", str(i)) == b"+OK"
        await _wait_until(
            lambda: all(cluster.in_sync(n, "node-a") for n in ("node-b", "node-c")), 20, "followers in sync"
        )
        expected = {n: dict(cluster.nodes[n].store._data) for n in NODE_IDS}
        assert expected["node-b"] == expected["node-a"] == expected["node-c"]
        for n in ("node-a", "node-b"):  # node-c may have caught up by a snapshot after the writes
            assert cluster.nodes[n].compactor.history, f"{n} took snapshots"
        for n in NODE_IDS:
            await cluster.stop(n)
        await cluster.start(*NODE_IDS)
        await _wait_until(lambda: len(cluster.primaries()) == 1, 30, "a leader after the restart")
        for n in NODE_IDS:
            assert dict(cluster.nodes[n].store._data) == expected["node-a"], f"{n} restored the same state"
            assert json.loads(await cluster.command(n, "VERIFY"))["ok"]
    finally:
        await cluster.close()


async def test_while_held_an_async_leader_applies_its_writes_at_commit() -> None:
    store = Store()
    log = NodeLog(store, ReplicationProgress("n"), None, "n")

    def setter(value: bytes):
        return lambda entry: store.set(b"k", value)

    first, _, _ = log.append(1, Write("SET", b"k", b"1"), setter(b"1"), speculative=True)
    assert store.get(b"k") == b"1" and log.ahead == first.position, "applied at append"
    log.hold_speculative = True
    second, _, done = log.append(1, Write("SET", b"k", b"2"), setter(b"2"), speculative=True)
    assert store.get(b"k") == b"1" and log.ahead == first.position, "held: not applied at append"
    log.advance_commit(second.position)
    assert store.get(b"k") == b"2" and done.done(), "applied at its commit"


class AsyncSnapCluster(LocalCluster):
    """Async mode, a snapshot every 20 entries, a 600 ms hold."""

    def config(self, node_id: str):
        config = super().config(node_id)
        config.snapshot_log_entries = 20
        config.snapshot_trailing_entries = 5
        config.snapshot_hold_ms = HOLD_MS
        return config


HOLD_MS = 600


async def test_a_snapshot_due_never_stalls_async_writes_and_is_taken_once_the_commit_catches_up(
    tmp_path: Path,
) -> None:
    """Both followers stop receiving entries right after a commit: the trigger comes due on
    the leader's early applies, its hold cannot end (nothing commits), so it is abandoned
    after snapshot_hold_ms, the held writes are answered then, and no hold starts again
    while the commit is stuck. A follower back: the commit catches up and the snapshot
    is taken."""
    cluster = AsyncSnapCluster(write_mode="async", data_dir=tmp_path)
    try:
        await cluster.start(*NODE_IDS)
        await steer_election(cluster, "node-a")
        node = cluster.nodes["node-a"]
        log, compactor = node.election.node_log, node.compactor
        for i in range(5):
            assert await leader_write(cluster, "node-a", "SET", "k", str(i)) == b"+OK"
        await _wait_until(lambda: log.commit == log.last(), 5, "the first writes committed")
        before = len(compactor.history)
        for follower in ("node-b", "node-c"):
            cluster.faults.block("node-a", follower, {"AppendEntries"})
        commit = log.commit
        latencies = []
        for i in range(60):
            started = asyncio.get_running_loop().time()
            assert await cluster.command("node-a", "SET", "k", f"x{i}") == b"+OK", "acknowledged"
            latencies.append(asyncio.get_running_loop().time() - started)
        assert log.commit == commit, "nothing committed: both followers were cut off"
        assert compactor.due(), "the snapshot trigger was reached"
        assert len(compactor.history) == before, "no snapshot of uncommitted state"
        assert compactor.holds >= 1 and compactor.holds_abandoned == compactor.holds
        assert not log.hold_speculative and log.ahead == log.last(), "early applies resumed"
        assert max(latencies) < HOLD_MS / 1000 + 0.7, (
            f"a write waited at most the hold: {max(latencies):.2f}s"
        )
        assert sorted(latencies)[len(latencies) // 2] < 0.1, "the other writes did not wait"

        cluster.faults.unblock("node-a", "node-b", {"AppendEntries"})
        await _wait_until(lambda: log.commit == log.last(), 10, "the commit caught up")
        await _wait_until(lambda: len(compactor.history) > before, 10, "the snapshot was taken")
        assert tuple(compactor.history[-1]["position"]) <= log.commit
        assert await cluster.command("node-a", "GET", "k") == b"x59"
    finally:
        await cluster.close()


async def test_an_expired_hold_applies_the_held_writes_at_once() -> None:
    store = Store()
    log = NodeLog(store, ReplicationProgress("n"), None, "n")
    log.hold_speculative = True
    entries = []
    for value in (b"1", b"2"):
        entries.append(log.append(1, Write("SET", b"k", value), lambda e, v=value: store.set(b"k", v), True))
    assert store.get(b"k") is None and not any(done.done() for _, _, done in entries)
    assert log.release_hold() == 2
    assert store.get(b"k") == b"2" and all(done.done() for _, _, done in entries)
    assert log.ahead == entries[-1][0].position and not log.hold_speculative
    log.advance_commit(entries[-1][0].position)
    assert store.get(b"k") == b"2", "not applied twice at commit"
