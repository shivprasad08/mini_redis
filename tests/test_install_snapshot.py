"""P7 milestone 2: InstallSnapshot (``install_service``, ``snapshot_sender``).

Unit level (the compaction ``Harness``): a follower installs a leader's snapshot file:
only a newer one; one already in its log is acknowledged with its later entries kept;
a crash at every install step leaves either the old state or the installed one, and
the ledger verifies. Cluster level: a follower behind the leader's compacted log
catches up while writes continue; a snapshot being streamed is pinned while
compaction runs (correction 3); a stream broken by the leader or the follower
crashing leaves the follower consistent, and it catches up afterwards.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from miniredis.ledger import LedgerWriteError
from miniredis.replication.install_service import Installer
from miniredis.state_snapshot_codec import decode
from miniredis.state_snapshot_files import SnapshotInfo
from tests.test_compaction import Harness, SnapCompactCluster, _restart
from tests.test_leader_recovery import NODE_IDS, _wait_until, leader_write, steer_election
from tests.test_membership import CORE, MemberCluster

LEADER_WRITES = 300


async def _leader(directory: Path) -> tuple[Harness, SnapshotInfo, bytes]:
    leader = await Harness(directory).open()
    await leader.writes(LEADER_WRITES)
    info = leader.compactor.latest
    assert info is not None
    content, _ = leader.compactor.files.read(info.position)
    return leader, info, content


def _installer(node: Harness, halted: list[str] | None = None) -> Installer:
    return Installer(
        node.compactor, node.log.reset, lambda: True, (halted if halted is not None else []).append
    )


async def _follower(directory: Path, writes: int = 50) -> Harness:
    follower = await Harness(directory, entries=10_000).open()  # takes no snapshots of its own
    await follower.writes(writes)
    return follower


async def test_a_follower_installs_a_newer_snapshot_and_continues_from_it(tmp_path: Path) -> None:
    leader, info, content = await _leader(tmp_path / "leader")
    follower = await _follower(tmp_path / "follower")
    ok, at = await _installer(follower).install(info.position, info.chain_head, content)
    assert ok and at == info.position
    snap = decode(content)
    assert follower.store._data == snap.keys and follower.log.applied == follower.log.last() == info.position
    assert follower.ledger.segments[0].first_record == follower.compactor.latest.local["records"]
    follower.seq = info.position[1]
    await follower.writes(LEADER_WRITES - info.position[1], start=info.position[1])
    assert follower.state() == leader.state(), "the same state as the leader after its later entries"
    expected = follower.state()
    await follower.ledger.settle()
    assert follower.ledger.verify().ok
    await follower.close()
    restarted = await _restart(tmp_path / "follower", entries=10_000)
    await restarted.ledger.settle()
    assert restarted.state() == expected and restarted.ledger.verify().ok
    await restarted.close()
    await leader.close()


async def test_an_older_snapshot_is_refused_and_a_held_one_keeps_the_entries_after_it(tmp_path: Path) -> None:
    leader, info, content = await _leader(tmp_path / "leader")
    follower = await _follower(tmp_path / "follower", writes=LEADER_WRITES + 10)
    follower.log.log.compact_to(follower.log.applied)  # its log no longer holds the snapshot's entry
    assert not follower.log.log.contains(info.position)
    before = follower.state()
    ok, hint = await _installer(follower).install(info.position, info.chain_head, content)
    assert not ok and hint == follower.log.commit and follower.state() == before, "never older over newer"

    behind = await _follower(tmp_path / "behind", writes=info.position[1] + 5)
    behind.append(behind.log.log.entries[-1].data, commit=False)  # an uncommitted entry after it too
    kept = behind.state()
    assert behind.log.log.contains(info.position)
    ok, at = await _installer(behind).install(info.position, info.chain_head, content)
    assert ok and at == info.position and behind.state() == kept, "already held: nothing replaced"
    for node in (leader, follower, behind):
        await node.close()


async def test_a_node_that_needs_a_snapshot_installs_one_at_or_below_its_applied_position(
    tmp_path: Path,
) -> None:
    leader, info, content = await _leader(tmp_path / "leader")
    follower = await _follower(tmp_path / "follower", writes=LEADER_WRITES)
    follower.store._data[b"rogue"] = b"x"  # what an async leader's truncated entry left behind
    follower.log.needs_snapshot = True
    ok, at = await _installer(follower).install(info.position, info.chain_head, content)
    assert ok and at == info.position and not follower.log.needs_snapshot
    assert b"rogue" not in follower.store._data and follower.log.last() == info.position
    await follower.close()
    await leader.close()


async def test_a_corrupt_or_mismatched_snapshot_changes_nothing(tmp_path: Path) -> None:
    leader, info, content = await _leader(tmp_path / "leader")
    follower = await _follower(tmp_path / "follower")
    before = follower.state()
    bad = bytearray(content)
    bad[len(bad) // 2] ^= 0xFF
    assert not (await _installer(follower).install(info.position, info.chain_head, bytes(bad)))[0]
    assert not (await _installer(follower).install(info.position, "0" * 64, content))[0]
    assert follower.state() == before
    await follower.close()
    await leader.close()


def _fault_files(step: str):
    def arm(node: Harness, monkeypatch: Any) -> None:
        def fault(name: str) -> None:
            if name == step:
                node.compactor.files.fault = None
                raise OSError(f"crash at {name}")

        node.compactor.files.fault = fault

    return arm


def _fault_header_durability(node: Harness, monkeypatch: Any) -> None:
    async def crash() -> None:
        raise OSError("crash before the reset header was durable")

    monkeypatch.setattr(node.ledger, "wait_written", crash)


def _fault_rotation(node: Harness, monkeypatch: Any) -> None:
    real = node.ledger.rotate

    def rotate(reset: Any = None) -> None:
        real(reset)
        raise OSError("crash right after the reset header was written")

    monkeypatch.setattr(node.ledger, "rotate", rotate)


@pytest.mark.parametrize(
    "arm",
    [
        _fault_files("writing"),
        _fault_files("written"),
        _fault_files("renamed"),
        _fault_files("durable"),
        _fault_rotation,
        _fault_header_durability,
    ],
    ids=["writing", "written", "renamed", "durable", "header-written", "header-not-durable"],
)
async def test_a_crash_during_the_install_leaves_the_old_or_the_installed_state(
    tmp_path: Path, monkeypatch, arm
) -> None:
    leader, info, content = await _leader(tmp_path / "leader")
    clean = await _follower(tmp_path / "clean")
    assert (await _installer(clean).install(info.position, info.chain_head, content))[0]
    installed = clean.state()
    await clean.close()

    follower = await _follower(tmp_path / "follower")
    old = follower.state()
    arm(follower, monkeypatch)
    halted: list[str] = []
    with pytest.raises(LedgerWriteError):
        await _installer(follower, halted).install(info.position, info.chain_head, content)
    assert halted, "a failed install halts the node (memory is ahead of its disk)"
    await follower.close()
    monkeypatch.undo()

    restarted = await _restart(tmp_path / "follower", entries=10_000)
    assert restarted.state() in (old, installed)
    await restarted.ledger.settle()
    assert restarted.ledger.verify().ok
    if restarted.state() == old:  # the leader sends it again
        assert (await _installer(restarted).install(info.position, info.chain_head, content))[0]
        assert restarted.state() == installed
    await restarted.close()
    await leader.close()


async def test_a_torn_reset_header_restarts_with_the_old_state(tmp_path: Path, monkeypatch) -> None:
    leader, info, content = await _leader(tmp_path / "leader")
    follower = await _follower(tmp_path / "follower")
    old = follower.state()
    _fault_header_durability(follower, monkeypatch)
    with pytest.raises(LedgerWriteError):
        await _installer(follower).install(info.position, info.chain_head, content)
    newest = follower.ledger.segments[-1].path
    await follower.close()
    newest.write_bytes(newest.read_bytes()[:20])  # the header never reached the disk whole
    monkeypatch.undo()
    restarted = await _restart(tmp_path / "follower", entries=10_000)
    await restarted.ledger.settle()
    assert restarted.state() == old and restarted.ledger.verify().ok
    await restarted.close()
    await leader.close()


# ── clusters ────────────────────────────────────────────────────────


async def test_a_follower_behind_the_leaders_log_installs_its_snapshot_while_writes_continue(
    tmp_path: Path,
) -> None:
    """node-b misses entries the leader's log no longer has (and holds a divergent key):
    the leader streams it a snapshot (taking one first: none covers its base) while it
    and node-c keep committing writes; node-b refuses AppendEntries until it installed
    it, and the leader neither steps down nor loses its term meanwhile."""
    cluster = MemberCluster(None)
    await cluster.start(*CORE)
    try:
        await steer_election(cluster, "node-a", timeout=10)
        for i in range(100):
            assert await leader_write(cluster, "node-a", "SET", f"key{i}", f"v{i}") == b"+OK"
        a, b = cluster.nodes["node-a"], cluster.nodes["node-b"]
        await _wait_until(lambda: cluster.in_sync("node-b", "node-a"), 15, "filled")
        term = a.election.election_epoch
        stop = asyncio.Event()

        async def writer() -> int:
            i = 0
            while not stop.is_set():
                assert await leader_write(cluster, "node-a", "SET", f"w{i % 30}", str(i)) == b"+OK"
                i += 1
            return i

        cluster.faults.block("node-a", "node-b", {"AppendEntries"})
        task = asyncio.create_task(writer())
        try:
            await asyncio.sleep(0.3)
            b.store.set(b"rogue", b"x")  # a divergence only a state transfer repairs
            log = a.election.node_log
            await _wait_until(lambda: log.applied > (term, 101), 5, "writes committed")
            log.log.compact_to(log.log.applied)  # as after a snapshot and more writes
            cluster.faults.heal()
            installer = b.replica_servicer._installer
            await _wait_until(lambda: installer.installed >= 1, 15, "node-b installed a snapshot")
            await asyncio.sleep(0.3)
        finally:
            stop.set()
            writes = await task
        assert writes > 20 and a.dispatcher.replicator.snapshots_sent >= 1
        assert cluster.primaries() == ["node-a"] and a.election.election_epoch == term, "no step-down"
        await _wait_until(lambda: cluster.in_sync("node-b", "node-a"), 15, "converged")
        assert b.store.get(b"rogue") is None
        assert dict(b.store._data) == dict(a.store._data)
    finally:
        await cluster.close()


async def _paused_stream(
    cluster: SnapCompactCluster, leader: str
) -> tuple[asyncio.Event, asyncio.Event, list[tuple[int, int]]]:
    """Make *leader*'s next snapshot stream stop after its first chunk until released;
    the positions streamed are recorded."""
    files = cluster.nodes[leader].compactor.files
    real = files.chunks
    paused, release = asyncio.Event(), asyncio.Event()
    streamed: list[tuple[int, int]] = []

    async def chunks(info: SnapshotInfo, size: int = 4096) -> AsyncIterator[bytes]:
        streamed.append(info.position)
        first = True
        async for piece in real(info, size):
            yield piece
            if first:
                first = False
                paused.set()
                await release.wait()

    setattr(files, "chunks", chunks)  # noqa: B010  # this node only
    return paused, release, streamed


async def _behind_compacted_leader(tmp_path: Path) -> SnapCompactCluster:
    cluster = SnapCompactCluster(tmp_path)
    await cluster.start(*NODE_IDS)
    await steer_election(cluster, "node-a")
    await cluster.stop("node-c")
    for i in range(150):
        assert await leader_write(cluster, "node-a", "SET", f"k{i % 9}", str(i)) == b"+OK"
    assert cluster.nodes["node-a"].election.node_log.log.base > (0, 0), "compacted past node-c"
    return cluster


async def test_a_snapshot_being_streamed_is_deleted_only_after_its_stream_ends(tmp_path: Path) -> None:
    """Correction 3: compaction during an active stream keeps the streamed file."""
    cluster = await _behind_compacted_leader(tmp_path)
    try:
        a = cluster.nodes["node-a"]
        paused, release, positions = await _paused_stream(cluster, "node-a")
        await cluster.start("node-c")
        await asyncio.wait_for(paused.wait(), 20)
        streamed = positions[0]
        path = a.compactor.files.path(streamed)
        for i in range(150):  # three more snapshots: compaction would delete the streamed one
            assert await leader_write(cluster, "node-a", "SET", f"k{i % 9}", f"x{i}") == b"+OK"
        assert a.compactor.latest is not None and a.compactor.latest.position > streamed
        assert streamed not in a.compactor.files.positions()[:2], "no longer one of the two kept"
        assert path.exists() and streamed in a.compactor.files._doomed, "pinned: deleted after its stream"
        release.set()
        await _wait_until(lambda: not a.compactor.files.pinned(streamed), 20, "the stream ended")
        assert not path.exists(), "deleted once its stream ended"
        await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 20, "node-c caught up")
        assert json.loads(await cluster.command("node-c", "VERIFY"))["ok"]
    finally:
        await cluster.close()


async def test_an_error_while_installing_does_not_end_the_followers_sender(tmp_path: Path) -> None:
    """Gate run p7f: on Windows, deleting a pinned snapshot at the end of a broken stream
    raised PermissionError (the chunk generator still held the file) and ended node-c's
    sender for good: node-c was never served again. Any error is now retried."""
    cluster = await _behind_compacted_leader(tmp_path)
    try:
        files = cluster.nodes["node-a"].compactor.files
        real_unpin = files.unpin
        failed: list[tuple[int, int]] = []

        def unpin(position: tuple[int, int]) -> None:
            real_unpin(position)
            if not failed:
                failed.append(position)
                raise PermissionError(13, "in use by another process")

        setattr(files, "unpin", unpin)  # noqa: B010  # this node only
        await cluster.start("node-c")
        await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 20, "node-c caught up")
        assert failed, "the first stream's unpin raised"
    finally:
        await cluster.close()


@pytest.mark.parametrize("crashed", ["leader", "follower"])
async def test_a_stream_broken_by_a_crash_leaves_the_follower_consistent(
    tmp_path: Path, crashed: str
) -> None:
    cluster = await _behind_compacted_leader(tmp_path)
    try:
        paused, release, _ = await _paused_stream(cluster, "node-a")
        await cluster.start("node-c")
        await asyncio.wait_for(paused.wait(), 20)
        if crashed == "follower":
            await cluster.stop("node-c")
            release.set()
            await cluster.start("node-c")
            leader = "node-a"
        else:
            await cluster.stop("node-a")
            release.set()
            leader = "node-b"
            await _wait_until(lambda: cluster.primaries() == ["node-b"], 30, "node-b leads")
        await _wait_until(lambda: cluster.in_sync("node-c", leader), 30, "node-c caught up")
        assert dict(cluster.nodes["node-c"].store._data) == dict(cluster.nodes[leader].store._data)
        assert json.loads(await cluster.command("node-c", "VERIFY"))["ok"]
    finally:
        await cluster.close()
