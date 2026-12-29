"""Raft log replication end to end (P5): in-process clusters in quorum mode, where the
leader replicates through its log (AppendEntries) instead of ReplicateWrite."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from miniredis.ledger_log import NOOP
from miniredis.replication.append_service import entry_to_proto
from miniredis.replication.log_replicator import LogReplicator
from miniredis.replication.node_log import Write
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import Entry
from tests.test_durability import _gate
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    _free_ports,
    _wait_until,
    cluster_factory,
    leader_write,
)
from tests.test_persistence import _cmd, _single_node, pcluster  # noqa: F401
from tests.test_raft import raft_cluster, wait_for_leader  # noqa: F401, F811


def _v2_ops(path: Path) -> list[tuple[int, int, str]]:
    lines = [json.loads(line) for line in (path / "ledger.jsonl").read_bytes().split(b"\n")[:-1]]
    return [(r["epoch"], r["seq"], r["op"]) for r in lines if r.get("v") == 2 and r["kind"] == "op"]


async def test_writes_are_replicated_through_the_log(raft_cluster, tmp_path: Path) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    node = cluster.nodes[leader]
    assert isinstance(node.dispatcher.replicator, LogReplicator)
    term = node.election.election_epoch
    assert node.election.node_log.applied >= (term, 1), "the term's NOOP is applied before writes open"
    assert await cluster.command(leader, "SET", "k", "v") == b"+OK"
    for n in NODE_IDS:
        await _wait_until(lambda n=n: cluster.nodes[n].store.get(b"k") == b"v", 5, f"{n} has k")
        await _wait_until(
            lambda n=n: cluster.nodes[n].election.node_log.applied == node.election.node_log.applied,
            5,
            f"{n} applied the leader's log",
        )
    for n in NODE_IDS:
        ops = _v2_ops(tmp_path / n)
        assert (term, 1, NOOP) in ops and (term, 2, "SET") in ops, (n, ops)
        assert cluster.nodes[n].ledger.verify().ok


async def test_a_write_never_sent_is_answered_not_applied_and_never_applied(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    followers = [n for n in NODE_IDS if n != leader]
    for f in followers:
        cluster.faults.block(leader, f, {"AppendEntries"})
    reply = await cluster.command(leader, "SET", "lost", "x")
    assert reply == b"-ERR quorum not reached, write not applied"
    for f in followers:
        cluster.faults.unblock(leader, f, {"AppendEntries"})
    assert await cluster.command(leader, "SET", "after", "y") == b"+OK"
    for n in NODE_IDS:
        await _wait_until(lambda n=n: cluster.nodes[n].store.get(b"after") == b"y", 5, f"{n} has after")
        assert cluster.nodes[n].store.get(b"lost") is None


async def test_a_write_that_may_have_been_sent_is_answered_outcome_unknown(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    for f in [n for n in NODE_IDS if n != leader]:
        await cluster.stop(f)
    reply = await cluster.command(leader, "SET", "k", "v")
    assert reply.startswith(b"-ERR write outcome unknown"), reply


async def test_a_restarted_follower_keeps_its_log_and_catches_up(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    follower = next(n for n in NODE_IDS if n != leader)
    assert await cluster.command(leader, "SET", "a", "1") == b"+OK"
    await _wait_until(lambda: cluster.nodes[follower].store.get(b"a") == b"1", 5, "follower has a")
    await cluster.stop(follower)
    assert await cluster.command(leader, "SET", "b", "2") == b"+OK"  # leader + the other follower
    await cluster.start(follower)
    await _wait_until(lambda: cluster.nodes[follower].store.get(b"b") == b"2", 10, "follower catches up")
    assert cluster.nodes[follower].store.get(b"a") == b"1"


@pytest.mark.parametrize("write_mode", ["quorum", "async"])
async def test_a_restart_keeps_the_uncommitted_tail_in_the_log(tmp_path: Path, write_mode: str) -> None:
    """A crash after an entry is durable but before its commit record: the restarted
    node keeps the entry in its log (it votes with it, and may have acknowledged it)
    and the next term's NOOP commits it."""
    port, grpc_port = _free_ports(2)
    node = await _single_node(tmp_path, port, grpc_port, write_mode=write_mode)
    try:
        assert await _cmd(port, "SET", "k", "v") == b"+OK"
        position = node.election.node_log.last()
    finally:
        await node.stop()
    path = tmp_path / "solo" / "ledger.jsonl"
    lines = path.read_bytes().splitlines(keepends=True)
    entry = next(i for i, line in enumerate(lines) if json.loads(line).get("op") == "SET")
    path.write_bytes(b"".join(lines[: entry + 1]))  # its commit record never reached the disk

    port, grpc_port = _free_ports(2)
    node = await _single_node(tmp_path, port, grpc_port, write_mode=write_mode)
    try:
        assert node.election.node_log.commit > position, "a new term's NOOP committed it"
        assert await _cmd(port, "GET", "k") == b"v"
    finally:
        await node.stop()


async def test_async_mode_answers_at_append_and_followers_apply_at_commit(raft_cluster) -> None:  # noqa: F811
    """Async mode on the log (option A): the leader applies and answers once its own copy
    is durable, without a quorum; followers apply the entry when it commits."""
    cluster = raft_cluster(write_mode="async")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    log = cluster.nodes[leader].election.node_log
    followers = [n for n in NODE_IDS if n != leader]
    for f in followers:
        cluster.faults.block(leader, f, {"AppendEntries"})
    assert await cluster.command(leader, "SET", "k", "v") == b"+OK", "no quorum needed"
    assert cluster.nodes[leader].store.get(b"k") == b"v"
    assert log.ahead == log.last() > log.commit, "applied ahead of the commit"
    assert all(cluster.nodes[f].store.get(b"k") is None for f in followers)
    for f in followers:
        cluster.faults.unblock(leader, f, {"AppendEntries"})
    for f in followers:
        await _wait_until(lambda f=f: cluster.nodes[f].store.get(b"k") == b"v", 5, f"{f} applied it")
    await _wait_until(lambda: log.commit == log.last(), 5, "committed")


async def test_a_follower_refusing_entries_while_it_resyncs_causes_no_step_down(raft_cluster) -> None:  # noqa: F811
    """B1: while a re-sync is pending a follower refuses AppendEntries (its log is about
    to be replaced). Refusals are not term changes: the leader keeps its lease and term,
    no node campaigns, and writes still commit with the other follower."""
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    lead = cluster.nodes[leader]
    follower, other = (n for n in NODE_IDS if n != leader)
    term = lead.election.election_epoch
    cluster.faults.block(follower, leader, {"MerkleBegin", "SyncSnapshot"})  # the re-sync cannot finish
    cluster.nodes[follower].progress.record_history_mismatch()
    before = cluster.nodes[follower].store.get(b"k")
    for i in range(15):  # 3 s: past the 1 s lease and the 1.5 s election timeout
        assert await cluster.command(leader, "SET", "k", str(i)) == b"+OK"
        await asyncio.sleep(0.2)
    assert cluster.nodes[follower].store.get(b"k") == before, "the re-syncing follower applied nothing"
    assert cluster.nodes[follower].progress.snapshot().history_mismatch
    assert cluster.primaries() == [leader]
    assert {cluster.nodes[n].election.election_epoch for n in NODE_IDS} == {term}, "no new election"
    assert cluster.nodes[other].store.get(b"k") == b"14"
    cluster.faults.heal()
    await _wait_until(
        lambda: cluster.nodes[follower].store.get(b"k") == b"14", 10, "re-synced, then caught up"
    )
    assert not cluster.nodes[follower].progress.snapshot().history_mismatch
    assert lead.election.election_epoch == term


async def test_a_leader_that_steps_down_with_an_entry_in_flight_answers_outcome_unknown(
    pcluster,  # noqa: F811
) -> None:
    """Item (p) stress, seed 1 (P5): the leader's lease expired while its AppendEntries
    carrying a write was in flight. Cancelling the send made it forget the entry had
    left, so it dropped it and answered "not applied"; the followers held it and the
    next leader committed it. Here the followers hold the entry (their fsync, and so
    their reply, is held back) when node-a steps down: the reply is exactly "outcome
    unknown", node-a keeps the entry, and every node ends with the write."""
    cluster = await pcluster(write_mode="quorum")
    assert await leader_write(cluster, "node-a", "SET", "k", "old") == b"+OK"
    followers = ("node-b", "node-c")
    for f in followers:
        commit = cluster.nodes[f].ledger._commit
        await _wait_until(lambda c=commit: c.durable == c.written, 5, f"{f} fsynced everything so far")
    gates = {f: _gate(cluster.nodes[f]) for f in followers}
    leader = cluster.nodes["node-a"]
    write = asyncio.ensure_future(cluster.command("node-a", "SET", "k", "new", timeout=10))
    await _wait_until(lambda: all(g.entered.is_set() for g in gates.values()), 5, "both followers hold it")
    position = leader.election.node_log.last()
    await leader.election.step_down("test: the lease expired with a request in flight")
    try:
        assert await asyncio.wait_for(write, 5) == b"-ERR write outcome unknown (the leader stepped down)"
        assert leader.election.node_log.log.contains(position), "node-a did not drop it"
    finally:
        for g in gates.values():
            g.gate.set()
    for n in NODE_IDS:
        await _wait_until(lambda n=n: cluster.nodes[n].store.get(b"k") == b"new", 15, f"{n} has the write")


@pytest.mark.parametrize("who", ["follower", "deposed_leader"])
async def test_a_truncate_outside_append_entries_halts_the_node(pcluster, who: str) -> None:  # noqa: F811
    """The truncate invariant (P5): outside a leader's AppendEntries, only the leader of
    an entry's term may drop it. Anything else is refused and halts the node (fail-stop)."""
    cluster = await pcluster(write_mode="quorum")
    assert await leader_write(cluster, "node-a", "SET", "k", "v") == b"+OK"
    name = "node-b" if who == "follower" else "node-a"
    node = cluster.nodes[name]
    if who == "deposed_leader":
        await node.election.step_down("test")
    log = node.election.node_log
    position = log.last()
    records = node.ledger.record_count
    assert log.drop_unsent(position) == []
    assert log.last() == position and node.ledger.record_count == records, "nothing was truncated"
    reply = await cluster.command(name, "GET", "k")
    assert reply.startswith(b"-ERR node halted: log safety check failed (truncate at"), reply


async def test_an_append_entries_conflict_below_the_commit_halts_the_follower(pcluster) -> None:  # noqa: F811
    """A leader's AppendEntries that would truncate a committed entry means divergent
    committed histories: the follower refuses it, truncates nothing and halts (fail-stop)."""
    cluster = await pcluster(write_mode="quorum")
    assert await leader_write(cluster, "node-a", "SET", "k", "v") == b"+OK"
    follower = cluster.nodes["node-b"]
    log = follower.election.node_log
    await _wait_until(lambda: log.commit == log.last() and log.applied == log.last(), 5, "node-b committed")
    committed, entries, records = log.commit, list(log.log.entries), follower.ledger.record_count
    term = follower.election.election_epoch
    request = replication_pb2.AppendEntriesRequest(
        term=term,
        leader_id="node-a",
        prev_term=log.log.before(committed)[0],
        prev_seq=log.log.before(committed)[1],
        entries=[entry_to_proto(Entry(term + 1, 1, Write(NOOP)))],  # replaces the committed entry
        commit_term=committed[0],
        commit_seq=committed[1],
    )
    reply = await follower.replica_servicer.AppendEntries(request, None)
    assert not reply.success
    assert log.commit == committed and list(log.log.entries) == entries, "nothing truncated"
    assert follower.ledger.record_count == records
    halted = await cluster.command("node-b", "GET", "k")
    assert halted.startswith(b"-ERR node halted: log safety check failed (AppendEntries conflict"), halted
