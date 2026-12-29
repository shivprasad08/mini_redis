"""Raft log replication end to end (P5): in-process clusters in quorum mode, where the
leader replicates through its log (AppendEntries) instead of ReplicateWrite."""

from __future__ import annotations

import json
from pathlib import Path

from miniredis.ledger_log import NOOP
from miniredis.replication.log_replicator import LogReplicator
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    _wait_until,
    cluster_factory,
)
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
