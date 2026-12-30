"""P4 (b): the voting rule, the replica history checks and the term rule.

* A voter refuses a candidate whose last applied write is older than its own.
* A new leader's first write names the log position its term continues; a replica
  elsewhere refuses it and re-syncs.
* A replica never adopts state behind its last applied write, except from the leader
  it accepted for its current term when that term is newer than its last write.
* The term rule: every replica-side request carries the sender's term; a lower one is
  refused, a higher one adopted and persisted, and a leader that sees it steps down.
"""

from __future__ import annotations

import json
import random
from pathlib import Path

from miniredis.election.raft_core import RaftCore, VoteRequest
from miniredis.election.raft_state import STATE_FILE
from miniredis.replication.adoption import Leadership, adoption_refusal
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2
from miniredis.replication.replica_servicer import ReplicaServicer
from miniredis.storage import Store
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    _Ctx,
    _wait_until,
    cluster_factory,
    setup_write,
)
from tests.test_raft import raft_cluster, wait_for_leader  # noqa: F401, F811

# ── the voting rule ─────────────────────────────────────────────────────────


def test_a_voter_refuses_a_candidate_with_an_older_last_write() -> None:
    voter = RaftCore("c", ("a", "b", "c"), now=0.0, rng=random.Random(1), log_position=lambda: (3, 7))
    for epoch, sequence in ((3, 6), (2, 99), (0, 0)):
        assert not voter.on_vote_request(VoteRequest(4, "b", epoch, sequence), now=1.0).granted
        assert not voter.on_vote_request(VoteRequest(4, "b", epoch, sequence, pre_vote=True), now=1.0).granted
    assert voter.on_vote_request(VoteRequest(4, "b", 3, 7), now=1.0).granted, "as up to date"
    voter.voted_for, voter.last_heard = None, None
    assert voter.on_vote_request(VoteRequest(5, "a", 4, 1), now=1.0).granted, "a newer last term wins"


def test_the_log_position_ignores_a_term_learned_without_a_write() -> None:
    progress = ReplicationProgress("b")
    progress.record_applied(3, 1, "SET", "k", b"v")
    progress.update_role_and_epoch("replica", 9)  # a coordinator / heartbeat of term 9
    assert progress.log_position() == (3, 1)
    progress.restore_from_snapshot(9, 0, "d", log_position=(3, 4))
    assert progress.log_position() == (3, 4)


# ── a new term's first write ────────────────────────────────────────────────


def _replica(log: list[tuple[int, int]]) -> tuple[ReplicaServicer, ReplicationProgress, Store]:
    store, progress = Store(), ReplicationProgress("b")
    servicer = ReplicaServicer(store, node_id="b", progress=progress)
    for epoch, sequence in log:
        progress.record_applied(epoch, sequence, "SET", "k", b"old")
    servicer.reset_state(*(log[-1] if log else (0, 0)))
    return servicer, progress, store


def _first_write(term: int, prev: tuple[int, int]) -> replication_pb2.WriteOp:
    return replication_pb2.WriteOp(
        op_type="SET",
        key="k",
        value=b"new",
        sequence=1,
        epoch=term,
        history_check=True,
        prev_epoch=prev[0],
        prev_sequence=prev[1],
    )


async def test_a_first_write_that_does_not_continue_this_history_is_refused() -> None:
    servicer, progress, store = _replica([(2, 1), (2, 2), (2, 3)])
    ack = await servicer.ReplicateWrite(_first_write(4, prev=(2, 2)), _Ctx())
    assert not ack.success and store.get(b"k") is None
    assert progress.snapshot().history_mismatch, "the reconciler re-syncs on this flag"
    assert progress.log_position() == (2, 3)


async def test_a_first_write_that_continues_this_history_is_applied() -> None:
    servicer, progress, store = _replica([(2, 1), (2, 2)])
    ack = await servicer.ReplicateWrite(_first_write(4, prev=(2, 2)), _Ctx())
    assert ack.success and store.get(b"k") == b"new"
    assert progress.log_position() == (4, 1)


async def test_a_snapshot_of_the_new_leader_counts_as_its_history() -> None:
    servicer, progress, store = _replica([])
    progress.restore_from_snapshot(4, 0, "digest", log_position=(4, 0))  # e.g. replayed checkpoint
    servicer.reset_state(3, 9)  # still on the old term's counter
    assert (await servicer.ReplicateWrite(_first_write(4, prev=(2, 2)), _Ctx())).success


# ── the term rule (addition A) ──────────────────────────────────────────────


async def test_a_deposed_leaders_write_is_refused_by_a_replica_that_saw_the_newer_term() -> None:
    store, progress = Store(), ReplicationProgress("b")
    servicer = ReplicaServicer(store, node_id="b", progress=progress, term_provider=lambda: 6)
    ack = await servicer.ReplicateWrite(
        replication_pb2.WriteOp(op_type="SET", key="k", value=b"stale", sequence=1, epoch=5), _Ctx()
    )
    assert not ack.success and ack.epoch == 6, "the refusal tells the deposed leader the term"
    assert store.get(b"k") is None


async def test_sync_and_merkle_requests_with_a_higher_term_are_adopted() -> None:
    seen: list[int] = []
    servicer = ReplicaServicer(
        Store(),
        node_id="a",
        progress=ReplicationProgress("a"),
        term_provider=lambda: 3,
        on_newer_epoch=seen.append,
    )
    response = await servicer.SyncSnapshot(replication_pb2.SyncSnapshotRequest(term=7), _Ctx())
    await servicer.MerkleBegin(replication_pb2.MerkleBeginRequest(term=8), _Ctx())
    await servicer.SyncSnapshot(replication_pb2.SyncSnapshotRequest(term=2), _Ctx())
    assert seen == [7, 8] and response.term == 3


def test_adoption_refuses_older_terms_and_adopts_newer_ones() -> None:
    observed: list[int] = []
    leadership = Leadership(term=lambda: 5, leader=lambda: "c", observe_term=observed.append)
    progress = ReplicationProgress("b")
    assert "older" in (adoption_refusal(leadership, progress, "c", 4, (4, 9)) or "")
    assert "newer" in (adoption_refusal(leadership, progress, "c", 6, (6, 0)) or "")
    assert observed == [6]
    assert adoption_refusal(leadership, progress, "c", 5, (4, 9)) is None


# ── gap 2: never back past an applied write, but for the accepted leader of a newer term ──


def test_a_stale_snapshot_of_the_same_term_is_refused() -> None:
    progress = ReplicationProgress("b")
    for sequence in range(1, 6):
        progress.record_applied(5, sequence, "SET", "k", b"v")
    leadership = Leadership(term=lambda: 5, leader=lambda: "c", observe_term=lambda t: None)
    assert "behind" in (adoption_refusal(leadership, progress, "c", 5, (5, 3)) or "")
    assert adoption_refusal(leadership, progress, "c", 5, (5, 5)) is None


def test_only_the_accepted_leader_of_a_newer_term_may_move_a_replica_back() -> None:
    progress = ReplicationProgress("b")
    for sequence in range(1, 6):
        progress.record_applied(4, sequence, "SET", "k", b"v")  # (4, 4) and (4, 5) never committed
    accepted = Leadership(term=lambda: 5, leader=lambda: "c", observe_term=lambda t: None)
    assert adoption_refusal(accepted, progress, "c", 5, (4, 3)) is None, "Raft drops uncommitted writes"
    assert "behind" in (adoption_refusal(accepted, progress, "a", 5, (4, 3)) or ""), "not the accepted leader"
    no_leader = Leadership(term=lambda: 5, leader=lambda: "", observe_term=lambda t: None)
    assert "behind" in (adoption_refusal(no_leader, progress, "c", 5, (4, 3)) or "")
    same_term = Leadership(term=lambda: 4, leader=lambda: "c", observe_term=lambda t: None)
    assert "behind" in (adoption_refusal(same_term, progress, "c", 4, (4, 3)) or "")


# ── in-process clusters ─────────────────────────────────────────────────────


async def test_a_leader_that_sees_a_higher_term_steps_down_and_persists_it(
    raft_cluster,  # noqa: F811
    tmp_path: Path,
) -> None:
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    node = cluster.nodes[leader]
    term = node.election.election_epoch
    node.election.observe_higher_epoch(term + 5)
    assert node.election.role == "replica" and not node.write_gate.can_serve_writes, "fenced at once"
    assert json.loads((tmp_path / leader / STATE_FILE).read_text())["term"] == term + 5
    assert await cluster.command(leader, "SET", "k", "v") == b"-TRYAGAIN no leader elected yet"
    await wait_for_leader(cluster)


async def test_a_replica_on_a_newer_term_makes_the_deposed_leader_step_down(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    replica = next(n for n in NODE_IDS if n != leader)
    term = cluster.nodes[leader].election.election_epoch
    cluster.nodes[replica].election.observe_higher_epoch(term + 1)
    await cluster.command(leader, "SET", "k", "from-the-old-term")
    await _wait_until(
        lambda: cluster.nodes[leader].election.role == "replica", 5, "the old leader steps down"
    )
    assert cluster.nodes[replica].store.get(b"k") is None, "the replica refused the deposed leader's write"
    assert cluster.nodes[leader].election.election_epoch >= term + 1


async def test_a_quorum_acknowledged_write_survives_the_leaders_failure(raft_cluster) -> None:  # noqa: F811
    """The voting rule end to end: the replica that missed the write cannot win."""
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    behind, ahead = (n for n in NODE_IDS if n != leader)
    assert await setup_write(cluster, leader, "SET", "k", "old") == b"+OK"
    await _wait_until(lambda: cluster.nodes[behind].store.get(b"k") == b"old", 5, "old everywhere")
    cluster.faults.block(leader, behind, {"ReplicateWrite", "AppendEntries"})
    assert await cluster.command(leader, "SET", "k", "new") == b"+OK"  # leader + ahead
    await cluster.stop(leader)
    await cluster.nodes[behind].election.start_election()  # it tries first; ahead refuses it
    new_leader = await wait_for_leader(cluster)
    assert new_leader == ahead
    await _wait_until(lambda: cluster.nodes[behind].store.get(b"k") == b"new", 10, "behind catches up")
    assert [await cluster.command(n, "GET", "k") for n in (behind, ahead)] == [b"new", b"new"]


async def test_a_replica_of_a_healthy_cluster_redirects_writes_to_the_leader(raft_cluster) -> None:  # noqa: F811
    """Not "minority partition": a replica's gate is closed only because it is a replica,
    and it names the leader (P6 redirect)."""
    cluster = raft_cluster()
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    for node in NODE_IDS:
        if node != leader:
            redirect = f"-LEADER {leader} 127.0.0.1:{cluster.tcp[leader]}".encode()
            assert await cluster.command(node, "SET", "k", "v") == redirect
