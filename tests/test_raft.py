"""Raft leader election (P4): the core's votes and terms, pre-vote, the durable
term and vote, and elections in in-process clusters."""

from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path

import pytest

from miniredis.election.raft_core import (
    CANDIDATE,
    FOLLOWER,
    LEADER,
    Heartbeat,
    HeartbeatReply,
    RaftCore,
    RaftTimings,
    VoteReply,
    VoteRequest,
)
from miniredis.election.raft_state import STATE_FILE, RaftStateStore
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    PRODUCTION_RAFT_TIMING,
    STEADY_LEADER_TIMEOUT_MS,
    LocalCluster,
    _wait_until,
    assert_one_primary_observed,
    cluster_factory,
    election_scale,
    setup_write,
)

VOTERS = ("a", "b", "c")


def core(node_id: str = "a", now: float = 0.0, **kwargs) -> RaftCore:
    kwargs.setdefault("rng", random.Random(1))
    return RaftCore(node_id, VOTERS, now=now, **kwargs)


def elect(leader: RaftCore, now: float = 10.0) -> None:
    """Run pre-vote and vote for *leader* with both other voters granting."""
    out = leader.campaign(now)
    assert {m.pre_vote for _, m in out} == {True}
    out = leader.on_vote_reply("b", VoteReply(leader.term, True, True), now)
    assert {m.pre_vote for _, m in out} == {False}
    leader.on_vote_reply("b", VoteReply(leader.term, True, False), now)
    assert leader.role == LEADER


# ── votes and terms ─────────────────────────────────────────────────────────


def test_one_vote_per_term_and_persisted_before_the_reply() -> None:
    saved: list[tuple[int, str | None]] = []
    voter = core("c", persist=lambda t, v: saved.append((t, v)))
    granted = voter.on_vote_request(VoteRequest(1, "a", 0, 0), now=5.0)
    assert granted == VoteReply(1, True)
    assert saved[-1] == (1, "a"), "the vote is stored before the reply is returned"
    voter.last_heard = None  # not sticky: test the vote rule alone
    assert not voter.on_vote_request(VoteRequest(1, "b", 0, 0), now=5.0).granted
    assert voter.on_vote_request(VoteRequest(1, "a", 0, 0), now=5.0).granted, "the same candidate again"


def test_lower_term_requests_are_refused_and_higher_terms_adopted() -> None:
    voter = core("c", term=5)
    voter.last_heard = None
    assert voter.on_vote_request(VoteRequest(4, "a", 0, 0), now=10.0) == VoteReply(5, False)
    assert voter.on_heartbeat(Heartbeat(4, "a"), now=10.0) == HeartbeatReply(5, False)
    assert voter.on_heartbeat(Heartbeat(7, "b"), now=10.0) == HeartbeatReply(7, True)
    assert (voter.term, voter.voted_for, voter.leader_id) == (7, None, "b")


def test_a_leader_steps_down_on_a_higher_term() -> None:
    leader = core("a")
    elect(leader)
    leader.on_heartbeat_reply("b", HeartbeatReply(leader.term + 3, False), sent_at=10.0, now=10.1)
    assert leader.role == FOLLOWER and leader.term == 4 and not leader.lease_valid(10.1)


def test_split_vote_retries_in_a_later_term() -> None:
    a = core("a")
    a.campaign(2.0)
    a.on_vote_reply("b", VoteReply(0, True, True), 2.0)
    assert a.role == CANDIDATE and a.term == 1
    a.on_vote_reply("b", VoteReply(1, False), 2.0)  # b voted for someone else
    assert a.role == CANDIDATE
    out = a.tick(a.election_deadline)
    assert out and all(m.pre_vote and m.term == 2 for _, m in out)


# ── pre-vote ────────────────────────────────────────────────────────────────


def test_pre_vote_changes_no_state_on_the_voter() -> None:
    saved: list[tuple[int, str | None]] = []
    voter = core("c", term=3, persist=lambda t, v: saved.append((t, v)))
    voter.last_heard = None
    reply = voter.on_vote_request(VoteRequest(4, "a", 0, 0, pre_vote=True), now=50.0)
    assert reply == VoteReply(3, True, True)
    assert (voter.term, voter.voted_for, saved) == (3, None, [])


def test_failed_pre_vote_never_increments_the_term() -> None:
    candidate = core("a", term=2)
    for round_ in range(5):
        now = 100.0 + round_ * 10
        candidate.campaign(now)
        candidate.on_vote_reply("b", VoteReply(2, False, True), now)
        candidate.on_vote_reply("c", VoteReply(2, False, True), now)
    assert candidate.term == 2 and candidate.role == FOLLOWER


def test_the_configured_primary_times_out_first() -> None:
    timings = RaftTimings(first_timeout_s=(0.3, 0.6))
    biased = RaftCore("a", VOTERS, now=0.0, timings=timings, rng=random.Random(7))
    plain = RaftCore("b", VOTERS, now=0.0, rng=random.Random(7))
    assert biased.election_deadline <= 0.6 < 1.5 <= plain.election_deadline
    first = biased.election_deadline
    biased.tick(first)
    assert 1.5 <= biased.election_deadline - first <= 3.0, "only the first timeout is biased"


def test_a_fast_restarted_leader_must_win_a_new_term() -> None:
    """The leader of term 1 restarts before its followers time out (CI, PR #24): it starts
    as a follower, sends no heartbeat, its early pre-vote is refused by the still-sticky
    followers without changing any term, and it leads again only by winning term 2."""
    timings = RaftTimings(first_timeout_s=(0.3, 0.6))
    a = core("a", timings=timings)
    elect(a, now=1.0)
    b, c = core("b", now=0.0), core("c", now=0.0)
    for follower in (b, c):
        follower.on_vote_request(VoteRequest(1, "a", 0, 0), now=1.0)  # the term-1 votes
        assert follower.on_heartbeat(a.heartbeat(), now=2.0).success  # last heartbeat at 2.0

    # a restarts at 2.1 from its persisted term and vote.
    a = core("a", now=2.1, timings=timings, term=1, voted_for="a")
    assert (a.role, a.leader_id, a.term) == (FOLLOWER, None, 1)
    assert not a.lease_valid(2.1)
    early = a.election_deadline
    assert early <= 2.1 + 0.6 < 2.0 + timings.election_timeout_s, "it times out while b, c are sticky"
    out = a.tick(early)
    assert out and all(m.pre_vote and m.term == 2 for _, m in out)
    for follower in (b, c):
        assert follower.on_vote_request(out[0][1], now=early) == VoteReply(1, False, True)
    for peer in ("b", "c"):
        a.on_vote_reply(peer, VoteReply(1, False, True), early)
    assert (a.role, a.term, b.term, c.term) == (FOLLOWER, 1, 1, 1), "no term changed"

    # After the stickiness (T_min from 2.0) a new pre-vote and vote for term 2 succeed.
    later = a.election_deadline
    assert later >= 2.0 + timings.election_timeout_s
    request = a.tick(later)[0][1]
    assert b.on_vote_request(request, now=later).granted
    vote = a.on_vote_reply("b", VoteReply(1, True, True), later)[0][1]
    assert (vote.pre_vote, vote.term) == (False, 2)
    a.on_vote_reply("b", b.on_vote_request(vote, now=later), later)
    assert (a.role, a.term) == (LEADER, 2)


def test_timings_reject_a_lease_too_close_to_the_election_timeout() -> None:
    with pytest.raises(ValueError):
        RaftTimings(heartbeat_s=0.3, election_timeout_s=1.5, drift_margin_s=0.5).check()
    with pytest.raises(ValueError):
        RaftTimings(drift_margin_s=0.0).check()


# ── durable term and vote ───────────────────────────────────────────────────


def test_state_store_round_trip(tmp_path: Path) -> None:
    store = RaftStateStore(tmp_path)
    assert store.load() == (0, None)
    store.save(9, "node-b")
    assert RaftStateStore(tmp_path).load() == (9, "node-b")
    assert json.loads((tmp_path / STATE_FILE).read_text()) == {"v": 1, "term": 9, "voted_for": "node-b"}
    assert not (tmp_path / (STATE_FILE + ".tmp")).exists()


def test_a_restarted_voter_does_not_vote_twice_in_a_term(tmp_path: Path) -> None:
    store = RaftStateStore(tmp_path)
    first = core("c", persist=store.save)
    assert first.on_vote_request(VoteRequest(4, "a", 0, 0), now=1.0).granted
    term, voted_for = store.load()
    restarted = core("c", now=100.0, term=term, voted_for=voted_for, persist=store.save)
    assert restarted.sticky(100.0), "a node that took part in a term starts sticky"
    assert not restarted.on_vote_request(VoteRequest(4, "b", 0, 0), now=102.0).granted
    assert restarted.on_vote_request(VoteRequest(5, "b", 0, 0), now=102.0).granted


# ── in-process clusters ─────────────────────────────────────────────────────


def _settled(cluster: LocalCluster) -> str | None:
    leaders = cluster.primaries()
    if len(leaders) != 1 or not all(cluster.follows(n, leaders[0]) for n in cluster.nodes if n != leaders[0]):
        return None
    if not cluster.nodes[leaders[0]].dispatcher.writes_enabled:
        return None  # the Raft log (P5): a new leader serves writes once its NOOP is applied
    return leaders[0]


async def wait_for_leader(cluster: LocalCluster, timeout: float = 15) -> str:
    """*timeout* is for the production timing, scaled by election_scale."""
    timeout *= election_scale(cluster)
    await _wait_until(lambda: _settled(cluster) is not None, timeout, "one leader followed by every node")
    return _settled(cluster)  # type: ignore[return-value]


@pytest.fixture
def raft_cluster(cluster_factory, tmp_path: Path):  # noqa: F811  # the fixture imported above
    def make(**kwargs) -> LocalCluster:
        kwargs.setdefault("data_dir", tmp_path)
        return cluster_factory(election_algo="raft", **kwargs)

    return make


async def test_a_raft_cluster_elects_one_leader_that_accepts_writes(raft_cluster) -> None:
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    assert await setup_write(cluster, leader, "SET", "k", "v") == b"+OK"
    for node in NODE_IDS:
        await _wait_until(lambda n=node: cluster.nodes[n].store.get(b"k") == b"v", 5, f"{node} has k")
    await assert_one_primary_observed(cluster, leader)
    term = cluster.nodes[leader].election.election_epoch
    assert term >= 1 and all(n.election.election_epoch == term for n in cluster.nodes.values())


async def test_term_and_vote_survive_a_restart(raft_cluster, tmp_path: Path) -> None:
    cluster = raft_cluster()
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    follower = next(n for n in NODE_IDS if n != leader)
    term = cluster.nodes[follower].election.election_epoch
    stored = json.loads((tmp_path / follower / STATE_FILE).read_text())
    assert stored["term"] == term
    await cluster.stop(follower)
    await cluster.start(follower)
    restarted = cluster.nodes[follower].election
    assert restarted.election_epoch >= term, "the term is read back, never reset to 0"
    await wait_for_leader(cluster)


async def test_a_leader_failure_elects_a_new_leader_in_a_higher_term(raft_cluster) -> None:
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    old = await wait_for_leader(cluster)
    term = cluster.nodes[old].election.election_epoch
    await cluster.stop(old)
    new = await wait_for_leader(cluster)
    assert new != old and cluster.nodes[new].election.election_epoch > term
    assert await setup_write(cluster, new, "SET", "k", "after") == b"+OK"
    await assert_one_primary_observed(cluster, new)


async def test_an_isolated_follower_does_not_inflate_the_term(raft_cluster) -> None:
    """Pre-vote: a follower cut off from the leader keeps campaigning, but no majority
    pre-votes for it (the others hear from the leader), so its term never moves and
    the leader is not disturbed when it comes back."""
    cluster = raft_cluster(raft_timing=PRODUCTION_RAFT_TIMING)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    lonely = next(n for n in NODE_IDS if n != leader)
    term = cluster.nodes[leader].election.election_epoch
    cluster.faults.block(leader, lonely, {"LeaderHeartbeat"})
    await asyncio.sleep(5)  # more than two of its election timeouts
    assert cluster.nodes[lonely].election.election_epoch == term
    cluster.faults.heal()
    await asyncio.sleep(1)
    assert _settled(cluster) == leader and cluster.nodes[leader].election.election_epoch == term


def test_a_halted_node_grants_no_vote_and_refuses_heartbeats() -> None:
    """Fail-stop: a halted node behaves as crashed for Raft. It cannot reliably persist a
    vote, so it grants none (nor a pre-vote) and adopts no newer term; it does not ack a
    leader's heartbeat (whose acks count toward the lease). Nothing is persisted."""
    saved: list[tuple[int, str | None]] = []
    node = core("b", persist=lambda term, voted_for: saved.append((term, voted_for)))
    node.halt(1.0, "ledger failed: fsync failed")
    for pre_vote in (True, False):
        reply = node.on_vote_request(VoteRequest(5, "a", 9, 9, pre_vote=pre_vote), 2.0)
        assert not reply.granted, f"pre_vote={pre_vote}"
    assert not node.on_heartbeat(Heartbeat(5, "a"), 2.0).success
    assert (node.term, node.voted_for, node.leader_id, saved) == (0, None, None, [])
    assert node.campaign(50.0) == [], "and it never campaigns"
