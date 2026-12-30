"""P4 (c): the leader lease and leader stickiness.

The numbers (``RaftTimings``): heartbeat H = 150 ms, election timeout T_min = 1.5 s
(each timeout drawn from [T_min, 2 T_min]), drift margin 500 ms, lease L = T_min -
margin = 1 s. A leader's lease ends L after the send time of the latest round a
majority acknowledged; a node that acknowledged it votes for no one for T_min.
So a leader cut off from the others stops accepting writes before any of them
can be elected.
"""

from __future__ import annotations

import asyncio
import math
import random
import time
from dataclasses import replace

import pytest

from miniredis.config import ConfigError
from miniredis.election.factory import raft_timings
from miniredis.election.raft_core import (
    FOLLOWER,
    LEADER,
    Heartbeat,
    HeartbeatReply,
    RaftCore,
    VoteReply,
    VoteRequest,
)
from tests.test_config import load as load_config
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    NOT_PRIMARY,
    PRODUCTION_RAFT_TIMING,
    _bootstrap,
    _wait_until,
    assert_one_primary_observed,
    cluster_factory,
    leader_write,
    steer_election,
)
from tests.test_raft import core, elect, raft_cluster, wait_for_leader  # noqa: F401, F811

# ── the lease ───────────────────────────────────────────────────────────────


def test_the_lease_runs_from_the_send_time_of_the_latest_majority_round() -> None:
    leader = core("a")
    elect(leader, now=10.0)  # the vote round was sent at 10.0
    assert leader.lease_deadline == pytest.approx(11.0)
    leader.on_heartbeat_reply("b", HeartbeatReply(leader.term, True), sent_at=10.5, now=10.9)
    assert leader.lease_deadline == pytest.approx(11.5), "the send time counts, not the reply time"
    leader.on_heartbeat_reply("c", HeartbeatReply(leader.term, True), sent_at=10.2, now=11.0)
    assert leader.lease_deadline == pytest.approx(11.5), "a late reply to an older round never shortens it"
    leader.on_heartbeat_reply("b", HeartbeatReply(leader.term, False), sent_at=11.0, now=11.1)
    assert leader.lease_deadline == pytest.approx(11.5), "a refusal renews nothing"
    assert leader.tick(11.49) == [] and leader.lease_valid(11.49)
    leader.tick(11.5)
    assert leader.role == FOLLOWER and leader.reason == "leader lease expired"
    assert not leader.lease_valid(11.5)


def test_with_five_voters_the_lease_needs_two_other_acknowledgements() -> None:
    leader = RaftCore("a", "abcde", now=0.0, rng=random.Random(1))
    leader.campaign(10.0)
    for peer in "bc":
        leader.on_vote_reply(peer, VoteReply(0, True, True), 10.0)  # the voter's own term
    for peer in "bc":
        leader.on_vote_reply(peer, VoteReply(1, True, False), 10.0)
    assert leader.role == LEADER
    leader.on_heartbeat_reply("d", HeartbeatReply(1, True), sent_at=10.6, now=10.7)
    assert leader.lease_deadline == pytest.approx(11.0), "one other ack is not a majority of five"
    leader.on_heartbeat_reply("e", HeartbeatReply(1, True), sent_at=10.4, now=10.8)
    assert leader.lease_deadline == pytest.approx(11.4), "the older of the two most recent acks"


def test_a_lone_voter_holds_the_lease_while_alone() -> None:
    leader = RaftCore("a", "a", now=0.0, rng=random.Random(1))
    leader.campaign(1.0)
    leader.tick(1.0)
    assert leader.role == LEADER and leader.lease_valid(1e9)
    leader.set_voters("ab")
    leader.lease_deadline = 5.0  # what a membership change leaves: a finite lease to renew
    leader.tick(5.0)
    assert leader.role == FOLLOWER


@pytest.mark.parametrize(
    ("heartbeat", "timeout", "margin"),
    [(250, 1500, 500), (150, 1500, 0), (150, 1500, 1500)],
)
def test_unsafe_lease_numbers_are_a_config_error(heartbeat: int, timeout: int, margin: int) -> None:
    env = {
        "MINIREDIS_RAFT_HEARTBEAT_MS": str(heartbeat),
        "MINIREDIS_RAFT_ELECTION_TIMEOUT_MS": str(timeout),
        "MINIREDIS_RAFT_DRIFT_MARGIN_MS": str(margin),
    }
    with pytest.raises(ConfigError, match="raft timings"):
        load_config(env=env)


@pytest.mark.parametrize(
    ("t_min", "first", "expected"),
    [(1500, None, (0.3, 0.6)), (4000, None, (0.8, 1.6)), (4000, 300, (0.3, 0.6)), (1500, 50, (0.05, 0.1))],
)
def test_the_primary_first_timeout_is_a_fraction_of_t_min_unless_set(t_min, first, expected) -> None:
    """Only the --role primary node is biased; an explicit first timeout x is drawn from
    [x, 2x] whatever T_min is (in-process test clusters keep it short with a longer T_min)."""
    env = {"MINIREDIS_RAFT_ELECTION_TIMEOUT_MS": str(t_min)}
    if first is not None:
        env["MINIREDIS_RAFT_FIRST_ELECTION_TIMEOUT_MS"] = str(first)
    primary = raft_timings(replace(load_config(env=env), role="primary"))
    assert primary.first_timeout_s == pytest.approx(expected)
    assert raft_timings(replace(load_config(env=env), role="replica")).first_timeout_s is None
    with pytest.raises(ConfigError, match="first election timeout must be positive"):
        load_config(env={**env, "MINIREDIS_RAFT_FIRST_ELECTION_TIMEOUT_MS": "0"})


# ── stickiness ──────────────────────────────────────────────────────────────


def test_a_follower_that_heard_the_leader_ignores_votes_for_t_min() -> None:
    voter = core("b")
    assert voter.on_heartbeat(Heartbeat(1, "a"), now=10.0).success
    for request in (VoteRequest(2, "c", 0, 0, pre_vote=True), VoteRequest(2, "c", 0, 0)):
        assert not voter.on_vote_request(request, now=11.4).granted
    assert voter.term == 1 and voter.voted_for is None, "a refused request does not move the term"
    assert voter.on_vote_request(VoteRequest(2, "c", 0, 0, pre_vote=True), now=11.5).granted
    assert voter.on_vote_request(VoteRequest(2, "c", 0, 0), now=11.5).granted
    assert (voter.term, voter.voted_for) == (2, "c")


def test_granting_a_vote_makes_the_voter_sticky() -> None:
    voter = core("b")
    assert voter.on_vote_request(VoteRequest(1, "a", 0, 0), now=10.0).granted
    assert not voter.on_vote_request(VoteRequest(2, "c", 0, 0), now=11.0).granted
    assert voter.term == 1


def test_a_leader_ignores_vote_requests_even_from_a_higher_term() -> None:
    leader = core("a")
    elect(leader, now=10.0)
    for request in (VoteRequest(9, "b", 5, 5, pre_vote=True), VoteRequest(9, "b", 5, 5)):
        assert not leader.on_vote_request(request, now=100.0).granted
    assert leader.role == LEADER and leader.term == 1


# ── the lease beats the election ────────────────────────────────────────────


def _deliver(sender: RaftCore, messages: list, nodes: dict[str, RaftCore], now: float) -> None:
    """Instant delivery among *nodes*; messages to anyone else are lost."""
    queue = [(sender, peer, message) for peer, message in messages]
    while queue:
        source, peer, message = queue.pop(0)
        target = nodes.get(peer)
        if target is None:
            continue
        if isinstance(message, VoteRequest):
            reply = target.on_vote_request(message, now)
            queue += [(source, p, m) for p, m in source.on_vote_reply(peer, reply, now)]
        elif isinstance(message, Heartbeat):
            ack = target.on_heartbeat(message, now)
            source.on_heartbeat_reply(peer, ack, sent_at=now, now=now)


@pytest.mark.parametrize("seed", range(40))
def test_a_cut_off_leader_loses_its_lease_before_anyone_else_can_win(seed: int) -> None:
    rng = random.Random(seed)
    cores = {n: core(n, rng=random.Random(rng.random())) for n in "abc"}
    a = cores["a"]
    _deliver(a, a.campaign(1.0), cores, 1.0)
    assert a.role == LEADER
    last_round = 1.0 + rng.uniform(0, 2)  # the last heartbeat round that got through
    for peer in "bc":
        _deliver(a, [(peer, a.heartbeat())], cores, last_round)
    others = {n: c for n, c in cores.items() if n != "a"}  # a is cut off from here on
    lease_end = winner_at = math.inf
    now = last_round
    while now < last_round + 10 and winner_at == math.inf:
        now = round(now + 0.005, 6)
        a.tick(now)
        if a.role != LEADER and lease_end == math.inf:
            lease_end = now
        for node in others.values():
            _deliver(node, node.tick(now), others, now)
        if any(c.role == LEADER for c in others.values()):
            winner_at = now
    assert lease_end == pytest.approx(last_round + 1.0, abs=0.006)
    assert winner_at - lease_end >= 0.5 - 0.006, "the drift margin separates the two"


# ── in-process clusters ─────────────────────────────────────────────────────


async def test_a_partitioned_leader_stops_writing_before_another_node_is_elected(
    raft_cluster,  # noqa: F811
) -> None:
    cluster = raft_cluster(raft_timing=PRODUCTION_RAFT_TIMING)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    old = cluster.nodes[leader]
    assert await cluster.command(leader, "SET", "k", "before") == b"+OK"
    cluster.faults.isolate(leader)
    loop_time = old.election._loop_time
    cut_at = loop_time()
    closed_at = elected_at = None
    while elected_at is None and loop_time() - cut_at < 15:
        if closed_at is None and not old.write_gate.can_serve_writes:
            closed_at = loop_time()
        if any(cluster.nodes[n].election.role == "primary" for n in NODE_IDS if n != leader):
            elected_at = loop_time()
        await asyncio.sleep(0.005)
    assert closed_at is not None and elected_at is not None
    assert closed_at < elected_at, (
        f"gate closed {closed_at - cut_at:.3f}s, new leader {elected_at - cut_at:.3f}s"
    )
    assert closed_at - cut_at <= 1.0 + 0.2, "within L of the last acknowledged round"
    assert await cluster.command(leader, "SET", "k", "after") != b"+OK"


async def test_a_stalled_leader_refuses_the_first_command_after_its_lease_ran_out(
    raft_cluster,  # noqa: F811
) -> None:
    """An event-loop stall (a long fsync, a GC pause): no write after the lease, even
    one handled before the ticker or any heartbeat reply gets to run. The gate's lease
    check steps the leader down synchronously, so it answers as any non-leader."""
    cluster = raft_cluster(raft_timing=PRODUCTION_RAFT_TIMING)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    node = cluster.nodes[leader]
    assert node.write_gate.can_serve_writes
    time.sleep(1.2)  # noqa: ASYNC251  # blocks the event loop past L = 1 s, on purpose
    assert not node.write_gate.can_serve_writes, "checked against the clock, not a timer"
    assert node.election.role == "replica" and not node.dispatcher.writes_enabled, "stepped down by the check"
    assert node.election.core.reason == "leader lease expired"
    assert node.write_gate.reason == "node is not primary"
    node.election.read_guard()  # what the dispatcher runs before any command: a no-op now
    assert await cluster.command(leader, "SET", "k", "v") == b"-TRYAGAIN no leader elected yet"


async def test_an_asymmetric_cut_does_not_depose_a_leader_the_majority_still_hears(
    raft_cluster,  # noqa: F811
) -> None:
    """Only the a<->c link fails. node-b still hears node-a, so it is sticky and refuses
    node-c's pre-vote: node-a stays the only leader and no term moves. (Bully elects
    node-c here: test_asymmetric_partition_fences_stale_primary.)"""
    cluster = raft_cluster(write_mode="quorum", raft_timing=PRODUCTION_RAFT_TIMING)
    await cluster.start(*NODE_IDS)
    await steer_election(cluster, "node-a")
    term = cluster.nodes["node-a"].election.election_epoch
    cluster.faults.cut("node-a", "node-c")
    await asyncio.sleep(3.5)  # a negative check: past 2 T_min, node-c has campaigned
    assert cluster.primaries() == ["node-a"]
    assert {cluster.nodes[n].election.election_epoch for n in NODE_IDS} == {term}, "no term moved"
    assert await leader_write(cluster, "node-a", "SET", "k", "v", followers=["node-b"]) == b"+OK", (
        "quorum via node-b"
    )
    await assert_one_primary_observed(cluster)


async def test_a_write_that_finds_the_lease_expired_steps_the_leader_down_at_once(cluster_factory) -> None:  # noqa: F811
    """A write already past the per-command guard waits for the commit lock while the
    leader's lease ends, before its next tick. The write gate's lease check steps it down
    synchronously: the write is refused as by any node that knows no leader (P6:
    "-TRYAGAIN no leader elected yet", never "minority partition") with nothing applied,
    and leader_write recovers by re-steering."""
    cluster = cluster_factory(raft_timing=PRODUCTION_RAFT_TIMING)
    await _bootstrap(cluster)
    node_a = cluster.nodes["node-a"]
    election, write_path = node_a.election, node_a.dispatcher.write_path
    applied_before = node_a.progress.snapshot().last_applied_sequence

    election._ticker.cancel()  # no tick until the write has been answered
    await asyncio.gather(election._ticker, return_exceptions=True)
    for peer in ("node-b", "node-c"):
        cluster.faults.block("node-a", peer, {"LeaderHeartbeat"})  # no ack renews the lease
    await write_path.lock.acquire()
    try:
        pending = asyncio.create_task(cluster.command("node-a", "SET", "k", "v"))
        await _wait_until(
            lambda: bool(getattr(write_path.lock, "_waiters", None)), 5, "SET waits for the lock"
        )
        election.core.lease_deadline = -math.inf  # the lease ends now; no tick has run
        assert election.role == "primary" and node_a.dispatcher.writes_enabled
    finally:
        write_path.lock.release()
    assert await pending == b"-TRYAGAIN no leader elected yet"
    assert election.role == "replica" and not node_a.dispatcher.writes_enabled, "stepped down at once"
    assert election.core.reason == "leader lease expired"
    assert node_a.progress.snapshot().last_applied_sequence == applied_before, "nothing applied"
    assert node_a.store.get(b"k") is None, "nothing applied"
    # P6: a deposed node with no leader known serves no read from its own state.
    assert await cluster.command("node-a", "GET", "k") == b"-TRYAGAIN no leader elected yet"

    election._ticker = asyncio.create_task(election._tick_loop())
    cluster.faults.heal()
    assert await leader_write(cluster, "node-a", "SET", "k", "v") == b"+OK"
    assert [entry[0] for entry in cluster._resteers["log"]] == ["node-a"]
    await assert_one_primary_observed(cluster)
