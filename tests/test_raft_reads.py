"""P6 milestone A: linearizable reads on a Raft node that replicates through its log.

The leader serves a read from its lease (fast path) or through ReadIndex (a heartbeat
round a majority acknowledged after the read arrived); a follower asks the leader for
a read index. Neither serves before applying up to the read index, and a leader never
serves before its term's NOOP is applied. READMODE STALE <max_ms> opts a connection
into local reads with a staleness bound.
"""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace
from typing import Any

import pytest

from miniredis.election import raft_reads
from miniredis.election.raft_core import FOLLOWER, LEADER, HeartbeatReply, RaftCore
from miniredis.election.raft_reads import RaftReads
from miniredis.redirect import NO_LEADER
from miniredis.replication.node_log import NodeLog
from miniredis.storage import Store
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    STEADY_LEADER_TIMEOUT_MS,
    LocalCluster,
    _wait_until,
    cluster_factory,
    setup_write,
)
from tests.test_raft import VOTERS, core, elect, raft_cluster, wait_for_leader  # noqa: F401, F811

NOOP_REFUSAL = "TRYAGAIN read not confirmed (this term's first entry is not applied yet)"

# ── RaftCore.confirmed_since ─────────────────────────────────────────────────


def test_confirmed_since_needs_a_majority_of_acks_to_rounds_sent_at_or_after_the_time() -> None:
    leader = core("a")
    elect(leader, now=10.0)
    assert not leader.confirmed_since(10.0), "no round acknowledged yet in this term"
    leader.on_heartbeat_reply("b", HeartbeatReply(leader.term, True), sent_at=10.2, now=10.3)
    assert leader.confirmed_since(10.2), "the leader and b are a majority of three"
    assert not leader.confirmed_since(10.21), "a round sent before the read cannot confirm it"
    leader.on_heartbeat_reply("c", HeartbeatReply(leader.term, False), sent_at=10.5, now=10.6)
    assert not leader.confirmed_since(10.5), "a refusal confirms nothing"


def test_confirmed_since_is_false_on_a_follower_and_true_for_a_lone_voter() -> None:
    follower = core("b")
    assert follower.role == FOLLOWER and not follower.confirmed_since(0.0)
    alone = RaftCore("a", "a", now=0.0)
    alone.campaign(1.0)
    alone.tick(1.0)
    assert alone.role == LEADER and alone.confirmed_since(1e9), "a majority of one is the leader"
    assert set(VOTERS) == {"a", "b", "c"}


# ── NodeLog.heard / caught_up_at (stale reads) ──────────────────────────────


def test_caught_up_at_is_the_time_of_the_latest_leader_commit_this_node_had_applied() -> None:
    log = NodeLog(Store())
    assert log.caught_up_at is None
    log.heard((0, 0), 5.0)
    assert log.caught_up_at == 5.0, "nothing committed, nothing to apply: caught up"
    log.heard((1, 3), 6.0)
    assert log.caught_up_at == 5.0, "the leader committed past what this node applied"
    log.heard((0, 0), 7.0)
    assert log.caught_up_at == 7.0


# ── the read barrier, with fakes ────────────────────────────────────────────


class _Core:
    def __init__(self) -> None:
        self.role = LEADER
        self.term = 2
        self.leader_id: str | None = "a"
        self.voters = ("a", "b", "c")
        self.timings = SimpleNamespace(heartbeat_s=0.15)
        self.lease_deadline = time.monotonic() + 60
        self.acks: dict[str, float] = {}

    def confirmed_since(self, since: float) -> bool:
        return self.role == LEADER and sum(1 for t in self.acks.values() if t >= since) >= 1

    def lease_valid(self, now: float) -> bool:
        return self.role == LEADER and now < self.lease_deadline

    def on_heartbeat_reply(self, peer: str, answer: Any, sent_at: float, now: float) -> None:
        if answer.success:
            self.acks[peer] = max(self.acks.get(peer, float("-inf")), sent_at)


def _fakes(writes_enabled: bool = True) -> tuple[Any, Any]:
    election = SimpleNamespace(
        core=_Core(),
        role="primary",
        node_id="a",
        dispatcher=SimpleNamespace(writes_enabled=writes_enabled),
        _loop_time=time.monotonic,
        _peers={"b": None, "c": None},
        _stubs={"b": object(), "c": object()},
        _tasks=set(),
        _allowed=lambda rpc, peer: True,
        _tcp_address="127.0.0.1:1",
        _lamport_clock=None,
        _spawn_apply=lambda: None,
    )
    log = SimpleNamespace(applied=(2, 1), commit=(2, 1), after_apply=None, caught_up_at=None)
    return election, log


@pytest.fixture
def heartbeats(monkeypatch) -> list[str]:
    """Replace the ReadIndex rounds' heartbeat RPC: each one is acknowledged after 50 ms."""
    sent: list[str] = []

    async def fake(stub, term, *args) -> HeartbeatReply:
        sent.append(term)
        await asyncio.sleep(0.05)
        return HeartbeatReply(term, True)

    monkeypatch.setattr(raft_reads, "send_heartbeat", fake)
    return sent


async def test_a_leader_never_serves_before_its_terms_noop_is_applied(heartbeats) -> None:
    election, log = _fakes(writes_enabled=False)
    reads = RaftReads(election, log, consistency="lease", timeout_s=0.2)
    assert await reads.barrier() == NOOP_REFUSAL, "not even from a valid lease"
    assert heartbeats == [] and reads.served == {"lease": 0, "read_index": 0, "follower": 0, "stale": 0}

    reads.timeout_s = 2.0
    pending = asyncio.create_task(reads.barrier())
    await asyncio.sleep(0.1)
    assert not pending.done(), "still waiting for the NOOP"
    election.dispatcher.writes_enabled = True  # the NOOP applied (caught_up opens the write gate)
    log.after_apply()
    assert await pending is None
    assert reads.served["read_index"] == 1 and reads.served["lease"] == 0


async def test_the_lease_serves_at_once_only_with_a_heartbeat_left_and_everything_applied(heartbeats) -> None:
    election, log = _fakes()
    reads = RaftReads(election, log, consistency="lease")
    assert await reads.barrier() is None and reads.served["lease"] == 1 and heartbeats == []

    election.core.lease_deadline = time.monotonic() + 0.1  # less than one heartbeat interval left
    assert await reads.barrier() is None
    assert reads.served["read_index"] == 1 and len(heartbeats) == 2, "one round to b and c"

    election.core.lease_deadline = time.monotonic() + 60
    log.commit = (2, 2)  # committed, not applied yet
    pending = asyncio.create_task(reads.barrier())
    await asyncio.sleep(0.2)
    assert not pending.done(), "never served before applied >= read index"
    log.applied = (2, 2)
    log.after_apply()
    assert await pending is None and reads.served == {"lease": 1, "read_index": 2, "follower": 0, "stale": 0}


async def test_readindex_mode_never_reads_from_the_lease(heartbeats) -> None:
    election, log = _fakes()
    reads = RaftReads(election, log, consistency="readindex")
    assert await reads.barrier() is None
    assert reads.served["lease"] == 0 and reads.served["read_index"] == 1 and heartbeats


async def test_a_deposed_leader_refuses_in_readindex_mode_even_with_its_lease(
    heartbeats, monkeypatch
) -> None:
    async def unanswered(stub, term, *args) -> None:
        await asyncio.sleep(0.05)
        return None  # every peer stopped answering (or answers with a higher term)

    monkeypatch.setattr(raft_reads, "send_heartbeat", unanswered)
    election, log = _fakes()
    reads = RaftReads(election, log, consistency="readindex", timeout_s=0.3)
    assert election.core.lease_valid(time.monotonic())
    assert await reads.barrier() == "TRYAGAIN read not confirmed (no majority answered in time)"
    assert reads.served["read_index"] == 0


async def test_reads_waiting_together_share_heartbeat_rounds(heartbeats) -> None:
    election, log = _fakes()
    reads = RaftReads(election, log, consistency="readindex")
    results = await asyncio.gather(*(reads.barrier() for _ in range(20)))
    assert results == [None] * 20 and reads.served["read_index"] == 20
    assert len(heartbeats) <= 4, f"at most two rounds of two heartbeats, sent {len(heartbeats)}"


async def test_the_leader_answers_a_read_index_request_from_its_lease_without_a_round(heartbeats) -> None:
    election, log = _fakes()
    election.observe_higher_epoch = lambda term: None
    election.current_primary_id, election.current_primary_address = "a", "127.0.0.1:1"
    reads = RaftReads(election, log)
    log.commit = (2, 5)  # not applied on the leader: the follower waits for its own apply
    request = SimpleNamespace(term=2)
    reply = await reads.on_read_index(request)
    assert reply.ok and (reply.commit_term, reply.commit_seq) == (2, 5) and heartbeats == []

    reads.consistency = "readindex"
    reply = await reads.on_read_index(request)
    assert reply.ok and (reply.commit_term, reply.commit_seq) == (2, 5) and len(heartbeats) == 2

    election.core.role = FOLLOWER
    reply = await reads.on_read_index(request)
    assert not reply.ok and reply.error == "not the leader" and reply.leader_id == "a"


async def test_a_follower_without_a_leader_refuses() -> None:
    election, log = _fakes()
    election.core.role, election.core.leader_id = FOLLOWER, None
    reads = RaftReads(election, log)
    assert await reads.barrier() == NO_LEADER


def test_an_unknown_read_consistency_is_rejected() -> None:
    election, log = _fakes()
    with pytest.raises(ValueError, match="read_consistency"):
        RaftReads(election, log, consistency="eventual")


# ── a cluster (quorum mode) ─────────────────────────────────────────────────
#
# These tests assert on one leader's reads: they run with the 4.5 s lease of
# STEADY_LEADER_TIMEOUT_MS, and put their data in place with setup_write (a client
# session), so a write whose outcome is unknown after a lease step-down under load is
# retried, not failed (CI run 52690729000, windows py3.13).


async def _session(cluster: LocalCluster, node_id: str, *commands: tuple[str, ...]) -> list[bytes]:
    """Send *commands* on one connection (READMODE is per connection); one reply each."""
    reader, writer = await asyncio.open_connection("127.0.0.1", cluster.tcp[node_id])
    replies: list[bytes] = []
    try:
        for args in commands:
            writer.write(
                f"*{len(args)}\r\n".encode()
                + b"".join(f"${len(a.encode())}\r\n".encode() + a.encode() + b"\r\n" for a in args)
            )
            await writer.drain()
            header = await asyncio.wait_for(reader.readline(), 5)
            if header.startswith(b"$") and header != b"$-1\r\n":
                body = await asyncio.wait_for(reader.readexactly(int(header[1:-2]) + 2), 5)
                replies.append(body[:-2])
            else:
                replies.append(header.rstrip(b"\r\n"))
    finally:
        writer.close()
    return replies


def _served(cluster: LocalCluster, node_id: str) -> dict[str, int]:
    return dict(cluster.nodes[node_id].dispatcher.reads.served)


async def test_a_follower_read_the_leader_answers_too_late_says_so(raft_cluster) -> None:  # noqa: F811
    """A ReadIndex RPC that times out is a busy leader, not an unreachable one (P9: under
    load every follower read timed out as "leader ... unreachable"). A leader the
    follower cannot reach at all still reads "unreachable" (golden
    raft_leader_unreachable_for_reads)."""
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    follower = next(n for n in NODE_IDS if n != leader)
    assert await setup_write(cluster, leader, "SET", "k", "v") == b"+OK"
    never = asyncio.Event()

    async def stalled(request: Any) -> Any:
        await never.wait()

    cluster.nodes[leader].dispatcher.reads.on_read_index = stalled
    cluster.nodes[follower].dispatcher.reads.timeout_s = 0.3
    reply = await cluster.command(follower, "GET", "k")
    assert reply == f"-TRYAGAIN read not confirmed (leader {leader} did not answer in time)".encode()
    never.set()


@pytest.mark.parametrize("consistency", ["lease", "readindex"])
async def test_reads_from_the_leader_and_a_follower_see_the_latest_write(raft_cluster, consistency) -> None:  # noqa: F811
    cluster = raft_cluster(
        write_mode="quorum", read_consistency=consistency, raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS
    )
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    follower = next(n for n in NODE_IDS if n != leader)
    assert await setup_write(cluster, leader, "SET", "k", "v") == b"+OK"
    assert await cluster.command(leader, "GET", "k") == b"v"
    assert await cluster.command(follower, "GET", "k") == b"v", "a follower read waits for the write"
    assert await cluster.command(follower, "EXISTS", "k") == b":1"
    leader_served, follower_served = _served(cluster, leader), _served(cluster, follower)
    if consistency == "lease":
        assert leader_served["lease"] >= 1
    else:
        assert leader_served["lease"] == 0 and leader_served["read_index"] >= 1
    assert follower_served["follower"] == 2


async def test_a_lagging_follower_never_serves_a_stale_value_unless_asked_to(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    lagging = next(n for n in NODE_IDS if n != leader)
    assert await setup_write(cluster, leader, "SET", "k", "old") == b"+OK"
    await _wait_until(lambda: cluster.nodes[lagging].store.get(b"k") == b"old", 5, f"{lagging} has old")

    cluster.faults.block(leader, lagging, {"AppendEntries"})  # heartbeats still reach it
    other = next(n for n in NODE_IDS if n not in (leader, lagging))
    # committed by the leader and the other follower
    assert await setup_write(cluster, leader, "SET", "k", "new", followers=[other]) == b"+OK"
    assert cluster.nodes[lagging].store.get(b"k") == b"old"
    reply = await cluster.command(lagging, "GET", "k")
    assert reply.startswith(b"-TRYAGAIN read not confirmed (not applied up to the read index"), reply

    await asyncio.sleep(0.3)  # the lagging node has not caught up for at least this long
    mode, stale, tighter, too_old = await _session(
        cluster,
        lagging,
        ("READMODE", "STALE", "60000"),
        ("GET", "k"),
        ("READMODE", "STALE", "100"),
        ("GET", "k"),
    )
    assert (mode, stale, tighter) == (b"+OK", b"old", b"+OK")
    assert too_old.startswith(b"-ERR stale read bound exceeded (staleness "), too_old
    status = json.loads((await _session(cluster, lagging, ("READMODE", "STALE", "60000"), ("READMODE",)))[1])
    assert status["mode"] == "stale" and status["max_ms"] == 60000 and status["staleness_ms"] >= 300

    cluster.faults.unblock(leader, lagging, {"AppendEntries"})
    await _wait_until(lambda: cluster.nodes[lagging].store.get(b"k") == b"new", 5, f"{lagging} caught up")
    assert await cluster.command(lagging, "GET", "k") == b"new"
    assert _served(cluster, lagging)["stale"] == 1


async def test_an_isolated_leader_in_readindex_mode_refuses_reads(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(
        write_mode="quorum", read_consistency="readindex", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS
    )
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    assert await setup_write(cluster, leader, "SET", "k", "v") == b"+OK"
    cluster.faults.isolate(leader)
    reply = await cluster.command(leader, "GET", "k")
    assert reply.startswith(b"-TRYAGAIN "), reply
    assert _served(cluster, leader)["lease"] == 0


async def test_readmode_replies(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    replies = await _session(
        cluster,
        leader,
        ("READMODE",),
        ("READMODE", "STALE", "-1"),
        ("READMODE", "STALE", "x"),
        ("READMODE", "EVENTUAL"),
        ("READMODE", "LINEARIZABLE"),
    )
    status = json.loads(replies[0])
    assert status["mode"] == "linearizable" and status["max_ms"] is None
    assert replies[1] == replies[2] == b"-ERR READMODE STALE needs a non-negative number of milliseconds"
    assert replies[3] == b"-ERR READMODE takes no argument, LINEARIZABLE, or STALE <max_ms>"
    assert replies[4] == b"+OK"
