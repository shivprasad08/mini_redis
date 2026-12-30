"""
Gossip membership and dynamic join/leave, on real in-process nodes (dynamic ports).

Gossip (SWIM) is checked for convergence, suspicion/death and refutation.
Voter-configuration changes are checked for safety: joins go learner ->
caught up -> voter, one change at a time, only with a majority; majority,
quorum writes, elections and the minority write gate follow the committed
configuration, which also survives a restart.
"""

from __future__ import annotations

import asyncio
import logging
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path

import grpc
import pytest

from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.health.proto import health_pb2, health_pb2_grpc
from miniredis.logical_clock import LamportClock
from miniredis.membership.config import ConfigMember, VoterConfig
from miniredis.membership.gossip import Gossip
from miniredis.membership.manager import LEADERSHIP_LOST, OUTCOME_UNKNOWN, ConfigManager
from miniredis.membership.proto import membership_pb2
from miniredis.membership.quorum import STOP_TIMEOUT_SECONDS, Deliveries
from miniredis.node import NodeConfig
from miniredis.peer_channel import open_peer_channel
from miniredis.protocol import Command
from miniredis.pubsub import PubSub
from miniredis.storage import Store
from tests.test_leader_recovery import (
    PRODUCTION_RAFT_TIMING,
    REFUSED,
    FaultInjector,
    LocalCluster,
    _free_ports,
    _wait_until,
    assert_one_primary_observed,
    leader_write,
    steer_election,
)

logger = logging.getLogger(__name__)

CORE = ("node-a", "node-b", "node-c")
ALL = (*CORE, "node-d")


class MemberCluster(LocalCluster):
    """Three configured voters plus an optional node-d that joins with --seed only."""

    def __init__(self, data_dir: Path | None = None, **kwargs) -> None:
        super().__init__(extra_node_ids=("node-d",), **kwargs)
        self.faults = FaultInjector({f"127.0.0.1:{self.grpc[n]}": n for n in ALL})
        self.data_dir = data_dir

    def config(self, node_id: str) -> NodeConfig:
        if node_id == "node-d":
            return NodeConfig(
                node_id="node-d",
                host="127.0.0.1",
                port=self.tcp["node-d"],
                grpc_port=self.grpc["node-d"],
                role="replica",
                seeds=[f"127.0.0.1:{self.grpc['node-a']}"],
                write_mode=self.write_mode,
                election_algo=self.election_algo,
                reconcile_interval_seconds=0.2,
                rpc_filter=self.faults.filter_for("node-d"),
                gossip_interval_ms=100,
                suspicion_timeout_ms=600,
                data_dir=str(self.data_dir / "node-d") if self.data_dir else None,
                **self.raft_overrides(),
            )
        config = super().config(node_id)
        config.gossip_interval_ms = 100
        config.suspicion_timeout_ms = 600
        if self.data_dir:
            config.data_dir = str(self.data_dir / node_id)
        return config

    def voters(self, node_id: str) -> set[str]:
        return set(self.nodes[node_id].membership.config.voters)

    def status_seen(self, observer: str, about: str) -> str | None:
        member = self.nodes[observer].gossip.get(about)
        return member.status if member else None


@pytest.fixture
async def mcluster(tmp_path: Path):
    clusters: list[MemberCluster] = []

    async def make(persistent: bool = False, **kwargs) -> MemberCluster:
        cluster = MemberCluster(tmp_path if persistent else None, **kwargs)
        clusters.append(cluster)
        await cluster.start(*CORE)
        await steer_election(cluster, "node-a", timeout=10)
        return cluster

    yield make
    for cluster in clusters:
        await cluster.close()


def test_harness_gives_every_node_its_own_ports() -> None:
    """node-d's ports come from the same _free_ports() call as the core nodes' ports,
    so no port is handed out twice (CI runs 49132940326 and 49135763746)."""
    for _ in range(20):
        cluster = MemberCluster()
        ports = [*cluster.tcp.values(), *cluster.grpc.values()]
        assert len(ports) == 2 * len(ALL) and len(set(ports)) == len(ports)


async def _join_d(cluster: MemberCluster) -> None:
    await cluster.start("node-d")
    await _wait_until(
        lambda: all("node-d" in cluster.voters(n) for n in cluster.nodes),
        20,
        "node-d becomes a voter everywhere",
    )


# ── gossip ────────────────────────────────────────────────────────────


async def test_gossip_converges(mcluster) -> None:
    cluster = await mcluster()
    await _wait_until(
        lambda: all(cluster.status_seen(o, a) == "ALIVE" for o in CORE for a in CORE if o != a),
        5,
        "all see all ALIVE",
    )
    report = cluster.nodes["node-b"].members_report()
    assert {m["node_id"] for m in report["members"]} == set(CORE)
    assert report["config_epoch"] == 0 and report["majority"] == 2


async def test_killed_node_is_suspected_then_dead_and_false_suspicion_is_refuted(mcluster) -> None:
    cluster = await mcluster()
    await _wait_until(lambda: cluster.status_seen("node-c", "node-a") == "ALIVE", 5, "gossip up")

    # Refutation: node-c is told node-a is SUSPECT; node-a must out-rank it.
    before = cluster.nodes["node-c"].gossip.get("node-a").incarnation
    a = cluster.nodes["node-a"].gossip.get("node-a")
    cluster.nodes["node-c"].gossip.merge(
        membership_pb2.MemberState(
            node_id="node-a",
            grpc_address=a.grpc_address,
            tcp_address=a.tcp_address,
            status="SUSPECT",
            incarnation=before,
        )
    )
    assert cluster.status_seen("node-c", "node-a") == "SUSPECT"
    await _wait_until(
        lambda: (
            cluster.status_seen("node-c", "node-a") == "ALIVE"
            and cluster.nodes["node-c"].gossip.get("node-a").incarnation > before
        ),
        5,
        "node-a refutes the suspicion",
    )

    await cluster.stop("node-b")
    await _wait_until(
        lambda: all(cluster.status_seen(o, "node-b") in ("SUSPECT", "DEAD") for o in ("node-a", "node-c")),
        5,
        "node-b suspected",
    )
    await _wait_until(
        lambda: all(cluster.status_seen(o, "node-b") == "DEAD" for o in ("node-a", "node-c")),
        5,
        "node-b dead everywhere",
    )
    # Gossip status never changes the voter configuration.
    assert all(cluster.voters(n) == set(CORE) for n in ("node-a", "node-c"))


# ── join / leave ──────────────────────────────────────────────────────


async def test_join_learner_catches_up_then_becomes_voter(mcluster) -> None:
    cluster = await mcluster()
    for i in range(5):
        assert await leader_write(cluster, "node-a", "SET", f"pre{i}", str(i)) == b"+OK"
    await _join_d(cluster)

    for n in cluster.nodes:
        config = cluster.nodes[n].membership.config
        assert config.epoch == 2 and set(config.voters) == set(ALL) and not config.learners
        assert cluster.nodes[n].election._total_cluster_size == 4
    assert cluster.nodes["node-a"].membership.config.majority == 3
    history = [d for _, d in cluster.nodes["node-a"].membership.history]
    assert history == ["ADD_LEARNER node-d", "PROMOTE node-d"], "learner first, voter second"
    for i in range(5):
        assert await cluster.command("node-d", "GET", f"pre{i}") == str(i).encode(), (
            "caught up from the snapshot"
        )
    assert await leader_write(cluster, "node-a", "SET", "post", "join") == b"+OK"
    await _wait_until(lambda: cluster.in_sync("node-d", "node-a"), 10, "node-d receives new writes")
    assert await cluster.command("node-d", "GET", "post") == b"join"
    await assert_one_primary_observed(cluster)


async def test_join_refused_without_majority(mcluster) -> None:
    cluster = await mcluster()
    # node-a stays primary (heartbeats pass) but cannot confirm a majority of voters.
    cluster.faults.block("node-a", "node-b", {"GetProgress"})
    cluster.faults.block("node-a", "node-c", {"GetProgress"})
    ok, error = await cluster.nodes["node-a"].membership.propose(
        "ADD_LEARNER", ConfigMember("node-x", "127.0.0.1:1", "127.0.0.1:2")
    )
    assert not ok and "majority" in error
    assert cluster.nodes["node-a"].membership.config.epoch == 0

    await cluster.start("node-d")
    deadline = time.monotonic() + 1.5
    while time.monotonic() < deadline:  # several join attempts are refused
        assert "node-d" not in cluster.voters("node-a")
        assert "node-d" not in cluster.nodes["node-a"].membership.config.learners
        await asyncio.sleep(0.1)
    cluster.faults.heal()
    await _wait_until(
        lambda: "node-d" in cluster.voters("node-a"), 20, "join succeeds once the majority is back"
    )


async def test_configuration_changes_are_serialized(mcluster) -> None:
    cluster = await mcluster()
    manager = cluster.nodes["node-a"].membership
    results = await asyncio.gather(
        manager.propose("ADD_LEARNER", ConfigMember("node-x", "127.0.0.1:1", "127.0.0.1:2")),
        manager.propose("ADD_LEARNER", ConfigMember("node-y", "127.0.0.1:3", "127.0.0.1:4")),
    )
    assert all(ok for ok, _ in results), results
    assert [e for e, _ in manager.history] == [1, 2], "one change per epoch, applied in order"
    assert set(manager.config.learners) == {"node-x", "node-y"}
    assert set(manager.config.voters) == set(CORE), "learners never become voters by themselves"
    await _wait_until(
        lambda: all(cluster.nodes[n].membership.config.epoch == 2 for n in CORE),
        5,
        "config committed everywhere",
    )


async def test_leave_shrinks_the_voter_set(mcluster) -> None:
    cluster = await mcluster()
    await _join_d(cluster)
    assert await cluster.command("node-d", "LEAVE") == b"+OK"
    await _wait_until(
        lambda: (
            all(cluster.voters(n) == set(CORE) for n in CORE)
            and all(cluster.nodes[n].membership.config.majority == 2 for n in CORE)
        ),
        10,
        "voters back to 3, majority 2",
    )
    await _wait_until(
        lambda: all(cluster.status_seen(n, "node-d") == "LEFT" for n in CORE), 5, "LEFT gossiped"
    )
    assert (await cluster.command("node-a", "LEAVE")).startswith(b"-ERR leave refused"), (
        "primary cannot leave"
    )


async def test_split_brain_safety_after_join(mcluster) -> None:
    cluster = await mcluster()
    await _join_d(cluster)
    for left in ("node-a", "node-b"):
        for right in ("node-c", "node-d"):
            cluster.faults.cut(left, right)
    await _wait_until(
        lambda: not cluster.write_authorized(), 10, "no side keeps write authority (2 of 4 each)"
    )
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:  # long enough for elections on both sides to be attempted
        assert not cluster.write_authorized()
        await asyncio.sleep(0.05)
    for node in ALL:
        assert (await cluster.command(node, "SET", "k", "v")).startswith(REFUSED)
    assert not cluster.same_epoch_overlap


@pytest.mark.parametrize("election_algo", ["raft", "bully", "ring"])
async def test_election_with_four_voters(mcluster, election_algo: str) -> None:
    cluster = await mcluster(election_algo=election_algo)
    await _join_d(cluster)
    await cluster.stop("node-a")
    if election_algo == "raft":  # any up-to-date voter may win: let node-d campaign
        await steer_election(cluster, "node-d", timeout=20)
    else:
        await _wait_until(
            lambda: cluster.primaries() == ["node-d"], 20, "highest voter node-d elected by 3 of 4"
        )
    assert await leader_write(cluster, "node-d", "SET", "k", "v") == b"+OK"
    await _wait_until(
        lambda: cluster.in_sync("node-b", "node-d") and cluster.in_sync("node-c", "node-d"),
        10,
        "replicas follow",
    )
    await assert_one_primary_observed(cluster)


async def test_quorum_writes_use_the_new_majority(mcluster) -> None:
    cluster = await mcluster(write_mode="quorum")
    await _join_d(cluster)
    await cluster.stop("node-b")
    assert await leader_write(cluster, "node-a", "SET", "k1", "v") == b"+OK", "3 of 4 voters is a majority"
    await cluster.stop("node-c")
    # node-a + node-d would be a majority of the old 3-voter set, but not of 4.
    await _wait_until(
        lambda: not cluster.nodes["node-a"].write_gate.can_serve_writes, 10, "2 of 4 is a minority"
    )
    assert (await cluster.command("node-a", "SET", "k2", "v")).startswith(REFUSED)


async def test_restart_preserves_voter_configuration(mcluster) -> None:
    cluster = await mcluster(persistent=True)
    await _join_d(cluster)
    epoch = cluster.nodes["node-a"].membership.config.epoch
    for node in ("node-b", "node-d"):
        await cluster.stop(node)
        await cluster.start(node)
        assert set(cluster.nodes[node].membership.config.voters) == set(ALL)
        assert cluster.nodes[node].membership.config.epoch == epoch
    await _wait_until(
        lambda: cluster.in_sync("node-d", "node-a") and cluster.in_sync("node-b", "node-a"),
        15,
        "restarted voters rejoin",
    )
    assert cluster.nodes["node-a"].membership.config.epoch == epoch, "no new join after restart"


async def test_refused_peer_is_reachable_soon_after_it_starts() -> None:
    """Bounded reconnect backoff: after repeated refusals a peer is usable again within ~1 s of starting."""
    port = _free_ports(1)[0]
    address = f"127.0.0.1:{port}"
    channel = open_peer_channel(address)
    stub = health_pb2_grpc.HealthServiceStub(channel)
    try:
        deadline = time.monotonic() + 4.0  # let gRPC's default backoff grow well past 4 s
        while time.monotonic() < deadline:
            with pytest.raises(grpc.aio.AioRpcError):
                await stub.Heartbeat(health_pb2.Ping(sender_id="t"), timeout=0.2)
            await asyncio.sleep(0.2)

        from miniredis.health.heartbeat import HealthServicer

        server = grpc.aio.server()
        health_pb2_grpc.add_HealthServiceServicer_to_server(HealthServicer("peer", "replica"), server)
        server.add_insecure_port(address)
        await server.start()
        started = time.monotonic()
        try:
            while True:
                try:
                    await stub.Heartbeat(health_pb2.Ping(sender_id="t"), timeout=0.2)
                    break
                except grpc.aio.AioRpcError:
                    assert time.monotonic() - started < 2.5, "still in long reconnect backoff"
                    await asyncio.sleep(0.05)
            assert time.monotonic() - started < 2.5
        finally:
            await server.stop(grace=0)
    finally:
        await channel.close()


def test_left_is_final_until_the_node_restarts_with_a_newer_incarnation() -> None:
    view = Gossip("node-a", "127.0.0.1:1", "127.0.0.1:2")

    def state(status: str, incarnation: int) -> membership_pb2.MemberState:
        return membership_pb2.MemberState(
            node_id="node-d",
            grpc_address="127.0.0.1:3",
            tcp_address="127.0.0.1:4",
            status=status,
            incarnation=incarnation,
        )

    view.merge(state("ALIVE", 10))
    assert view.merge(state("LEFT", 10))
    assert not view.merge(state("ALIVE", 10)) and not view.merge(state("DEAD", 10))  # stale news
    assert view.get("node-d").status == "LEFT"
    assert view.merge(state("ALIVE", 11))  # node-d was started again: a new incarnation
    assert view.get("node-d").status == "ALIVE"


async def test_node_that_left_rejoins_when_started_again(mcluster) -> None:
    """Its persisted configuration (where it was a voter) is stale; the seeds are asked first."""
    cluster = await mcluster(persistent=True)
    await _join_d(cluster)
    ok, error = await cluster.nodes["node-d"].leave()  # also gossips LEFT
    assert ok, error
    await _wait_until(lambda: "node-d" not in cluster.voters("node-a"), 10, "node-d removed")
    left_epoch = cluster.nodes["node-a"].membership.config.epoch
    await cluster.stop("node-d")

    await _join_d(cluster)
    assert cluster.nodes["node-a"].membership.config.epoch > left_epoch
    await _wait_until(
        lambda: (
            cluster.nodes["node-a"].gossip.get("node-d") is not None
            and cluster.nodes["node-a"].gossip.get("node-d").status == "ALIVE"
        ),
        10,
        "node-d is ALIVE again in gossip",
    )


# ── configuration changes across a leader change ──────────────────────


def _membership(config) -> tuple[frozenset, frozenset]:
    return frozenset(config.voters), frozenset(config.learners)


class EpochMonitor:
    """Samples every running node: one configuration epoch must never map to two memberships."""

    def __init__(self, cluster: MemberCluster, nodes: tuple[str, ...]) -> None:
        self.cluster, self.nodes = cluster, nodes
        self.seen: dict[int, set] = {}
        self._task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        while True:
            for nid in self.nodes:
                node = self.cluster.nodes.get(nid)
                if node is not None:
                    config = node.membership.config
                    self.seen.setdefault(config.epoch, set()).add(_membership(config))
            await asyncio.sleep(0.01)

    async def cancel(self) -> None:
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)

    async def stop(self) -> None:
        await self.cancel()
        conflicts = {epoch: sets for epoch, sets in self.seen.items() if len(sets) > 1}
        assert not conflicts, f"two memberships with the same configuration epoch: {conflicts}"


@pytest.fixture
async def epoch_monitor() -> AsyncIterator[Callable[[MemberCluster, tuple[str, ...]], EpochMonitor]]:
    """Makes EpochMonitors; a test that fails before ``monitor.stop()`` would otherwise
    leave its sampler running into every later test (it did: tests/leak_check.py)."""
    made: list[EpochMonitor] = []

    def make(cluster: MemberCluster, nodes: tuple[str, ...]) -> EpochMonitor:
        made.append(EpochMonitor(cluster, nodes))
        return made[-1]

    yield make
    for monitor in made:
        await monitor.cancel()


async def _fail_over_to_c(cluster: MemberCluster) -> None:
    await cluster.stop("node-a")
    await steer_election(cluster, "node-c")


async def test_new_leader_completes_a_prepared_change_before_its_own(mcluster, epoch_monitor) -> None:
    cluster = await mcluster()
    monitor = epoch_monitor(cluster, ("node-b", "node-c"))
    a = cluster.nodes["node-a"]
    term_a = a.election.election_epoch
    base = a.membership.config
    prepared = base.with_change("ADD_LEARNER", ConfigMember("node-x", "127.0.0.1:1", "127.0.0.1:2"), term_a)
    # node-a PREPAREs on node-b and node-c, then fails before COMMIT.
    replies = await a.membership._broadcast(
        {n: base.voters[n] for n in ("node-b", "node-c")}, prepared.to_proto("PREPARE", "node-a", term_a)
    )
    assert all(r.ok for r in replies.values()) and len(replies) == 2
    await _fail_over_to_c(cluster)

    c = cluster.nodes["node-c"]
    retried = False
    for attempt in range(1, 4):  # retried only if node-c loses its leadership midway; at most 3 tries
        ok, error = await c.membership.propose(
            "ADD_LEARNER", ConfigMember("node-y", "127.0.0.1:3", "127.0.0.1:4")
        )
        if error != LEADERSHIP_LOST:
            break
        logger.warning("attempt %d: node-c lost its leadership during the change; steering it back", attempt)
        retried = True
        await steer_election(cluster, "node-c")
    assert ok, error
    term_c = c.election.election_epoch
    assert term_c > term_a
    final = c.membership.config
    # The predecessor's change was completed first (epoch 1), then the new one (epoch 2).
    assert final.epoch == 2 and final.term == term_c and set(final.learners) == {"node-x", "node-y"}
    await _wait_until(
        lambda: cluster.nodes["node-b"].membership.config.version == final.version, 5, "node-b converges"
    )
    assert _membership(cluster.nodes["node-b"].membership.config) == _membership(final)
    history = [h for h in c.membership.history if h[0] in (1, 2)]
    assert history[0] == (1, "completed the previous leader's change") and [e for e, _ in history] == [1, 2]
    # After a retry node-c's own earlier attempt may itself be completed by its recovery.
    assert history[1][1] == "ADD_LEARNER node-y" or (retried and history[1][1] == history[0][1])
    # epoch 1 may be replaced within one sample, but if seen it is the completed change
    assert monitor.seen.get(1, set()) <= {(frozenset(base.voters), frozenset({"node-x"}))}
    await monitor.stop()


async def test_returning_old_primary_does_not_override_the_new_leader(mcluster, epoch_monitor) -> None:
    cluster = await mcluster(persistent=True)
    monitor = epoch_monitor(cluster, ("node-b", "node-c"))
    a = cluster.nodes["node-a"]
    term_a = a.election.election_epoch
    base = a.membership.config
    member_b = base.voters["node-b"]
    # node-a committed REMOVE node-b locally (epoch 1) and failed before anyone else saw it.
    # Cut off first: gossip would otherwise spread the stale configuration before the stop.
    cluster.faults.isolate("node-a")
    stale = base.with_change("REMOVE", member_b, term_a)
    assert await a.membership.adopt(stale, "test: committed only on the old primary")
    await _fail_over_to_c(cluster)
    cluster.faults.heal()

    c = cluster.nodes["node-c"]
    ok, error = await c.membership.propose(
        "ADD_LEARNER", ConfigMember("node-y", "127.0.0.1:3", "127.0.0.1:4")
    )
    assert ok, error
    newer = c.membership.config
    assert newer.epoch == 1 and newer.version > stale.version  # same epoch number, newer leader term
    assert set(newer.voters) == set(CORE)

    await cluster.start("node-a")  # loads its stale epoch-1 configuration from disk
    await _wait_until(
        lambda: cluster.nodes["node-a"].membership.config.version == newer.version,
        10,
        "node-a adopts the newer configuration",
    )
    # Its old leadership can no longer finish the stale change anywhere.
    replies = await cluster.nodes["node-a"].membership._broadcast(
        {n: base.voters[n] for n in ("node-b", "node-c")}, stale.to_proto("COMMIT", "node-a", term_a)
    )
    assert replies and not any(r.ok for r in replies.values())
    for nid in ("node-a", "node-b", "node-c"):
        assert cluster.nodes[nid].membership.config.version == newer.version, nid
        assert set(cluster.nodes[nid].membership.config.voters) == set(CORE), nid
    await monitor.stop()


# ── learners, DEAD voters and other algorithms ───────────────────────


async def test_dead_voter_fails_locks_and_snapshots_fast_until_removed(mcluster) -> None:
    """Ricart-Agrawala and Chandy-Lamport include every configured member, so a dead
    voter makes them fail quickly with a clear reason (never hang) until it is removed."""
    cluster = await mcluster()
    await _join_d(cluster)
    await cluster.stop("node-d")
    a = cluster.nodes["node-a"]

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="node-d unreachable"):
        await a.lock_manager.acquire("res", timeout_seconds=3)
    snapshot = await a.snapshots.initiate(timeout_ms=2000)
    assert snapshot["status"] == "FAILED" and "node-d" in snapshot["reason"]
    assert time.monotonic() - started < 8, "failures are reported, not hung"

    # The operator removes the dead voter from any node; the primary commits it.
    assert await cluster.command("node-b", "LEAVE", "node-d") == b"+OK"
    await _wait_until(
        lambda: all(cluster.voters(n) == set(CORE) for n in CORE), 10, "node-d removed everywhere"
    )
    token = await a.lock_manager.acquire("res", timeout_seconds=3)
    await a.lock_manager.release("res", token=str(token))
    assert (await a.snapshots.initiate(timeout_ms=3000))["status"] == "COMPLETED"


async def test_learner_takes_part_in_locks_and_snapshots(mcluster) -> None:
    cluster = await mcluster()
    cluster.faults.block(
        "node-a", "node-d", {"GetProgress"}
    )  # primary cannot confirm catch-up: stays a learner
    await cluster.start("node-d")
    # Every core node, not only node-a: a snapshot marker from node-d reaching a node that
    # does not list it yet fails the snapshot (item (q), P7).
    await _wait_until(
        lambda: all("node-d" in cluster.nodes[n].membership.config.learners for n in CORE),
        10,
        "node-d is a learner on every core node",
    )
    assert cluster.voters("node-a") == set(CORE) and cluster.nodes["node-a"].membership.config.majority == 2

    snapshot = await cluster.nodes["node-a"].snapshots.initiate(timeout_ms=3000)
    assert snapshot["status"] == "COMPLETED" and "node-d" in snapshot["participants"]
    d = cluster.nodes["node-d"]
    token = await d.lock_manager.acquire("res", timeout_seconds=3)  # learners may lock; every member is asked
    await d.lock_manager.release("res", token=str(token))


async def test_ring_is_rebuilt_from_the_committed_voters(mcluster) -> None:
    cluster = await mcluster(election_algo="ring")
    await _join_d(cluster)
    await _wait_until(
        lambda: all(cluster.nodes[n].election._get_ordered_ring() == sorted(ALL) for n in ALL),
        10,
        "4-node ring",
    )
    ok, error = await cluster.nodes["node-d"].leave()
    assert ok, error
    await _wait_until(
        lambda: all(cluster.nodes[n].election._get_ordered_ring() == sorted(CORE) for n in CORE),
        10,
        "3-node ring",
    )


@pytest.mark.parametrize("election_algo", ["raft", "bully"])
async def test_four_voters_need_three_to_elect(mcluster, election_algo: str) -> None:
    cluster = await mcluster(
        election_algo=election_algo, raft_timing=PRODUCTION_RAFT_TIMING
    )  # sleep(3) below
    await _join_d(cluster)
    assert cluster.nodes["node-a"].membership.config.majority == 3
    await cluster.stop("node-a")
    await cluster.stop("node-b")
    await asyncio.sleep(3)  # failure detection + election attempts by node-c and node-d
    assert cluster.primaries() == [] or not any(
        cluster.nodes[n].write_gate.can_serve_writes for n in cluster.primaries()
    ), "2 of 4 voters must not elect a write-accepting primary"
    assert (await cluster.command("node-d", "SET", "k", "v")).startswith(REFUSED)


async def test_ping_req_is_answered() -> None:
    """Indirect probes (SWIM ping-req) relay a ping to the target and report the result."""
    view = Gossip("node-a", "127.0.0.1:1", "127.0.0.1:2")
    request = membership_pb2.PingRequest(
        sender=membership_pb2.MemberState(
            node_id="node-b",
            grpc_address="127.0.0.1:3",
            tcp_address="127.0.0.1:4",
            status="ALIVE",
            incarnation=1,
        ),
        target_id="node-c",
        target_address="127.0.0.1:5",
    )
    view._rpc_filter = lambda method, address: False  # target unreachable: no network needed
    view._on_config_hint = lambda address, epoch: None  # as on a real node: versions are compared
    ack = await view.handle_ping_req(request)
    assert ack.ok is False and view.get("node-b").status == "ALIVE"


async def test_a_ping_req_served_after_gossip_stopped_opens_no_channel() -> None:
    """Node shutdown stops gossip (closing its channels) before the gRPC server: a
    PingReq served in between must not open a channel that nothing closes (found by
    tests/leak_check.py in test_four_voters_need_three_to_elect)."""
    view = Gossip("node-a", "127.0.0.1:1", "127.0.0.1:2")
    await view.start()
    await view.stop()
    ack = await view.handle_ping_req(
        membership_pb2.PingRequest(
            sender=view._self.to_proto(), target_id="node-b", target_address="127.0.0.1:3"
        )
    )
    assert not ack.ok and view._channels == {}


# ── configuration changes with a slow dead peer (fix/config-change-timeouts) ──


class _NeverAnswers(grpc.GenericRpcHandler):
    def service(self, handler_call_details):
        async def never(_request, _context):
            await asyncio.Event().wait()

        return grpc.unary_unary_rpc_method_handler(never)


@pytest.fixture
async def silent_peer() -> AsyncIterator[Callable[[int], Awaitable[None]]]:
    """A gRPC server that accepts every call and never answers, so each call to it runs
    to its own timeout: the worst case of a dead peer (on Windows a call to a stopped
    peer's port waits instead of being refused)."""
    servers: list[grpc.aio.Server] = []

    async def serve(port: int) -> None:
        server = grpc.aio.server()
        server.add_generic_rpc_handlers((_NeverAnswers(),))
        server.add_insecure_port(f"127.0.0.1:{port}")
        await server.start()
        servers.append(server)

    yield serve
    for server in servers:
        await server.stop(grace=0)


async def test_removing_a_silent_voter_does_not_wait_for_it(mcluster, silent_peer) -> None:
    """Survey, PREPARE and COMMIT return once a majority of the old and of the new voters
    answered; node-d, which never answers, gets its COMMIT in the background. Before:
    0.8 s survey + 2 s PREPARE + 2 s COMMIT, so node-b's forwarded LEAVE timed out."""
    cluster = await mcluster()
    await _join_d(cluster)
    await cluster.stop("node-d")
    await silent_peer(cluster.grpc["node-d"])
    # node-a's COMMIT to node-d would outlive the test unless node-a's stop() cancels it.
    cluster.nodes["node-a"].membership._timeout = 30.0

    started = time.monotonic()
    assert await cluster.command("node-b", "LEAVE", "node-d") == b"+OK"
    # A call to node-d answers only at its 30 s timeout: the change did not wait for one.
    assert time.monotonic() - started < 1.5, "the change waited for the silent voter"
    await _wait_until(lambda: all(cluster.voters(n) == set(CORE) for n in CORE), 5, "node-d removed")
    # node-d's COMMIT is still being delivered, or it already ended (e.g. its call failed
    # at once): either way stop() leaves none running.
    deliveries = cluster.nodes["node-a"].membership._deliveries
    running = [task for task in deliveries._tasks if not task.done()]
    await cluster.stop("node-a")
    assert all(task.done() for task in running), "stop() cancelled the background deliveries"
    assert all(task.done() for task in deliveries._tasks)


def _lone_manager(rpc_timeout_seconds: float) -> ConfigManager:
    me = ConfigMember("node-b", "127.0.0.1:9", "127.0.0.1:8")

    async def nothing(*_args) -> None:
        return None

    async def majority() -> bool:
        return True

    return ConfigManager(
        me=me,
        initial=VoterConfig(0, {"node-b": me}),
        data_dir=None,
        lamport_clock=LamportClock(),
        is_primary=lambda: False,
        leader_id=lambda: "node-a",
        has_majority=majority,
        apply=nothing,
        peer_progress=nothing,
        local_progress=lambda: None,
        rpc_timeout_seconds=rpc_timeout_seconds,
    )


_STOP_AFTER_A_FINISHED_DELIVERY = """
import asyncio
from miniredis.membership.quorum import Deliveries

async def main():
    deliveries = Deliveries()

    async def finished():
        return None

    deliveries.keep([asyncio.ensure_future(finished())])
    await asyncio.sleep(0)  # it finishes now; its done callback runs in the next iteration
    await deliveries.stop()

asyncio.run(main())
"""


def test_stop_returns_when_a_delivery_has_just_finished() -> None:
    """PR #30 CI (windows, py3.12): stop() spun forever. A finished delivery stays tracked
    until its done callback runs; gathering only finished tasks completes without
    yielding on Python 3.12+, so that callback never ran. In a subprocess: a spinning
    loop cannot be timed out from inside it."""
    result = subprocess.run(
        [sys.executable, "-c", _STOP_AFTER_A_FINISHED_DELIVERY], timeout=30, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr


async def test_stop_cancels_a_delivery_stuck_on_a_silent_peer_within_its_bound(silent_peer) -> None:
    """A COMMIT to a peer that never answers (30 s timeout) is cancelled at stop(), which
    returns well within its bound, leaves no delivery running and is idempotent."""
    (port,) = _free_ports(1)
    await silent_peer(port)
    manager = _lone_manager(rpc_timeout_seconds=30.0)
    peer = ConfigMember("node-d", f"127.0.0.1:{port}", "127.0.0.1:1")
    manager._deliveries.start([manager._send(peer, membership_pb2.ConfigMsg(phase="COMMIT"))])
    await asyncio.sleep(0.3)  # the call is in flight
    (task,) = manager._deliveries._tasks
    started = time.monotonic()
    await manager.stop()
    assert time.monotonic() - started < STOP_TIMEOUT_SECONDS
    assert task.done(), "cancelled (or ended by its cancelled call)"
    started = time.monotonic()
    await manager.stop()  # idempotent: nothing left to wait for
    assert time.monotonic() - started < 0.05


async def test_stop_resends_a_lost_cancellation_and_never_waits_past_its_bound() -> None:
    """A delivery that loses its first cancellation (gh-86296) gets another; one that
    refuses every cancellation is given up on at the bound instead of hanging stop()."""
    deliveries = Deliveries()
    release = asyncio.Event()

    async def loses_one_cancellation() -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            pass  # lost: the delivery carries on
        await asyncio.sleep(30)

    async def refuses_cancellation() -> None:
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue

    lossy = asyncio.ensure_future(loses_one_cancellation())
    stubborn = asyncio.ensure_future(refuses_cancellation())
    deliveries.keep([lossy, stubborn])
    await asyncio.sleep(0)
    started = time.monotonic()
    await deliveries.stop(wait_seconds=0.5)
    assert 0.5 <= time.monotonic() - started < 1.0
    assert lossy.cancelled(), "the second cancellation ended it"
    assert not stubborn.done()
    release.set()  # the test's own cleanup: nothing outlives it
    await stubborn


async def test_a_forwarded_change_that_times_out_has_an_unknown_outcome(silent_peer) -> None:
    """The forwarder waits past the leader's worst case (5T + survey + learner probe), then
    reports the outcome as unknown: the leader may still commit the change."""
    (port,) = _free_ports(1)
    await silent_peer(port)
    manager = _lone_manager(rpc_timeout_seconds=0.05)
    T = 0.05
    assert manager._forward_timeout > 5 * T + 0.8 + 1.0
    started = time.monotonic()
    ok, error = await manager.request(f"127.0.0.1:{port}", "REMOVE", ConfigMember("node-d", "x:1", "x:2"))
    assert (ok, error) == (False, OUTCOME_UNKNOWN)
    assert time.monotonic() - started >= manager._forward_timeout - 0.05

    async def unknown(_target: str | None) -> tuple[bool, str]:
        return False, OUTCOME_UNKNOWN

    dispatcher = Dispatcher(Store(), PubSub(pubsub_message_framer))
    dispatcher.set_membership(lambda: {}, unknown)
    reply = await dispatcher.handle_command(Command(name="LEAVE", args=[b"node-d"]), writer=object())
    assert reply == b"-ERR configuration change outcome unknown (timeout)\r\n"


async def test_leadership_lost_while_completing_a_prepared_change_stops_the_proposal(mcluster) -> None:
    """node-c loses its leadership while completing node-a's prepared change: the proposal
    stops with its own error, and node-a's change stays prepared for the next leader."""
    cluster = await mcluster()
    a = cluster.nodes["node-a"]
    term_a = a.election.election_epoch
    base = a.membership.config
    prepared = base.with_change("ADD_LEARNER", ConfigMember("node-x", "127.0.0.1:1", "127.0.0.1:2"), term_a)
    replies = await a.membership._broadcast(
        {n: base.voters[n] for n in ("node-b", "node-c")}, prepared.to_proto("PREPARE", "node-a", term_a)
    )
    assert all(r.ok for r in replies.values()) and len(replies) == 2
    await _fail_over_to_c(cluster)

    m = cluster.nodes["node-c"].membership
    lost = False
    real_send, real_is_primary = m._send, m._is_primary
    prepared_epochs: list[int] = []

    async def send(member, msg):  # leadership ends as the redo's PREPARE goes out
        nonlocal lost
        if msg.phase == "PREPARE":
            lost = True
            prepared_epochs.append(msg.epoch)
        return await real_send(member, msg)

    m._send, m._is_primary = send, lambda: real_is_primary() and not lost
    ok, error = await m.propose("ADD_LEARNER", ConfigMember("node-y", "127.0.0.1:3", "127.0.0.1:4"))
    assert (ok, error) == (False, LEADERSHIP_LOST)
    assert m.config.epoch == 0 and set(prepared_epochs) == {1}, "stopped before its own change"
    pending = cluster.nodes["node-b"].membership._pending
    assert pending is not None and set(pending.learners) == {"node-x"}, "still prepared for the next leader"

    m._send, m._is_primary = real_send, real_is_primary
    ok, error = await m.propose("ADD_LEARNER", ConfigMember("node-y", "127.0.0.1:3", "127.0.0.1:4"))
    assert ok, error
    assert m.config.epoch == 2 and set(m.config.learners) == {"node-x", "node-y"}


async def test_a_configuration_committed_during_shutdown_opens_no_channel(mcluster) -> None:
    """A COMMIT served after the membership stopped (node shutdown step 2; the gRPC server
    serves until step 4) is persisted but not applied: the election, links and lock
    manager close in step 3 and would never close a channel it opened (the election
    channels left after test_join_refused_without_majority)."""
    cluster = await mcluster()
    b = cluster.nodes["node-b"]
    term = cluster.nodes["node-a"].election.election_epoch
    x = ConfigMember("node-x", "127.0.0.1:1", "127.0.0.1:2")
    commit = b.membership.config.with_change("ADD_LEARNER", x, term).to_proto("COMMIT", "node-a", term)
    await b.membership.stop()
    ack = await b.membership.handle_apply(commit)
    assert ack.ok and "node-x" in b.membership.config.learners, "persisted"
    assert "node-x" not in b.election._channels, "not applied"
