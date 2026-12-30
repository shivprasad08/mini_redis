"""
Regression tests for safe leader recovery and replica rejoin.

Reproduces the Docker failure where the node configured as the initial
primary (node-a) restarted after a failover, came back as a second primary
with epoch 0 and an empty store, and split the cluster.

Unit tests cover each safety mechanism in isolation; the integration tests
run three real ``MiniRedisNode`` processes in-process on dynamic ports and
drive the full lifecycle (bootstrap, failover, restart, partitions). Every
integration test runs a background monitor asserting that at no sampled
instant are two nodes authorized to accept primary writes.
"""

from __future__ import annotations

import asyncio
import errno
import json
import logging
import re
import shutil
import socket
import sys
import time
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

import grpc
import pytest

from miniredis.cluster import WriteAdmissionGate
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.election.election import BullyElection, PeerEndpoint
from miniredis.election.leadership import ClusterView
from miniredis.logical_clock import LamportClock
from miniredis.node import MiniRedisNode, NodeConfig
from miniredis.protocol import Command
from miniredis.pubsub import PubSub
from miniredis.replication.progress import EMPTY_HISTORY_DIGEST, ReplicationProgress
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc
from miniredis.replication.replica_servicer import ReplicaServicer
from miniredis.replication.replicator import Replicator
from miniredis.replication.sync import sync_state_from_primary
from miniredis.storage import Store

logger = logging.getLogger(__name__)
NODE_IDS = ("node-a", "node-b", "node-c")


@dataclass(frozen=True)
class RaftTiming:
    """Raft's heartbeat H, minimum election timeout T_min (timeouts are drawn from
    [T_min, 2 T_min]) and drift margin; the lease is T_min - margin and H <= lease / 5.
    node-a (--role primary) times out first: from [x, 2x] for a first timeout x, else
    from 20-40% of T_min."""

    election_timeout_ms: int
    heartbeat_ms: int
    drift_margin_ms: int
    first_election_timeout_ms: int | None = None

    @property
    def lease_ms(self) -> int:
        return self.election_timeout_ms - self.drift_margin_ms


_CONFIG_DEFAULTS = NodeConfig()
# The production defaults (config.py): T_min 1.5 s, H 150 ms, margin 500 ms, lease 1 s.
# Tests that measure lease, election, stickiness or failover timing ask for these.
PRODUCTION_RAFT_TIMING = RaftTiming(
    _CONFIG_DEFAULTS.raft_election_timeout_ms,
    _CONFIG_DEFAULTS.raft_heartbeat_ms,
    _CONFIG_DEFAULTS.raft_drift_margin_ms,
)
# Every other in-process test cluster: T_min 4 s, H 300 ms, margin 1 s, so a 3 s lease;
# node-a's first timeout stays 300-600 ms, so a cluster's first election is not slower.
# All nodes of an in-process cluster share one event loop, and a loaded Windows runner
# stalled it past the 1 s lease: the leader stepped down mid-test (setup writes with an
# unknown outcome, lost leadership, slow repairs; CI runs 52690729000 and 52699756972).
TEST_RAFT_TIMING = RaftTiming(
    election_timeout_ms=4000, heartbeat_ms=300, drift_margin_ms=1000, first_election_timeout_ms=300
)


class _Ctx:
    def peer(self) -> str:
        return "test"


async def _wait_until(predicate: Callable[[], bool], timeout: float, message: str) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for: {message}")
        await asyncio.sleep(0.05)


# ──────────────────────────────────────────────────────────────────────
# Unit tests
# ──────────────────────────────────────────────────────────────────────


def test_restored_history_digest_extends_like_the_leader() -> None:
    """A snapshot-restored replica keeps producing the leader's digest."""
    leader = ReplicationProgress("node-c", role="primary", epoch=7)
    leader.record_applied(7, 1, "SET", "k1", b"v1")

    rejoined = ReplicationProgress("node-a", role="replica", epoch=0)
    snap = leader.snapshot()
    rejoined.restore_from_snapshot(snap.epoch, snap.last_applied_sequence, snap.history_digest)

    leader.record_applied(7, 2, "SET", "k2", b"v2")
    rejoined.record_applied(7, 2, "SET", "k2", b"v2")

    assert rejoined.snapshot().history_digest == leader.snapshot().history_digest
    assert rejoined.snapshot().history_digest != EMPTY_HISTORY_DIGEST


async def test_replica_fences_deposed_leader_after_coordinator() -> None:
    """Once a coordinator for a newer epoch is accepted, old-epoch writes are refused.

    The servicer had only seen epoch 5 writes; the coordinator announcement
    advanced the progress tracker to epoch 9 before any epoch-9 write arrived.
    """
    store = Store()
    progress = ReplicationProgress("node-b", role="replica", epoch=0)
    observed: list[int] = []
    servicer = ReplicaServicer(store, node_id="node-b", progress=progress, on_newer_epoch=observed.append)
    progress.update_role_and_epoch("replica", 5)  # coordinator for epoch 5 accepted

    ok = await servicer.ReplicateWrite(
        replication_pb2.WriteOp(op_type="SET", key="k", value=b"old", sequence=1, epoch=5), _Ctx()
    )
    assert ok.success
    progress.update_role_and_epoch("replica", 9)  # coordinator for epoch 9 accepted

    stale = await servicer.ReplicateWrite(
        replication_pb2.WriteOp(op_type="SET", key="k", value=b"conflict", sequence=2, epoch=5), _Ctx()
    )
    assert not stale.success
    assert stale.epoch == 9, "rejection must tell the stale primary about the newer epoch"
    assert store.get(b"k") == b"old"

    newer = await servicer.ReplicateWrite(
        replication_pb2.WriteOp(op_type="SET", key="k", value=b"new", sequence=1, epoch=11), _Ctx()
    )
    assert newer.success
    assert observed == [11], "writes from an unannounced newer leader must wake the reconciler"


async def test_primary_never_applies_replicated_writes() -> None:
    store = Store()
    observed: list[int] = []
    servicer = ReplicaServicer(
        store,
        node_id="node-a",
        progress=ReplicationProgress("node-a", role="primary", epoch=3),
        role_provider=lambda: "primary",
        on_newer_epoch=observed.append,
    )
    ack = await servicer.ReplicateWrite(
        replication_pb2.WriteOp(op_type="SET", key="k", value=b"v", sequence=1, epoch=8), _Ctx()
    )
    assert not ack.success
    assert store.get(b"k") is None
    assert observed == [8]


async def test_stale_primary_is_fenced_by_replica_rejection() -> None:
    """A primary whose write is rejected for a newer epoch stops accepting writes."""
    replica_progress = ReplicationProgress("node-c", role="replica", epoch=0)
    replica_progress.update_role_and_epoch("replica", 100)
    server = grpc.aio.server()
    replication_pb2_grpc.add_ReplicationServiceServicer_to_server(
        ReplicaServicer(Store(), node_id="node-c", progress=replica_progress), server
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    replica_address = f"127.0.0.1:{port}"

    gate = WriteAdmissionGate(can_serve_writes=True)
    dispatcher = Dispatcher(Store(), PubSub(pubsub_message_framer), writes_enabled=True, write_gate=gate)
    election = BullyElection(
        node_id="node-a",
        tcp_address="127.0.0.1:1",
        grpc_address="127.0.0.1:2",
        peers={},
        dispatcher=dispatcher,
        total_cluster_size=2,
        write_gate=gate,
        role="primary",
    )
    election._election_epoch = 5  # an epoch the cluster has already moved past
    dispatcher.set_replicator(
        Replicator(
            [replica_address],
            total_cluster_size=2,
            write_mode="quorum",
            epoch=5,
            node_id="node-a",
            on_higher_epoch=election.observe_higher_epoch,
        )
    )
    try:
        first = await dispatcher.handle_command(Command("SET", [b"k", b"v"]), object())
        assert first.startswith(b"-ERR"), first
        assert not dispatcher.writes_enabled, "fencing must be synchronous"
        await _wait_until(lambda: election.role == "replica", 2.0, "stale primary steps down")
        second = await dispatcher.handle_command(Command("SET", [b"k", b"v"]), object())
        assert second.startswith(b"-ERR"), second
    finally:
        await election.aclose()
        await server.stop(grace=0)


async def test_snapshot_sync_refuses_unsafe_sources() -> None:
    """Rejoin never adopts a non-primary snapshot or one from an older epoch."""
    source_progress = ReplicationProgress("node-b", role="replica", epoch=0)
    source_progress.record_applied(4, 1, "SET", "k", b"v")
    source_role = ["replica"]
    server = grpc.aio.server()
    source_store = Store()
    source_store.set(b"k", b"v")
    replication_pb2_grpc.add_ReplicationServiceServicer_to_server(
        ReplicaServicer(
            source_store, node_id="node-b", progress=source_progress, role_provider=lambda: source_role[0]
        ),
        server,
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    address = f"127.0.0.1:{port}"
    try:
        store = Store()
        progress = ReplicationProgress("node-a", role="replica", epoch=0)
        servicer = ReplicaServicer(store, node_id="node-a", progress=progress)

        async def sync(**kwargs) -> bool:
            return await sync_state_from_primary(
                address, store, servicer, progress, LamportClock(), "node-a", **kwargs
            )

        assert await sync() is False, "a replica's snapshot is not authoritative"
        assert store.get(b"k") is None

        source_role[0] = "primary"
        progress.update_role_and_epoch("replica", 9)  # already accepted a newer epoch
        assert await sync() is False, "an older-epoch snapshot must not roll back state"
        assert store.get(b"k") is None

        progress2 = ReplicationProgress("node-a2", role="replica", epoch=0)
        assert await sync_state_from_primary(address, store, servicer, progress2, LamportClock(), "node-a2")
        assert store.get(b"k") == b"v"
        assert progress2.snapshot().history_digest == source_progress.snapshot().history_digest
    finally:
        await server.stop(grace=0)


def test_confirmed_leader_requires_self_reported_primary_in_newest_epoch() -> None:
    def resp(node_id: str, role: str, epoch: int, primary: str = "") -> replication_pb2.ProgressResponse:
        return replication_pb2.ProgressResponse(
            node_id=node_id, role=role, epoch=epoch, primary_node_id=primary
        )

    # Replicas still naming a restarted node as leader is not a confirmation.
    view = ClusterView(
        {"node-b": resp("node-b", "replica", 5, "node-a"), "node-c": resp("node-c", "replica", 5, "node-a")}
    )
    assert view.confirmed_leader() is None
    assert view.claimed_leaders() == {"node-a"}

    # A deposed primary in an older epoch loses to the newer leader.
    view = ClusterView({"node-a": resp("node-a", "primary", 5), "node-c": resp("node-c", "primary", 9)})
    assert view.confirmed_leader() == "node-c"
    assert view.confirmed_leader(min_epoch=10) is None

    # A fresh cluster (epoch 0 everywhere) has no leader to confirm.
    assert ClusterView({"node-b": resp("node-b", "replica", 0)}).confirmed_leader() is None


# ──────────────────────────────────────────────────────────────────────
# In-process three-node cluster harness
# ──────────────────────────────────────────────────────────────────────


def _free_ports(count: int, exclude: Collection[int] = ()) -> list[int]:
    """*count* distinct free ports, none of them in *exclude*.

    Every socket stays bound until all ports are picked, so one call never returns
    a port twice; ports in *exclude* (already handed out) are skipped.
    """
    sockets = []
    ports: list[int] = []
    try:
        while len(ports) < count:
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
            port = sock.getsockname()[1]
            if port not in exclude:
                ports.append(port)
    finally:
        for sock in sockets:
            sock.close()
    return ports


# _free_ports() releases its ports before a node binds them, so another socket (often an
# outgoing connection's ephemeral port) can take one in between. Starting a node retries
# with fresh ports when that happens.
PORT_ATTEMPTS = 4
_T = TypeVar("_T")
_ADDR_IN_USE = {errno.EADDRINUSE, getattr(errno, "WSAEADDRINUSE", errno.EADDRINUSE)}


def _is_port_conflict(exc: BaseException) -> bool:
    if isinstance(exc, OSError) and exc.errno in _ADDR_IN_USE:
        return True
    # grpc.aio reports a failed bind as RuntimeError("Failed to bind to address ...").
    return isinstance(exc, RuntimeError) and "Failed to bind" in str(exc)


async def start_with_port_retry(setup: Callable[[], Awaitable[_T]]) -> _T:
    """Run *setup* again after a bind conflict, up to PORT_ATTEMPTS times. For harnesses
    that wire nodes by hand (LocalCluster.start has its own retry): *setup* picks fresh
    ports itself on every call (``_free_ports``) and stops whatever it started before it
    raises, so a retry starts clean."""
    for attempt in range(1, PORT_ATTEMPTS + 1):
        try:
            return await setup()
        except Exception as exc:
            if attempt == PORT_ATTEMPTS or not _is_port_conflict(exc):
                raise
            logging.getLogger(__name__).warning("bind conflict on attempt %s, new ports: %r", attempt, exc)
    raise AssertionError("unreachable")


class FaultInjector:
    """Directional per-RPC network faults between named nodes."""

    def __init__(self, address_to_node: dict[str, str]) -> None:
        self._address_to_node = address_to_node
        self._blocked: set[tuple[str, str, str | None]] = set()

    def isolate(self, node_id: str, rpcs: set[str] | None = None) -> None:
        for other in NODE_IDS:
            if other == node_id:
                continue
            for rpc in rpcs or {None}:
                self._blocked.add((node_id, other, rpc))
                self._blocked.add((other, node_id, rpc))

    def block(self, source: str, target: str, rpcs: set[str] | None = None) -> None:
        """Block traffic in one direction only."""
        for rpc in rpcs or {None}:
            self._blocked.add((source, target, rpc))

    def cut(self, left: str, right: str) -> None:
        """Cut one link in both directions (asymmetric partition of the cluster)."""
        self.block(left, right)
        self.block(right, left)

    def heal(self) -> None:
        self._blocked.clear()

    def unblock(self, source: str, target: str, rpcs: set[str]) -> None:
        for rpc in rpcs:
            self._blocked.discard((source, target, rpc))

    def node_ids(self) -> set[str]:
        return set(self._address_to_node.values())

    def readdress(self, old_address: str, new_address: str) -> None:
        """A node moved to a new port (see LocalCluster.start); keep its faults."""
        self._address_to_node[new_address] = self._address_to_node.pop(old_address)

    def filter_for(self, source: str) -> Callable[[str, str], bool]:
        def _allowed(rpc_name: str, target_address: str) -> bool:
            target = self._address_to_node.get(target_address)
            if target is None:
                return True
            return (source, target, None) not in self._blocked and (
                source,
                target,
                rpc_name,
            ) not in self._blocked

        return _allowed


class LocalCluster:
    def __init__(
        self,
        election_algo: str = "raft",
        write_mode: str = "async",
        extra_node_ids: tuple[str, ...] = (),
        data_dir: Path | None = None,
        raft_election_timeout_ms: int | None = None,
        read_consistency: str | None = None,
        follower_reads: bool | None = None,
        raft_timing: RaftTiming = TEST_RAFT_TIMING,
    ) -> None:
        # One _free_ports() call for every node, extra ones included: separate calls can
        # hand out a port that an earlier call already released to another node.
        all_ids = (*NODE_IDS, *extra_node_ids)
        ports = _free_ports(2 * len(all_ids))
        self.tcp = {nid: ports[i] for i, nid in enumerate(all_ids)}
        self.grpc = {nid: ports[i + len(all_ids)] for i, nid in enumerate(all_ids)}
        self.election_algo = election_algo
        self.write_mode = write_mode
        # Restarts then exercise the persisted ledger, term and vote (in-memory nodes forget them).
        self.data_dir = data_dir
        # Raft timing (TEST_RAFT_TIMING unless a test measures timing); a given
        # raft_election_timeout_ms replaces its T_min alone.
        self.raft_timing = raft_timing
        self.raft_election_timeout_ms = raft_election_timeout_ms
        # "lease" (the default) or "readindex"; None: the config default.
        self.read_consistency = read_consistency
        self.follower_reads = follower_reads  # None: the config default (on)
        self.faults = FaultInjector({f"127.0.0.1:{self.grpc[nid]}": nid for nid in NODE_IDS})
        self.nodes: dict[str, MiniRedisNode] = {}
        self.max_concurrent_primaries = 0
        self.seen_write_authorized: set[str] = set()  # nodes the sampler has seen accept writes
        self.overlap_seconds = 0.0  # sampled time with more than one write-authorized primary
        self.same_epoch_overlap = False  # two authorized primaries sharing one epoch: never allowed
        self._monitor: asyncio.Task[None] | None = None
        self._started: set[str] = set()  # node ids started at least once

    def config(self, node_id: str) -> NodeConfig:
        is_primary = node_id == "node-a"
        overrides: dict[str, Any] = self.raft_overrides()
        if self.read_consistency is not None:
            overrides["read_consistency"] = self.read_consistency
        if self.follower_reads is not None:
            overrides["follower_reads"] = self.follower_reads
        return NodeConfig(
            node_id=node_id,
            host="127.0.0.1",
            port=self.tcp[node_id],
            grpc_port=self.grpc[node_id],
            role="primary" if is_primary else "replica",
            replica_of=[f"127.0.0.1:{self.grpc[o]}" for o in NODE_IDS if o != node_id] if is_primary else [],
            primary_address=None if is_primary else f"127.0.0.1:{self.grpc['node-a']}",
            primary_node_id=None if is_primary else "node-a",
            peers={
                o: PeerEndpoint(o, f"127.0.0.1:{self.grpc[o]}", f"127.0.0.1:{self.tcp[o]}")
                for o in NODE_IDS
                if o != node_id
            },
            write_mode=self.write_mode,
            election_algo=self.election_algo,
            reconcile_interval_seconds=0.2,
            rpc_filter=self.faults.filter_for(node_id),
            data_dir=str(self.data_dir / node_id) if self.data_dir is not None else None,
            **overrides,
        )

    def raft_overrides(self) -> dict[str, int | None]:
        """The Raft timing every node of this cluster is configured with."""
        timing = self.raft_timing
        return {
            "raft_election_timeout_ms": self.raft_election_timeout_ms or timing.election_timeout_ms,
            "raft_heartbeat_ms": timing.heartbeat_ms,
            "raft_drift_margin_ms": timing.drift_margin_ms,
            "raft_first_election_timeout_ms": timing.first_election_timeout_ms,
        }

    async def start(self, *node_ids: str) -> None:
        restarted = [nid for nid in node_ids if nid in self._started]
        if restarted and self.data_dir is None and self.election_algo == "raft":
            raise AssertionError(
                f"restarting {restarted} without a data dir: an in-memory Raft node forgets its "
                "term and vote, which is unsafe (pass data_dir=tmp_path)"
            )
        for attempt in range(1, PORT_ATTEMPTS + 1):
            new = {nid: MiniRedisNode(self.config(nid)) for nid in node_ids}
            self.nodes.update(new)
            results = await asyncio.gather(*(node.start() for node in new.values()), return_exceptions=True)
            errors = {nid: r for nid, r in zip(new, results, strict=True) if isinstance(r, BaseException)}
            if not errors:
                self._started.update(node_ids)
                break
            # Undo the whole group: every node of it is rebuilt from the (new) config.
            for nid in new:
                self.nodes.pop(nid, None)
            await asyncio.gather(*(node.stop() for node in new.values()), return_exceptions=True)
            conflicts = [nid for nid, exc in errors.items() if _is_port_conflict(exc)]
            if (
                attempt == PORT_ATTEMPTS
                or len(conflicts) < len(errors)
                or not all(self._can_move(nid) for nid in conflicts)
            ):
                error = next(iter(errors.values()))
                error.add_note(
                    f"LocalCluster.start gave up on attempt {attempt}/{PORT_ATTEMPTS}: "
                    f"errors={ {nid: repr(e) for nid, e in errors.items()} }, conflicts={conflicts}, "
                    f"movable={ {nid: self._can_move(nid) for nid in conflicts} }"
                )
                raise error
            for nid in conflicts:
                self._move_to_new_ports(nid)
        if self._monitor is None:
            self._monitor = asyncio.create_task(self._watch_primaries())

    def _can_move(self, node_id: str) -> bool:
        """Only a node's first start may move it, and only while no running node was
        configured with its ports: after a start, peers may know it by gossip too."""
        if node_id in self._started:
            return False
        ports = re.compile(rf"127\.0\.0\.1:({self.tcp[node_id]}|{self.grpc[node_id]})(?!\d)")
        return not any(ports.search(repr(node._config)) for node in self.nodes.values())

    def _move_to_new_ports(self, node_id: str) -> None:
        old_grpc = f"127.0.0.1:{self.grpc[node_id]}"
        assigned = {*self.tcp.values(), *self.grpc.values()}
        self.tcp[node_id], self.grpc[node_id] = _free_ports(2, exclude=assigned)
        self.faults.readdress(old_grpc, f"127.0.0.1:{self.grpc[node_id]}")

    async def stop(self, node_id: str) -> None:
        await self.nodes.pop(node_id).stop()

    async def close(self) -> None:
        if self._monitor is not None:
            self._monitor.cancel()
            await asyncio.gather(self._monitor, return_exceptions=True)
        results = await asyncio.gather(*(node.stop() for node in self.nodes.values()), return_exceptions=True)
        self.nodes.clear()
        errors = [r for r in results if isinstance(r, BaseException)]
        assert not errors, f"node shutdown failed: {errors!r}"

    def write_authorized(self) -> list[str]:
        """Nodes that would currently admit a client write as primary."""
        return [
            nid
            for nid, node in self.nodes.items()
            if node.election.role == "primary"
            and node.dispatcher.writes_enabled
            and node.write_gate.can_serve_writes
        ]

    async def _watch_primaries(self) -> None:
        loop = asyncio.get_running_loop()
        last = loop.time()
        while True:
            authorized = self.write_authorized()
            now = loop.time()
            self.max_concurrent_primaries = max(self.max_concurrent_primaries, len(authorized))
            self.seen_write_authorized.update(authorized)
            if len(authorized) > 1:
                self.overlap_seconds += now - last
                epochs = [self.nodes[n].election.election_epoch for n in authorized]
                self.same_epoch_overlap |= len(set(epochs)) < len(epochs)
            last = now
            await asyncio.sleep(0.01)

    def primaries(self) -> list[str]:
        return [nid for nid, node in self.nodes.items() if node.election.role == "primary"]

    def follows(self, node_id: str, leader_id: str) -> bool:
        node, leader = self.nodes.get(node_id), self.nodes.get(leader_id)
        return (
            node is not None
            and leader is not None
            and node.election.role == "replica"
            and node.election.current_primary_id == leader_id
            and node.election.election_epoch == leader.election.election_epoch
        )

    def in_sync(self, node_id: str, leader_id: str) -> bool:
        if not self.follows(node_id, leader_id):
            return False
        mine = self.nodes[node_id].progress.snapshot()
        theirs = self.nodes[leader_id].progress.snapshot()
        return not mine.gap_detected and (mine.epoch, mine.last_applied_sequence, mine.history_digest) == (
            theirs.epoch,
            theirs.last_applied_sequence,
            theirs.history_digest,
        )

    async def command(self, node_id: str, *args: str, timeout: float = 5) -> bytes:
        reader, writer = await asyncio.open_connection("127.0.0.1", self.tcp[node_id])
        try:
            writer.write(
                f"*{len(args)}\r\n".encode()
                + b"".join(f"${len(a.encode())}\r\n".encode() + a.encode() + b"\r\n" for a in args)
            )
            await writer.drain()
            header = await asyncio.wait_for(reader.readline(), timeout=timeout)
            if header.startswith(b"$") and header != b"$-1\r\n":
                body = await asyncio.wait_for(reader.readexactly(int(header[1:-2]) + 2), timeout=timeout)
                return body[:-2]
            return header.rstrip(b"\r\n")
        finally:
            writer.close()

    async def staleness(self, node_id: str) -> dict:
        reply = await self.command(node_id, "STALENESS")
        assert not reply.startswith(b"-"), reply
        return {entry["node_id"]: entry for entry in json.loads(reply)["nodes"]}


@pytest.fixture
async def cluster_factory():
    clusters: list[LocalCluster] = []

    def _make(**kwargs) -> LocalCluster:
        cluster = LocalCluster(**kwargs)
        clusters.append(cluster)
        return cluster

    yield _make
    for cluster in clusters:
        await cluster.close()


VOTE_RPCS = {"PreVote", "RequestVote"}


def election_bound(cluster: LocalCluster, node_id: str) -> float:
    """Time for a leader to be elected under Raft, from *node_id*'s config: three election
    rounds (each at most T_min of stickiness plus a timeout of up to T_max = 2 * T_min) plus
    1.5 s for stalls and sync: 3 * (T_min + T_max) + 1.5 s (15 s at the production T_min,
    37.5 s at TEST_RAFT_TIMING's)."""
    t_min = cluster.config(node_id).raft_election_timeout_ms / 1000
    return 3 * (t_min + 2 * t_min) + 1.5


def election_scale(cluster: Any) -> float:
    """How much longer this cluster's elections take than with the production T_min: a
    wait written for the production timing (e.g. steer_election's timeout) is scaled by
    it. 1 for a cluster without a config (a scripted fake)."""
    config = getattr(cluster, "config", None)
    if config is None:
        return 1.0
    t_min = config(NODE_IDS[0]).raft_election_timeout_ms
    return max(1.0, t_min / PRODUCTION_RAFT_TIMING.election_timeout_ms)


async def steer_election(
    cluster: LocalCluster, winner: str, timeout: float = 15, followers: list[str] | None = None
) -> None:
    """Wait until *winner* leads and every running node follows it (and, under Raft, has
    synced from it). Under Raft, only
    *winner* may campaign meanwhile (the others' vote requests are dropped), so a test
    that needs a known leader gets it without depending on timeouts. Bully and Ring
    send no PreVote/RequestVote, so for them this only waits. *followers* defaults to
    every other running node. *timeout* is for the production timing, scaled by
    election_scale (the winner may have to wait out its own election timeout)."""
    timeout *= election_scale(cluster)
    losers = [(n, t) for n in cluster.nodes if n != winner for t in cluster.faults.node_ids()]
    for source, target in losers:
        cluster.faults.block(source, target, VOTE_RPCS)
    try:
        await _wait_until_or_dump(
            cluster,
            lambda: (
                cluster.primaries() == [winner]
                and cluster.nodes[winner].dispatcher.writes_enabled  # Raft log: its NOOP is applied
                and all(
                    cluster.follows(n, winner) and _synced_epoch(cluster, n, winner)
                    for n in (followers if followers is not None else cluster.nodes)
                    if n != winner
                )
            ),
            timeout,
            f"{winner} leads and every running node follows it",
        )
    finally:
        for source, target in losers:
            cluster.faults.unblock(source, target, VOTE_RPCS)


# A write refused with one of these replies was refused by the admission gate before
# anything was replicated, logged or applied (WritePath.refusal, checked in plan()
# under the commit lock, and in EXEC before the transaction starts), so it is safe to
# send again. Every other reply, including quorum failures, lost connections and
# timeouts (item (a): maybe applied), is returned to the test as it is.
NOT_PRIMARY = b"-ERR node is not primary"  # Bully and Ring
# A Raft log node redirects instead (P6, miniredis.redirect).
NOT_LEADER = (
    b"-LEADER ",
    b"-TRYAGAIN no leader elected yet",
    b"-TRYAGAIN leader not ready yet",
    b"-TRYAGAIN node is shutting down",
)


REFUSED = (b"-ERR", *NOT_LEADER)  # a refused write, on any election algorithm


def refused_not_leader(reply: bytes) -> bool:
    """The write was refused because this node is not the ready leader (nothing applied)."""
    return reply == NOT_PRIMARY or reply.startswith(NOT_LEADER)


RESTEER_LIMIT = 3  # more than this in one test is leadership churn: fail, do not retry


def _lease(core: object) -> str:
    deadline = getattr(core, "lease_deadline", None)
    if deadline is None:
        return "n/a"  # Bully/Ring: no lease
    left = deadline - time.monotonic()  # RaftElection's clock
    if getattr(core, "role", None) != "leader":
        return "none (not leader)"
    return f"valid {left:.2f}s left" if left > 0 else f"expired {-left:.2f}s ago"


def election_state(cluster: LocalCluster) -> str:
    """Each running node's term, role, vote, lease, log positions and whether it serves
    writes: what a timed-out wait (election, or one inside a test) needs to be diagnosed."""
    lines = []
    for node_id, node in sorted(cluster.nodes.items()):
        election = node.election
        core = getattr(election, "core", None)
        log = getattr(election, "node_log", None)
        lines.append(
            f"  {node_id}: term={getattr(core, 'term', election.election_epoch)} role={election.role} "
            f"voted_for={getattr(core, 'voted_for', None)} leader={election.current_primary_id} "
            f"lease={_lease(core)} "
            f"last_log={log.last() if log is not None else None} "
            f"commit={log.commit if log is not None else None} "
            f"applied={log.applied if log is not None else None} "
            f"writes_enabled={node.dispatcher.writes_enabled}"
        )
    return "\n".join(lines)


async def _wait_until_or_dump(
    cluster: LocalCluster, predicate: Callable[[], bool], timeout: float, message: str
) -> None:
    try:
        await _wait_until(predicate, timeout, message)
    except AssertionError as exc:
        raise AssertionError(f"{exc}\n{election_state(cluster)}") from None


async def wait_for_or_dump(
    cluster: LocalCluster, awaitable: Awaitable[_T], timeout: float, message: str
) -> _T:
    """``asyncio.wait_for`` that, on timeout, fails with every node's election state."""
    try:
        return await asyncio.wait_for(awaitable, timeout)
    except TimeoutError:
        raise AssertionError(f"{message}: not within {timeout}s\n{election_state(cluster)}") from None


async def assert_one_primary_observed(
    cluster: LocalCluster, leader: str | None = None, timeout: float = 10
) -> None:
    """The background sampler's safety check, without its observation race.

    The sampler polls every 10 ms and counts a node only while it is primary *and* its
    write gate is open; under the Raft log the gate opens only once the term's NOOP is
    applied. A test that asserts right after an election can get there before any sample
    caught a leader with its gate open (CI run 52517185381: ``assert 0 == 1``, with the new
    leader's ``SET`` already answered ``+OK``). Strict first: never more than one at once.
    Then wait (bounded, each node's state on timeout) until the sampler has seen *leader*
    (default: the current primary) accept writes, and require exactly one."""
    assert cluster.max_concurrent_primaries <= 1, (
        f"{cluster.max_concurrent_primaries} write-authorized primaries at once"
    )

    def observed() -> bool:
        candidates = [leader] if leader is not None else cluster.primaries()
        return any(n in cluster.seen_write_authorized for n in candidates)

    await _wait_until_or_dump(cluster, observed, timeout, "the sampler observes the leader accepting writes")
    assert cluster.max_concurrent_primaries == 1


async def resteer(cluster: LocalCluster, node: str, reason: str, followers: list[str] | None = None) -> None:
    """Steer *node* back in as leader after it refused a write as not primary (its lease
    ran out during an event-loop stall, so it stepped down). Each re-steer is logged
    with the node, its term and the step-down reason, and counted per cluster; the
    test fails on the (RESTEER_LIMIT + 1)th."""
    state = cluster.__dict__.setdefault("_resteers", {"lock": asyncio.Lock(), "log": []})
    async with state["lock"]:
        if cluster.primaries() == [node] and cluster.nodes[node].dispatcher.writes_enabled:
            return  # a concurrent writer already steered it back
        election = cluster.nodes[node].election
        core = getattr(election, "core", None)
        entry = (node, election.election_epoch, getattr(core, "reason", "") or "?", reason)
        state["log"].append(entry)
        logger.warning("re-steer %d: %s (term %s) stepped down: %s; %s", len(state["log"]), *entry)
        if len(state["log"]) > RESTEER_LIMIT:
            raise AssertionError(
                f"leadership churn: {len(state['log'])} re-steers in one test: {state['log']}"
            )
        await steer_election(cluster, node, followers=followers)


async def leader_write(
    cluster: LocalCluster, node: str, *args: str, followers: list[str] | None = None
) -> bytes:
    """Send a write to *node*, the leader the test steered in. Retried only after
    a not-leader refusal (nothing applied), with *node* steered back in first."""
    for _ in range(RESTEER_LIMIT + 1):
        reply = await cluster.command(node, *args)
        if not refused_not_leader(reply):
            return reply
        await resteer(cluster, node, f"{' '.join(args[:2])} refused: not primary", followers)
    raise AssertionError(f"{node} still refuses {args[:2]} as not primary after re-steering")


OUTCOME_UNKNOWN = b"-ERR write outcome unknown"
SETUP_ATTEMPTS = 6
# A 4.5 s lease for Raft tests whose assertions need one stable leader: with the default
# (1 s) a loaded runner can stall the leader past its lease and it steps down mid-test
# (CI runs 52604547982, windows py3.11, and 52690729000, windows py3.13). The
# configured primary's first timeout is 20-40% of this.
STEADY_LEADER_TIMEOUT_MS = 5000


async def setup_write(
    cluster: LocalCluster, node: str, *args: str, followers: list[str] | None = None
) -> bytes:
    """Put data in place for a test that does not test the write itself (Raft log, quorum
    mode): SET, DEL or EXPIRE sent through a client session (SESSION OPEN, then REQ), so a
    write whose outcome is unknown (the leader's lease ran out under load while it was in
    flight: "-ERR write outcome unknown (the leader stepped down)", CI run 52690729000)
    is retried with the same seq and applied once. A not-leader refusal (nothing applied)
    is retried on *node* after steering it back in, as in leader_write. Returns the
    write's final reply; a test that checks write replies sends its writes directly."""
    client: str | None = None
    for _ in range(SETUP_ATTEMPTS):
        if client is None:  # an unknown SESSION OPEN leaves an unused session: open another
            reply = await cluster.command(node, "SESSION", "OPEN")
            if not reply.startswith(b"-"):
                client = reply.decode()
                continue
        else:
            reply = await cluster.command(node, "REQ", client, "1", "0", *args)
            if not reply.startswith((OUTCOME_UNKNOWN, *NOT_LEADER)):
                return reply
        if refused_not_leader(reply):
            await resteer(cluster, node, f"setup {' '.join(args[:2])} refused: not leader", followers)
        elif not reply.startswith(OUTCOME_UNKNOWN):
            raise AssertionError(f"setup write {args[:2]} on {node}: {reply!r}")
    raise AssertionError(f"setup write {args[:2]} on {node} not answered after {SETUP_ATTEMPTS} attempts")


def _synced_epoch(cluster: LocalCluster, node_id: str, leader_id: str) -> bool:
    """A Raft follower reports the leader's epoch once its first sync from it is done."""
    if cluster.election_algo != "raft":
        return True
    mine = cluster.nodes[node_id].progress.snapshot().epoch
    return mine == cluster.nodes[leader_id].progress.snapshot().epoch


async def _bootstrap(cluster: LocalCluster) -> None:
    await cluster.start(*NODE_IDS)
    await steer_election(cluster, "node-a", timeout=10)


# ──────────────────────────────────────────────────────────────────────
# Integration tests
# ──────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("election_algo", ["raft", "bully", "ring"])
async def test_fresh_bootstrap_initial_primary(cluster_factory, election_algo: str) -> None:
    cluster = cluster_factory(election_algo=election_algo)
    await _bootstrap(cluster)

    leader_epoch = cluster.nodes["node-a"].election.election_epoch
    assert leader_epoch >= 1, "bootstrap must establish a real epoch, not epoch 0"
    assert await leader_write(cluster, "node-a", "SET", "boot", "1") == b"+OK"
    await _wait_until(
        lambda: (
            cluster.in_sync("node-b", "node-a")
            and cluster.in_sync("node-c", "node-a")
            # the Raft log's term starts with its NOOP (entry 1)
            and cluster.nodes["node-a"].progress.snapshot().last_applied_sequence
            == (2 if election_algo == "raft" else 1)
        ),
        timeout=5,
        message="bootstrap write replicated",
    )
    assert await cluster.command("node-b", "SET", "x", "y") != b"+OK"
    await assert_one_primary_observed(cluster)


async def test_harness_moves_a_node_off_a_port_taken_before_its_first_start(cluster_factory) -> None:
    cluster = cluster_factory()
    taken = cluster.tcp["node-b"]
    squatter = socket.socket()
    squatter.bind(("127.0.0.1", taken))
    squatter.listen()
    try:
        await _bootstrap(cluster)
    finally:
        squatter.close()
    assert cluster.tcp["node-b"] != taken
    assert await cluster.command("node-b", "PING") == b"+PONG"


async def test_start_with_port_retry_starts_again_on_fresh_ports_after_a_bind_conflict() -> None:
    """Hand-wired harnesses (test_split_brain, test_election, test_election_comparison,
    test_mutex_integration) start through start_with_port_retry."""
    squatter = socket.socket()
    squatter.bind(("127.0.0.1", 0))
    squatter.listen()
    taken = squatter.getsockname()[1]
    tried: list[int] = []

    async def setup() -> asyncio.Server:
        tried.append(taken if not tried else _free_ports(1)[0])
        return await asyncio.start_server(lambda r, w: None, "127.0.0.1", tried[-1])

    try:
        server = await start_with_port_retry(setup)
    finally:
        squatter.close()
    server.close()
    await server.wait_closed()
    assert tried[0] == taken and len(tried) == 2


async def test_start_with_port_retry_does_not_retry_other_errors() -> None:
    calls = 0

    async def setup() -> None:
        nonlocal calls
        calls += 1
        raise ValueError("not a port conflict")

    with pytest.raises(ValueError):
        await start_with_port_retry(setup)
    assert calls == 1


class _ScriptedCluster:
    """Replies from a script; just enough cluster for leader_write and resteer."""

    def __init__(self, replies: list[bytes]) -> None:
        self.replies = replies
        self.sent = 0
        self.nodes = {"node-a": _ScriptedNode()}

    async def command(self, node_id: str, *args: str) -> bytes:
        self.sent += 1
        return self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]

    def primaries(self) -> list[str]:
        return []


class _ScriptedNode:
    class election:  # noqa: N801
        election_epoch = 4
        core = None

    class dispatcher:  # noqa: N801
        writes_enabled = False


@pytest.mark.parametrize(
    "reply",
    [
        b"-ERR quorum not reached, write not applied",
        b"-ERR minority partition, refusing writes",
        b"-ERR write applied but not durable: fsync failed",
        b"-READONLY node is not primary",
    ],
)
async def test_leader_write_returns_every_other_reply_without_retrying(monkeypatch, reply: bytes) -> None:
    async def no_steer(*args, **kwargs) -> None:
        raise AssertionError("must not re-steer")

    monkeypatch.setattr(sys.modules[__name__], "steer_election", no_steer)
    cluster = _ScriptedCluster([reply])
    assert await leader_write(cluster, "node-a", "SET", "k", "v") == reply
    assert cluster.sent == 1


@pytest.mark.parametrize(
    "refusal",
    [
        NOT_PRIMARY,
        b"-LEADER node-b 127.0.0.1:6381",
        b"-TRYAGAIN no leader elected yet",
        b"-TRYAGAIN leader not ready yet",
    ],
)
async def test_leader_write_resteers_on_not_primary_and_fails_on_churn(monkeypatch, caplog, refusal) -> None:
    steered: list[str] = []

    async def steer(cluster, node, **kwargs) -> None:
        steered.append(node)

    monkeypatch.setattr(sys.modules[__name__], "steer_election", steer)
    cluster = _ScriptedCluster([refusal, refusal, b"+OK"])
    with caplog.at_level(logging.WARNING, logger=__name__):
        assert await leader_write(cluster, "node-a", "SET", "k", "v") == b"+OK"
    assert steered == ["node-a", "node-a"] and cluster.sent == 3
    assert "re-steer 2: node-a (term 4) stepped down" in caplog.text

    churn = _ScriptedCluster([refusal])
    with pytest.raises(AssertionError, match="leadership churn: 4 re-steers"):
        for _ in range(3):
            await leader_write(churn, "node-a", "SET", "k", str(_))


async def test_leader_write_surfaces_an_outcome_unknown_reply_and_never_resends(monkeypatch) -> None:
    """P5: only "not primary" (nothing applied) is retried; "write outcome unknown" may
    still be committed, so the helper returns it after one send."""

    async def steer(cluster, node, **kwargs) -> None:
        raise AssertionError("no re-steer for an outcome-unknown reply")

    monkeypatch.setattr(sys.modules[__name__], "steer_election", steer)
    unknown = b"-ERR write outcome unknown (not committed within 2s)"
    cluster = _ScriptedCluster([unknown, b"+OK"])
    assert await leader_write(cluster, "node-a", "SET", "k", "v") == unknown
    assert cluster.sent == 1


class _RecordingCluster(_ScriptedCluster):
    def __init__(self, replies: list[bytes]) -> None:
        super().__init__(replies)
        self.commands: list[tuple[str, ...]] = []

    async def command(self, node_id: str, *args: str) -> bytes:
        self.commands.append(args)
        return await super().command(node_id, *args)


async def test_setup_write_retries_an_unknown_outcome_with_the_same_request(monkeypatch) -> None:
    """CI run 52690729000: a setup write whose outcome is unknown (lease step-down) is
    sent again as the same REQ (same client id and seq), after a not-leader refusal re-
    steers the node; an unknown SESSION OPEN is followed by a new one. Any other reply
    is the test's to check; a refused SESSION OPEN fails the setup."""
    steered: list[str] = []

    async def steer(cluster, node, **kwargs) -> None:
        steered.append(node)

    monkeypatch.setattr(sys.modules[__name__], "steer_election", steer)
    unknown = b"-ERR write outcome unknown (the leader stepped down)"
    cluster = _RecordingCluster([unknown, b"4.7", unknown, b"-TRYAGAIN no leader elected yet", b"+OK"])
    assert await setup_write(cluster, "node-a", "SET", "k", "v") == b"+OK"
    req = ("REQ", "4.7", "1", "0", "SET", "k", "v")
    assert cluster.commands == [("SESSION", "OPEN"), ("SESSION", "OPEN"), req, req, req]
    assert steered == ["node-a"]

    expired = _ScriptedCluster([b"4.8", b"-ERR session expired"])
    assert await setup_write(expired, "node-a", "SET", "k", "v") == b"-ERR session expired", "for the test"
    with pytest.raises(AssertionError, match="setup write"):
        await setup_write(
            _ScriptedCluster([b"-ERR sessions require the Raft log"]), "node-a", "SET", "k", "v"
        )


async def test_leader_write_steers_a_stepped_down_leader_back_in(cluster_factory) -> None:
    cluster = cluster_factory()
    await _bootstrap(cluster)
    node_a = cluster.nodes["node-a"]
    node_a.election.observe_higher_epoch(node_a.election.election_epoch + 1)  # steps down at once
    assert refused_not_leader(await cluster.command("node-a", "SET", "k", "v"))
    assert await leader_write(cluster, "node-a", "SET", "k", "v") == b"+OK"
    assert len(cluster._resteers["log"]) == 1
    assert cluster.primaries() == ["node-a"]
    await assert_one_primary_observed(cluster, "node-a")


async def test_isolated_configured_primary_never_self_promotes(cluster_factory) -> None:
    cluster = cluster_factory()
    await cluster.start("node-a")
    # Absence check: give the node several discovery rounds to misbehave.
    for _ in range(30):
        await asyncio.sleep(0.05)
        assert cluster.nodes["node-a"].election.role == "replica"
    assert (await cluster.command("node-a", "SET", "k", "v")).startswith(REFUSED)

    await cluster.start("node-b")
    await steer_election(cluster, "node-a", timeout=10)  # once a majority is reachable
    await assert_one_primary_observed(cluster, "node-a")


@pytest.mark.parametrize(
    "election_algo,write_mode",
    [
        ("raft", "async"),
        ("raft", "quorum"),
        ("bully", "async"),
        pytest.param(
            "ring",
            "async",
            marks=pytest.mark.xfail(
                strict=False,
                reason="item (r), flaky ~3% (2 of 60 with a data dir, P4): the restarted node sometimes runs "
                "its own ring election and ends one epoch above the failover epoch; not item (b), "
                "which is fixed. Ring is a lab mode",
            ),
        ),
        ("bully", "quorum"),
        pytest.param(
            "ring",
            "quorum",
            marks=pytest.mark.xfail(
                strict=False,
                reason="item (r), flaky ~3% (2 of 60 with a data dir, P4): the restarted node sometimes runs "
                "its own ring election and ends one epoch above the failover epoch; not item (b), "
                "which is fixed. Ring is a lab mode",
            ),
        ),
    ],
)
async def test_old_primary_restart_rejoins_as_replica_and_catches_up(
    cluster_factory, tmp_path: Path, election_algo: str, write_mode: str
) -> None:
    """The Docker reproduction: failover to node-c, then restart node-a."""
    cluster = cluster_factory(
        election_algo=election_algo, write_mode=write_mode, data_dir=tmp_path
    )  # restarts (B)
    await _bootstrap(cluster)
    assert await leader_write(cluster, "node-a", "SET", "before", "failover") == b"+OK"
    await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 5, "pre-failover write replicated")
    initial_epoch = cluster.nodes["node-a"].election.election_epoch

    # 2. Primary failover.
    await cluster.stop("node-a")
    await steer_election(cluster, "node-c")
    failover_epoch = cluster.nodes["node-c"].election.election_epoch
    assert failover_epoch > initial_epoch

    # 3. Writes after failover replicate to node-b.
    assert await leader_write(cluster, "node-c", "SET", "after", "failover") == b"+OK"
    await _wait_until(lambda: cluster.in_sync("node-b", "node-c"), 5, "post-failover write on node-b")
    assert await cluster.command("node-b", "GET", "after") == b"failover"
    report = await cluster.staleness("node-c")
    assert report["node-b"]["status"] == "IN_SYNC"
    assert report["node-a"]["status"] == "UNREACHABLE"

    # 4-6. Restart node-a: no competing primary; it adopts node-c's epoch and data.
    await cluster.start("node-a")
    await _wait_until(lambda: cluster.in_sync("node-a", "node-c"), 10, "node-a follows node-c and catches up")
    assert cluster.primaries() == ["node-c"]
    assert cluster.nodes["node-a"].election.election_epoch == failover_epoch
    assert await cluster.command("node-a", "GET", "before") == b"failover"
    assert await cluster.command("node-a", "GET", "after") == b"failover"

    # 7. The returning node cannot accept primary writes.
    assert (await cluster.command("node-a", "SET", "after", "conflict")).startswith(REFUSED)
    assert await cluster.command("node-c", "GET", "after") == b"failover"

    # Replication resumes to the rejoined node. Under the Raft log the term's NOOP is
    # its entry 1, so the two writes of this term are entries 2 and 3.
    writes = 3 if election_algo == "raft" else 2
    assert await leader_write(cluster, "node-c", "SET", "resumed", "yes") == b"+OK"
    await _wait_until(
        lambda: (
            cluster.in_sync("node-a", "node-c")
            and cluster.in_sync("node-b", "node-c")
            and cluster.nodes["node-c"].progress.snapshot().last_applied_sequence == writes
        ),
        timeout=10,
        message="replication resumes to every replica",
    )
    assert await cluster.command("node-a", "GET", "resumed") == b"yes"

    # 8. STALENESS reflects real progress, digests included.
    report = await cluster.staleness("node-c")
    leader_digest = report["node-c"]["history_digest"]
    for node_id in ("node-a", "node-b"):
        assert report[node_id]["status"] == "IN_SYNC", report[node_id]
        assert report[node_id]["epoch"] == failover_epoch
        assert report[node_id]["last_applied_sequence"] == writes
        assert report[node_id]["history_digest"] == leader_digest
    await assert_one_primary_observed(cluster)


@pytest.mark.parametrize("data", ["kept", "lost"])
async def test_fast_restart_before_failure_detection(cluster_factory, tmp_path: Path, data: str) -> None:
    """The leader restarts before its followers time out. It restarts as a follower and
    leads again only by winning a new term. With its data kept it may win (it holds the
    write); with its write log lost (term and vote kept) it is behind and cannot."""
    cluster = cluster_factory(data_dir=tmp_path)  # restarts (B)
    await _bootstrap(cluster)
    assert await leader_write(cluster, "node-a", "SET", "durable", "1") == b"+OK"
    await _wait_until(
        lambda: cluster.in_sync("node-b", "node-a") and cluster.in_sync("node-c", "node-a"),
        5,
        "write replicated",
    )
    term_before = cluster.nodes["node-b"].election.election_epoch

    await cluster.stop("node-a")
    if data == "lost":
        for item in (tmp_path / "node-a").iterdir():
            if item.name != "raft_state.json":
                shutil.rmtree(item) if item.is_dir() else item.unlink()
    await cluster.start("node-a")  # well inside the followers' election timeout

    deadline = election_bound(cluster, "node-b")

    def settled() -> bool:
        leaders = cluster.primaries()
        if len(leaders) != 1:
            return False
        leader = leaders[0]
        return cluster.nodes[leader].election.election_epoch > term_before and all(
            cluster.in_sync(n, leader) for n in NODE_IDS if n != leader
        )

    await _wait_until(settled, deadline, "one leader in a new term, every node in sync with it")
    if data == "lost":
        assert cluster.primaries() != ["node-a"], "a node that lost acknowledged writes was elected"
    for node_id in NODE_IDS:
        assert await cluster.command(node_id, "GET", "durable") == b"1"
    await assert_one_primary_observed(cluster)


async def test_rejoin_under_rpc_failures_reports_honestly(cluster_factory, tmp_path: Path) -> None:
    """Temporary RPC failures neither promote the stale node nor fake synchronization."""
    cluster = cluster_factory(data_dir=tmp_path)  # restarts (B)
    await _bootstrap(cluster)
    assert await leader_write(cluster, "node-a", "SET", "before", "failover") == b"+OK"
    await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 5, "pre-failover write replicated")
    await cluster.stop("node-a")
    await steer_election(cluster, "node-c")
    # Cut node-a off before the write: a ReplicateWrite started while node-a is down would
    # otherwise reach it once it restarts on the same port (the filter is checked when a
    # call starts), and its persisted log is where term 2's first write continues.
    cluster.faults.isolate("node-a")
    assert await leader_write(cluster, "node-c", "SET", "k", "v", followers=["node-b"]) == b"+OK"

    # Restart node-a fully cut off from the cluster.
    await cluster.start("node-a")
    for _ in range(30):
        await asyncio.sleep(0.05)
        assert cluster.nodes["node-a"].election.role == "replica"
    assert (await cluster.command("node-a", "SET", "k", "conflict")).startswith(REFUSED)
    report = await cluster.staleness("node-c")
    assert report["node-a"]["status"] == "UNREACHABLE"

    # Partially heal: node-a can see the leader but cannot fetch its state
    # (neither a full snapshot nor a Merkle repair, nor the Raft log's entries).
    cluster.faults.heal()
    cluster.faults.isolate("node-a", rpcs={"SyncSnapshot", "MerkleBegin", "ReplicateWrite", "AppendEntries"})
    await _wait_until(lambda: cluster.follows("node-a", "node-c"), 10, "node-a follows node-c")
    await asyncio.sleep(0.5)
    report = await cluster.staleness("node-c")
    # Reachable now, but missing the post-failover write: never IN_SYNC.
    assert report["node-a"]["status"] not in ("IN_SYNC", "UNREACHABLE"), report["node-a"]
    store_a = cluster.nodes["node-a"].store
    assert store_a.get(b"before") == b"failover", "replayed from its own ledger"
    assert store_a.get(b"k") is None, "history not synced yet"
    # P6: it cannot apply up to the leader's read index, so it serves no stale read.
    assert (await cluster.command("node-a", "GET", "k")).startswith(b"-TRYAGAIN read not confirmed")
    assert not cluster.in_sync("node-a", "node-c")

    cluster.faults.heal()
    await _wait_until(lambda: cluster.in_sync("node-a", "node-c"), 10, "node-a catches up once RPCs recover")
    report = await cluster.staleness("node-c")
    assert report["node-a"]["status"] == "IN_SYNC"
    assert await cluster.command("node-a", "GET", "k") == b"v"
    assert await cluster.command("node-a", "GET", "before") == b"failover"
    await assert_one_primary_observed(cluster)


async def test_partitioned_primary_cannot_resume_after_heal(cluster_factory) -> None:
    """A primary cut off in a minority must follow the newer leader after the partition heals."""
    cluster = cluster_factory()
    await _bootstrap(cluster)
    cluster.faults.isolate("node-a")
    await steer_election(cluster, "node-c", followers=["node-b"])  # the majority side
    assert (await cluster.command("node-a", "SET", "k", "minority")).startswith(REFUSED)
    assert await leader_write(cluster, "node-c", "SET", "k", "majority", followers=["node-b"]) == b"+OK"

    cluster.faults.heal()
    await _wait_until(lambda: cluster.in_sync("node-a", "node-c"), 10, "old primary follows node-c")
    assert cluster.primaries() == ["node-c"]
    assert await cluster.command("node-a", "GET", "k") == b"majority"
    await assert_one_primary_observed(cluster)


@pytest.mark.parametrize("round_", range(5))
async def test_concurrent_startup_produces_single_primary(cluster_factory, round_: int) -> None:
    cluster = cluster_factory(election_algo=("bully", "bully", "ring", "raft", "raft")[round_])
    order = [NODE_IDS[(i + round_) % 3] for i in range(3)]
    await asyncio.gather(*(cluster.start(nid) for nid in order))
    await _wait_until(
        lambda: (
            len(cluster.primaries()) == 1
            and all(
                cluster.follows(n, cluster.primaries()[0]) for n in NODE_IDS if n != cluster.primaries()[0]
            )
        ),
        timeout=10,
        message="exactly one primary that every other node follows",
    )
    await assert_one_primary_observed(cluster, cluster.primaries()[0])


async def test_late_configured_primary_joins_elected_leader(cluster_factory) -> None:
    """If replicas elect a leader before node-a ever starts, node-a must follow it."""
    cluster = cluster_factory()
    await cluster.start("node-b", "node-c")
    await steer_election(cluster, "node-c")  # elected before the configured primary appears
    assert await leader_write(cluster, "node-c", "SET", "k", "v") == b"+OK"

    await cluster.start("node-a")
    await _wait_until(lambda: cluster.in_sync("node-a", "node-c"), 10, "late node-a follows node-c")
    assert cluster.primaries() == ["node-c"]
    assert await cluster.command("node-a", "GET", "k") == b"v"
    await assert_one_primary_observed(cluster)


async def test_replica_restart_rejoins_and_catches_up(cluster_factory, tmp_path: Path) -> None:
    cluster = cluster_factory(data_dir=tmp_path)  # restarts (B)
    await _bootstrap(cluster)
    assert await leader_write(cluster, "node-a", "SET", "k1", "v1") == b"+OK"
    await _wait_until(lambda: cluster.in_sync("node-b", "node-a"), 5, "k1 replicated")

    await cluster.stop("node-b")
    assert await leader_write(cluster, "node-a", "SET", "k2", "v2") == b"+OK"
    await cluster.start("node-b")
    await _wait_until(lambda: cluster.in_sync("node-b", "node-a"), 10, "restarted replica catches up")
    assert cluster.primaries() == ["node-a"]
    assert await cluster.command("node-b", "GET", "k1") == b"v1"
    assert await cluster.command("node-b", "GET", "k2") == b"v2"
    await assert_one_primary_observed(cluster)


async def test_replica_repairs_gap_stalled_lag_and_divergent_digest(cluster_factory) -> None:
    """Each repair trigger of the P4 reconciler re-syncs the replica from the leader.
    Bully (lab mode) keeps them; under Raft the log's consistency check replaces them
    (no gap or digest repair: test_append_entries.py, test_raft_log_cluster.py)."""
    cluster = cluster_factory(election_algo="bully")
    await _bootstrap(cluster)
    assert await leader_write(cluster, "node-a", "SET", "k1", "v1") == b"+OK"
    await _wait_until(lambda: cluster.in_sync("node-b", "node-a"), 5, "k1 replicated")

    # Gap: node-b misses seq 2, then receives seq 3.
    cluster.faults.block("node-a", "node-b", {"ReplicateWrite"})
    assert await leader_write(cluster, "node-a", "SET", "k2", "v2") == b"+OK"
    cluster.faults.heal()
    assert await leader_write(cluster, "node-a", "SET", "k3", "v3") == b"+OK"
    await _wait_until(lambda: cluster.in_sync("node-b", "node-a"), 10, "gap repaired")
    assert await cluster.command("node-b", "GET", "k2") == b"v2"

    # Stalled lag: node-b misses the last write and nothing follows it.
    cluster.faults.block("node-a", "node-b", {"ReplicateWrite"})
    assert await leader_write(cluster, "node-a", "SET", "k4", "v4") == b"+OK"
    assert not cluster.in_sync("node-b", "node-a"), "node-b must report its lag while blocked"
    # Lag alone is normal for async replication: no re-sync before it has
    # persisted for the stalled threshold (3 checks at 0.2 s).
    node_b_seq = cluster.nodes["node-b"].progress.snapshot().last_applied_sequence
    await asyncio.sleep(0.25)
    assert cluster.nodes["node-b"].progress.snapshot().last_applied_sequence == node_b_seq
    cluster.faults.heal()
    await _wait_until(lambda: cluster.in_sync("node-b", "node-a"), 10, "stalled lag repaired")
    assert await cluster.command("node-b", "GET", "k4") == b"v4"

    # Divergent digest at the same sequence.
    snap = cluster.nodes["node-c"].progress.snapshot()
    cluster.nodes["node-c"].progress.restore_from_snapshot(snap.epoch, snap.last_applied_sequence, "0" * 64)
    assert not cluster.in_sync("node-c", "node-a")
    await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 10, "divergent digest repaired")
    await assert_one_primary_observed(cluster)


@pytest.mark.parametrize("write_mode", ["async", "quorum"])
async def test_asymmetric_partition_fences_stale_primary(cluster_factory, write_mode: str) -> None:
    """Only the a<->c link fails: node-a still reaches node-b (a majority) while node-c is elected.

    This is the one case where two nodes are briefly write-authorized at once
    (in different epochs): node-a has no lease, and keeps its majority via
    node-b until it learns of node-c's epoch from node-b (a rejected write or
    the next reconciler survey). What is guaranteed and asserted here:
    - the two authorized primaries never share an epoch, and the overlap is bounded;
    - quorum mode: once node-b follows the newer epoch node-a commits nothing;
    - async mode: node-a may acknowledge writes in that window, but none of
      them reach the new leader and they are discarded when node-a rejoins.
    """
    cluster = cluster_factory(election_algo="bully", write_mode=write_mode)  # Raft: see below
    await _bootstrap(cluster)
    cluster.faults.cut("node-a", "node-c")
    await _wait_until(
        lambda: "node-c" in cluster.primaries() and cluster.follows("node-b", "node-c"),
        timeout=15,
        message="node-c elected with node-b's vote",
    )

    stale_acks: list[str] = []
    for i in range(20):
        if cluster.nodes["node-a"].election.role != "primary":
            break
        if await cluster.command("node-a", "SET", f"stale{i}", "x") == b"+OK":
            stale_acks.append(f"stale{i}")
        await asyncio.sleep(0.05)
    await _wait_until(lambda: "node-a" not in cluster.write_authorized(), 5, "stale primary fences itself")
    await _wait_until(
        lambda: cluster.nodes["node-a"].election.role == "replica", 5, "stale primary steps down"
    )
    if write_mode == "quorum":
        assert stale_acks == [], "a minority-epoch primary must not commit quorum writes"

    cluster.faults.heal()
    await _wait_until(lambda: cluster.in_sync("node-a", "node-c"), 10, "node-a follows node-c after heal")
    assert cluster.primaries() == ["node-c"]
    for key in stale_acks:
        assert await cluster.command("node-c", "GET", key) == b"$-1", "stale write must not reach the leader"
        assert await cluster.command("node-a", "GET", key) == b"$-1", "stale write discarded on rejoin"
    assert not cluster.same_epoch_overlap
    assert cluster.overlap_seconds < 3.0, cluster.overlap_seconds


async def test_rejoin_converges_after_write_burst(cluster_factory, tmp_path: Path) -> None:
    """Concurrent writes during rejoin cause gaps; the replica converges once they stop."""
    cluster = cluster_factory(data_dir=tmp_path)  # restarts (B)
    await _bootstrap(cluster)
    await cluster.stop("node-a")
    await steer_election(cluster, "node-c")

    async def burst() -> list[str]:
        keys = []
        for i in range(60):
            key = f"burst{i}"
            if await cluster.command("node-c", "SET", key, str(i)) == b"+OK":
                keys.append(key)
            await asyncio.sleep(0.02)
        return keys

    writer = asyncio.create_task(burst())
    await cluster.start("node-a")
    keys = await writer
    assert len(keys) == 60
    await _wait_until(
        lambda: cluster.in_sync("node-a", "node-c") and cluster.in_sync("node-b", "node-c"),
        15,
        "replicas converge after the burst",
    )
    for i, key in enumerate(keys):
        assert await cluster.command("node-a", "GET", key) == str(i).encode()
    await assert_one_primary_observed(cluster)


async def test_ring_concurrent_circuits_never_lower_the_epoch() -> None:
    """Two initiators complete two circuits for the same winner; the older epoch must lose.

    Both circuits pass the initial obsolete-epoch check before either sets the
    epoch, because the pre-leadership catch-up awaits a peer survey. The newer
    circuit then promotes first; the older one must not move the epoch back.
    """
    from miniredis.election.ring import RingElection

    dead_port = _free_ports(1)[0]
    gate = WriteAdmissionGate(can_serve_writes=False)
    progress = ReplicationProgress("node-c", role="replica", epoch=0)
    election = RingElection(
        node_id="node-c",
        tcp_address="127.0.0.1:1",
        grpc_address="127.0.0.1:2",
        peers={"node-a": PeerEndpoint("node-a", f"127.0.0.1:{dead_port}", "127.0.0.1:3")},
        dispatcher=Dispatcher(Store(), PubSub(pubsub_message_framer), writes_enabled=False, write_gate=gate),
        total_cluster_size=1,
        write_gate=gate,
        rpc_timeout_seconds=0.2,
        progress=progress,
    )

    async def _no_sync(grpc_address: str, *, require_primary: bool = True) -> bool:
        return True

    election.attach_state_syncer(_no_sync)
    newer, older = 2_000, 1_000

    async def complete_circuit(epoch: int, delay: float) -> None:
        await asyncio.sleep(delay)
        await election.handle_ring_election_message(
            sender_id="node-b",
            election_id=f"ring-{epoch}",
            candidate_id="node-c",
            election_epoch=epoch,
            visited_nodes=["node-c"],
            lamport_timestamp=1,
        )

    try:
        await asyncio.gather(complete_circuit(newer, 0.0), complete_circuit(older, 0.0))
        assert election.role == "primary"
        assert election.election_epoch == newer
        assert progress.epoch == newer
    finally:
        replicator = election.dispatcher.replicator
        if replicator is not None:
            await replicator.aclose()
        await election.aclose()


async def test_a_timed_out_election_wait_dumps_each_nodes_election_state(cluster_factory) -> None:
    """Addition 3 (P5): a setup election wait that times out names, per node, its term,
    role, vote and last log position, so a steering timeout can be diagnosed."""
    cluster = cluster_factory()
    await cluster.start("node-a", "node-b")
    with pytest.raises(AssertionError) as failure:
        await steer_election(cluster, "node-a", timeout=0.2, followers=["node-b", "node-c-missing"])
    text = str(failure.value)
    assert f"timed out after {0.2 * election_scale(cluster)}s" in text, "scaled to this cluster's T_min"
    for node_id in ("node-a", "node-b"):
        line = next(line for line in text.splitlines() if line.strip().startswith(f"{node_id}:"))
        for field in (
            "term=",
            "role=",
            "voted_for=",
            "lease=",
            "last_log=",
            "commit=",
            "applied=",
            "writes_enabled=",
        ):
            assert field in line, (field, line)


async def test_a_timed_out_wait_inside_a_test_dumps_each_nodes_state(cluster_factory) -> None:
    """The waits inside tests (e.g. test_transactions' votes_collected pause) dump the same
    state, so the next item (k)-style stall is diagnosable: the leader's lease included."""
    cluster = cluster_factory(write_mode="quorum")
    await _bootstrap(cluster)
    with pytest.raises(AssertionError) as failure:
        await wait_for_or_dump(cluster, asyncio.Event().wait(), 0.2, "the coordinator reaches its test pause")
    text = str(failure.value)
    assert text.startswith("the coordinator reaches its test pause: not within 0.2s")
    leader = next(line for line in text.splitlines() if "role=primary" in line)
    assert "lease=valid " in leader and "s left" in leader, leader
    followers = [line for line in text.splitlines() if "role=replica" in line]
    assert len(followers) == 2 and all("lease=none (not leader)" in line for line in followers), followers


class _Sampled:
    """What assert_one_primary_observed reads from a LocalCluster's sampler."""

    def __init__(self, primaries: list[str]) -> None:
        self.nodes: dict[str, object] = {}
        self.max_concurrent_primaries = 0
        self.seen_write_authorized: set[str] = set()
        self._primaries = primaries

    def primaries(self) -> list[str]:
        return self._primaries


async def test_the_primaries_check_waits_until_the_sampler_observes_the_leader() -> None:
    """CI run 52517185381: the new leader answered +OK before any 10 ms sample caught its
    write gate open, so a bare ``max_concurrent_primaries == 1`` saw 0."""
    cluster = _Sampled(["node-b"])

    async def sample_later() -> None:
        await asyncio.sleep(0.05)
        cluster.seen_write_authorized.add("node-b")
        cluster.max_concurrent_primaries = 1

    sampler = asyncio.create_task(sample_later())
    assert cluster.max_concurrent_primaries == 0  # where the bare assertion failed
    await assert_one_primary_observed(cluster, timeout=5)  # type: ignore[arg-type]
    await sampler


async def test_the_primaries_check_fails_at_once_on_two_primaries() -> None:
    cluster = _Sampled(["node-a"])
    cluster.seen_write_authorized.add("node-a")
    cluster.max_concurrent_primaries = 2
    with pytest.raises(AssertionError, match="2 write-authorized primaries at once"):
        await assert_one_primary_observed(cluster, timeout=5)  # type: ignore[arg-type]


async def test_the_primaries_check_dumps_each_nodes_state_when_the_leader_is_never_seen(
    cluster_factory,
) -> None:
    cluster = cluster_factory(write_mode="quorum")
    await _bootstrap(cluster)
    with pytest.raises(AssertionError) as failure:
        await assert_one_primary_observed(cluster, "node-b", timeout=0.3)  # a follower: never seen
    text = str(failure.value)
    assert "the sampler observes the leader accepting writes" in text
    assert "node-a: term=" in text and "role=primary" in text, text
