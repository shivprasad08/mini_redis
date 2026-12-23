"""Raft leader election for mini-redis: the asyncio and gRPC driver of ``RaftCore``.

``RaftCore`` (``raft_core.py``) decides; this class sends its messages, feeds
the replies back on ``loop.time()`` (monotonic), stores the term and vote
(``raft_state.py``) and turns role changes into the node's existing primary and
replica transitions (replicator, write gate, lock manager, progress tracker).

Writes: the shared write gate also checks the core's lease, so the moment the
lease ends (or a higher term is seen) no write is admitted, before any await.
A read on a primary whose lease ended demotes it first (``read_guard``), so a
read is never served as the leader's without a lease.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import grpc

from miniredis.cluster import WriteAdmissionGate
from miniredis.config import WriteMode
from miniredis.dispatcher import Dispatcher
from miniredis.election.leadership import LeadershipMixin
from miniredis.election.proto import election_pb2_grpc
from miniredis.election.raft_core import (
    LEADER,
    Heartbeat,
    HeartbeatReply,
    RaftCore,
    RaftTimings,
    VoteReply,
    VoteRequest,
)
from miniredis.election.raft_rpc import RaftServicer, send_heartbeat, send_vote_request
from miniredis.election.raft_state import RaftStateStore
from miniredis.health.heartbeat import FailureDetector, stop_watchers
from miniredis.logical_clock import LamportClock
from miniredis.peer_channel import cancel_in_flight, close_peer_channels, dropped_closes, open_peer_channel
from miniredis.replication.replicator import Replicator

logger = logging.getLogger(__name__)

TICK_SECONDS = 0.02
NOT_PRIMARY = "node is not primary"


class RaftElection(LeadershipMixin):
    """Raft election for one node, with the same interface as BullyElection."""

    algorithm = "raft"

    def __init__(
        self,
        node_id: str,
        tcp_address: str,
        grpc_address: str,
        peers: Mapping[str, Any],
        dispatcher: Dispatcher,
        total_cluster_size: int,
        failure_detector: FailureDetector | None = None,
        write_gate: WriteAdmissionGate | None = None,
        role: str = "replica",
        write_mode: WriteMode = "async",
        rpc_timeout_seconds: float = 0.5,
        rpc_filter: Callable[[str, str], bool] | None = None,
        simulate_latency_ms: float = 0.0,
        lamport_clock: LamportClock | None = None,
        progress: Any | None = None,
        lock_manager: Any | None = None,
        extra_replica_targets: Sequence[str] = (),
        *,
        timings: RaftTimings | None = None,
        state_store: RaftStateStore | None = None,
        rng: random.Random | None = None,
    ) -> None:
        del role  # every node starts as a follower; --role only biases the first timeout
        self._node_id = node_id
        self._tcp_address = tcp_address
        self._grpc_address = grpc_address
        self._peers = dict(peers)
        self._dispatcher = dispatcher
        self._total_cluster_size = total_cluster_size
        self._failure_detector = failure_detector
        self._time_synchronizer: Any | None = None
        self._write_gate = write_gate or WriteAdmissionGate(can_serve_writes=False)
        self._role = "replica"
        self._write_mode = write_mode
        self._rpc_timeout_seconds = rpc_timeout_seconds
        self._rpc_filter = rpc_filter
        self._simulate_latency_ms = simulate_latency_ms
        self._lamport_clock = lamport_clock or LamportClock()
        self._progress = progress
        self._lock_manager = lock_manager
        self._extra_replica_targets = list(extra_replica_targets)
        self._store = state_store or RaftStateStore(None)
        self._loop_time = time.monotonic  # never the wall clock
        term, voted_for = self._store.load()
        self._core = RaftCore(
            node_id,
            {node_id, *self._peers},
            now=self._loop_time(),
            timings=timings,
            term=term,
            voted_for=voted_for,
            rng=rng,
            persist=self._store.save,
            log_position=progress.log_position if progress is not None else (lambda: (0, 0)),
        )
        self._leader_addresses: dict[str, str] = {}
        self._followed: str | None = None
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._stubs: dict[str, election_pb2_grpc.ElectionServiceStub] = {}
        for peer_id, peer in self._peers.items():
            channel = open_peer_channel(peer.grpc_address)
            self._channels[peer_id] = channel
            self._stubs[peer_id] = election_pb2_grpc.ElectionServiceStub(channel)
        self._tasks: set[asyncio.Task[Any]] = set()
        self._heartbeats: dict[str, asyncio.Task[None]] = {}
        self._ticker: asyncio.Task[None] | None = None
        self._apply_lock = asyncio.Lock()
        self._closed = False
        self._servicer = RaftServicer(self)
        self._write_gate.set_lease_check(self._lease_problem)

    # ── the interface the node, reconciler and tests use ─────────────

    @property
    def core(self) -> RaftCore:
        return self._core

    @property
    def servicer(self) -> RaftServicer:
        return self._servicer

    @property
    def dispatcher(self) -> Dispatcher:
        return self._dispatcher

    @property
    def write_gate(self) -> WriteAdmissionGate:
        return self._write_gate

    @property
    def failure_detector(self) -> FailureDetector | None:
        return self._failure_detector

    def attach_failure_detector(self, failure_detector: FailureDetector | None) -> None:
        self._failure_detector = failure_detector

    def attach_time_synchronizer(self, time_synchronizer: Any | None) -> None:
        self._time_synchronizer = time_synchronizer

    def attach_lock_manager(self, lock_manager: Any | None) -> None:
        self._lock_manager = lock_manager

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def role(self) -> str:
        return self._role

    @property
    def is_electing(self) -> bool:
        return self._core.role == "candidate"

    @property
    def _election_epoch(self) -> int:  # read by LeadershipMixin
        return self._core.term

    @property
    def election_epoch(self) -> int:
        return self._core.term

    @property
    def current_primary_id(self) -> str:
        return self._core.leader_id or ""

    @property
    def current_primary_address(self) -> str:
        leader = self._core.leader_id
        if leader is None:
            return ""
        if leader == self._node_id:
            return self._tcp_address
        peer = self._peers.get(leader)
        return peer.tcp_address if peer is not None else self._leader_addresses.get(leader, "")

    def get_last_election_metrics(self) -> None:
        return None

    def raise_term_floor(self, term: int) -> None:
        """Terms count up from the highest epoch stored anywhere on this node."""
        self._core.raise_term_floor(term)

    async def handle_majority_change(self, majority_reachable: bool) -> None:
        del majority_reachable  # the lease decides, not the majority monitor

    async def bootstrap_as_primary(self) -> bool:
        return False  # Raft elects the first leader too

    async def accept_coordinator(
        self, new_primary_id: str, new_primary_address: str, election_epoch: int = 0
    ) -> None:
        del new_primary_id, new_primary_address, election_epoch  # leaders announce themselves by heartbeat

    async def promote_self(self) -> None:
        await self._apply()

    # ── lifecycle ────────────────────────────────────────────────────

    async def start(self) -> None:
        if self._ticker is None and not self._closed:
            if self._core.voters == {self._node_id}:  # alone: no one to wait for or race
                await self.start_election()
            self._ticker = asyncio.create_task(self._tick_loop())

    async def stop_background(self) -> None:
        """Stop timers, heartbeats and campaigns (shutdown step 2)."""
        self._closed = True
        await cancel_in_flight(list(self._channels.values()))
        tasks = [t for t in (self._ticker, *self._heartbeats.values(), *self._tasks) if t is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._ticker = None
        self._heartbeats.clear()
        self._tasks.clear()

    async def aclose(self) -> None:
        await self.stop_background()
        await stop_watchers(self)
        channels = list(self._channels.values())
        self._channels.clear()
        self._stubs.clear()
        await close_peer_channels(channels)
        await dropped_closes(self).wait()

    def update_membership(self, peers: Mapping[str, Any], voter_ids: set[str]) -> None:
        super().update_membership(peers, voter_ids)
        self._core.set_voters(voter_ids)
        if self._role == "primary":
            self._start_heartbeats()

    # ── driving the core ─────────────────────────────────────────────

    async def _tick_loop(self) -> None:
        while not self._closed:
            self._send(self._core.tick(self._loop_time()))
            await self._apply()
            await asyncio.sleep(TICK_SECONDS)

    async def start_election(self) -> None:
        """Campaign now (pre-vote first) and wait for the round's replies."""
        sends = self._send(self._core.campaign(self._loop_time()))
        while sends:
            await asyncio.gather(*sends, return_exceptions=True)
            sends = [t for t in list(self._tasks) if not t.done()]
        await self._apply()

    def _send(self, messages: list[tuple[str, object]]) -> list[asyncio.Task[Any]]:
        started = []
        for peer, message in messages:
            if isinstance(message, VoteRequest) and not self._closed:
                task = asyncio.create_task(self._request_vote(peer, message))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
                started.append(task)
        return started

    def _allowed(self, rpc: str, peer: str) -> bool:
        address = self._peers[peer].grpc_address if peer in self._peers else ""
        return self._rpc_filter is None or self._rpc_filter(rpc, address)

    async def _request_vote(self, peer: str, request: VoteRequest) -> None:
        stub = self._stubs.get(peer)
        if stub is None or not self._allowed("PreVote" if request.pre_vote else "RequestVote", peer):
            return
        vote = await send_vote_request(stub, request, self._lamport_clock, self._rpc_timeout_seconds)
        if vote is None:
            return
        self._send(self._core.on_vote_reply(peer, vote, self._loop_time()))
        await self._apply()

    def _start_heartbeats(self) -> None:
        term = self._core.term
        for peer in self._peers:
            task = self._heartbeats.get(peer)
            if task is None or task.done():
                self._heartbeats[peer] = asyncio.create_task(self._heartbeat_loop(peer, term))

    async def _heartbeat_loop(self, peer: str, term: int) -> None:
        interval = self._core.timings.heartbeat_s
        while not self._closed and self._core.role == LEADER and self._core.term == term:
            sent_at = self._loop_time()
            stub = self._stubs.get(peer)
            if stub is not None and self._allowed("LeaderHeartbeat", peer):
                answer = await send_heartbeat(
                    stub, term, self._node_id, self._tcp_address, self._lamport_clock, 2 * interval
                )
                if answer is not None:
                    self._core.on_heartbeat_reply(peer, answer, sent_at, self._loop_time())
                if self._core.role != LEADER:
                    self._spawn_apply()
                    return
            await asyncio.sleep(max(0.0, sent_at + interval - self._loop_time()))

    def _spawn_apply(self) -> None:
        if not self._closed:
            task = asyncio.create_task(self._apply())
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    # ── incoming RPCs (RaftServicer) ─────────────────────────────────

    async def on_vote_request(self, request: VoteRequest) -> VoteReply:
        reply = self._core.on_vote_request(request, self._loop_time())
        await self._apply()
        return reply

    async def on_heartbeat(self, request: Heartbeat, leader_tcp_address: str) -> HeartbeatReply:
        if leader_tcp_address:
            self._leader_addresses[request.leader_id] = leader_tcp_address
        reply = self._core.on_heartbeat(request, self._loop_time())
        await self._apply()
        return reply

    def observe_higher_epoch(self, epoch: int) -> None:
        """The term rule for replication paths: adopt (and persist) a higher term.
        Synchronous: the gate closes at once; the transition finishes in a task."""
        if self._core.observe_term(epoch, self._loop_time()):
            self._fence(f"newer term {epoch}")
            self._spawn_apply()
            if self._leadership_listener is not None:
                self._leadership_listener()

    async def learn_leader(self, leader_id: str, term: int) -> None:
        """A non-voter (a joining node) learns the leader from a progress probe: no
        heartbeat reaches it before it is a member. Non-voters never vote."""
        core = self._core
        if core.is_voter() or core.leader_id is not None:
            return
        core.observe_term(term, self._loop_time())
        if term == core.term:
            core.leader_id = leader_id
            await self._apply()

    def read_guard(self) -> None:
        """Before a command, and when the write gate checks the lease: no lease, no leader."""
        if self._role == "primary" and not self._core.lease_valid(self._loop_time()):
            self._core.tick(self._loop_time())
            self._fence(self._core.reason or "leader lease expired")
            self._spawn_apply()

    async def step_down(self, reason: str) -> None:
        self._core.step_down(self._loop_time(), reason)
        await self._apply()

    # ── role transitions ─────────────────────────────────────────────

    def _lease_problem(self) -> str | None:
        if self._core.lease_valid(self._loop_time()):
            return None
        self.read_guard()  # the write gate steps an expired leader down here, synchronously
        return self._core.reason or "leader lease expired"

    def _fence(self, reason: str) -> None:
        """The synchronous half of stepping down: no write or leader read after this."""
        if self._role != "primary":
            return
        logger.warning(
            "Node %s stepping down as leader (term %s): %s", self._node_id, self._core.term, reason
        )
        self._role = "replica"
        self._dispatcher.set_writes_enabled(False)  # gate: "node is not primary"
        if self._progress is not None:
            self._progress.set_role("replica")

    async def _apply(self) -> None:
        """Make the node's role match the core's."""
        async with self._apply_lock:
            core = self._core
            if core.role == LEADER and self._role != "primary" and not self._closed:
                self._become_primary()
            elif core.role != LEADER:
                was_primary = self._role == "primary"
                self._fence(core.reason or "stepped down")
                replicator = self._dispatcher.replicator
                if replicator is not None:
                    self._dispatcher.set_replicator(None)
                    await replicator.aclose()
                if was_primary and self._lock_manager is not None and hasattr(self._lock_manager, "set_role"):
                    self._lock_manager.set_role("replica")
                if core.leader_id != self._followed:
                    self._follow(core.leader_id)

    def _become_primary(self) -> None:
        term = self._core.term
        logger.info("Node %s elected leader for term %s", self._node_id, term)
        self._followed = self._node_id
        self._role = "primary"
        # The log position this term continues: replicas check it on write 1.
        prev = self._progress.log_position() if self._progress is not None else (0, 0)
        if self._progress is not None:
            self._progress.update_role_and_epoch("primary", term)
        if self._lock_manager is not None and hasattr(self._lock_manager, "set_role"):
            self._lock_manager.set_role("primary")
        targets, voters, to_node = self.replica_targets_for_promotion()
        targets += [t for t in self._extra_replica_targets if t not in targets]
        voters |= set(self._extra_replica_targets)
        self._dispatcher.set_replicator(
            Replicator(
                targets,
                total_cluster_size=self._total_cluster_size,
                write_mode=self._write_mode,
                simulate_latency_ms=self._simulate_latency_ms,
                write_gate=self._write_gate,
                rpc_filter=self._rpc_filter,
                epoch=term,
                node_id=self._node_id,
                lamport_clock=self._lamport_clock,
                progress=self._progress,
                target_to_node_id=to_node,
                on_higher_epoch=self.observe_higher_epoch,
                links=self._links,
                voter_targets=voters,
                prev_position=prev,
            )
            if targets
            else None
        )
        self._dispatcher.set_writes_enabled(True)  # the gate still checks the lease
        self._start_heartbeats()

    def _follow(self, leader_id: str | None) -> None:
        self._followed = leader_id
        if leader_id is None or leader_id == self._node_id:
            return
        logger.info("Node %s now follows leader %s (term %s)", self._node_id, leader_id, self._core.term)
        peer = self._peers.get(leader_id)
        if self._lock_manager is not None and hasattr(self._lock_manager, "set_role") and peer is not None:
            self._lock_manager.set_role("replica", primary_address=peer.grpc_address)
        if self._leadership_listener is not None:
            self._leadership_listener()
