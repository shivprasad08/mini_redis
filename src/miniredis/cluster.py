"""
Cluster-wide quorum helpers for mini-redis.

This module keeps the majority arithmetic in one place and provides a
small write-admission gate that nodes can use to reject client writes
whenever they lose contact with cluster majority. Reads intentionally
remain available during partitions, which is a deliberate CAP trade-off
for the course demo: availability for reads over freshness.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping
from typing import Literal

import grpc

from miniredis.health.proto import health_pb2, health_pb2_grpc
from miniredis.logical_clock import LamportClock, log_lamport_event
from miniredis.peer_channel import cancel_in_flight, close_peer_channels, open_peer_channel

logger = logging.getLogger(__name__)

MajorityState = Literal["majority", "minority"]
StateChangeCallback = Callable[[MajorityState], object]


def majority_count(total_cluster_size: int) -> int:
    """Return the number of nodes required for a strict cluster majority."""
    if total_cluster_size <= 0:
        raise ValueError("total_cluster_size must be positive")
    return total_cluster_size // 2 + 1


class WriteAdmissionGate:
    """Node-local gate for accepting or rejecting client writes.

    Raft adds a lease check (``set_lease_check``): an open gate admits writes only
    while the check reports no problem, so a leader whose lease has ended refuses
    writes at once, without waiting for any task to close the gate.
    """

    def __init__(self, can_serve_writes: bool = True, reason: str = "") -> None:
        self._open = can_serve_writes
        self._reason = reason
        self._lease_check: Callable[[], str | None] | None = None

    def set_lease_check(self, check: Callable[[], str | None] | None) -> None:
        """*check* returns None while the lease is valid, else why it is not."""
        self._lease_check = check

    def _lease_problem(self) -> str | None:
        return self._lease_check() if self._open and self._lease_check is not None else None

    @property
    def leased(self) -> bool:
        """True under Raft: the only algorithm that sets a lease check."""
        return self._lease_check is not None

    @property
    def can_serve_writes(self) -> bool:
        return self._open and self._lease_problem() is None

    @property
    def reason(self) -> str:
        return self._lease_problem() or self._reason

    def block_writes(self, reason: str) -> None:
        self._open = False
        self._reason = reason

    def allow_writes(self) -> None:
        self._open = True
        self._reason = ""

    def __repr__(self) -> str:
        return f"WriteAdmissionGate(can_serve_writes={self.can_serve_writes}, reason={self.reason!r})"


class ClusterMajorityMonitor:
    """Background monitor that keeps a node's write gate in sync with reachability.

    The monitor probes every known peer via the existing HealthService RPC.
    If the node can no longer reach a majority of the fixed cluster, the gate
    flips to minority mode and client writes are rejected until majority is
    restored.
    """

    def __init__(
        self,
        node_id: str,
        peer_health_addresses: Mapping[str, str],
        total_cluster_size: int,
        gate: WriteAdmissionGate,
        heartbeat_interval_seconds: float = 1.0,
        heartbeat_timeout_seconds: float = 0.5,
        rpc_filter: Callable[[str, str], bool] | None = None,
        lamport_clock: LamportClock | None = None,
        is_primary: Callable[[], bool] | None = None,
    ) -> None:
        self._node_id = node_id
        self._is_primary = is_primary
        self._peer_health_addresses = dict(peer_health_addresses)
        self._total_cluster_size = total_cluster_size
        self._gate = gate
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        self._heartbeat_timeout_seconds = heartbeat_timeout_seconds
        self._rpc_filter = rpc_filter
        self._lamport_clock = lamport_clock or LamportClock()

        self._stubs: dict[str, health_pb2_grpc.HealthServiceStub] = {}
        self._channels: list[grpc.aio.Channel] = []
        for peer_id, peer_address in self._peer_health_addresses.items():
            if peer_id == self._node_id:
                continue
            channel = open_peer_channel(peer_address)
            self._channels.append(channel)
            self._stubs[peer_id] = health_pb2_grpc.HealthServiceStub(channel)

        self._state: MajorityState = "majority"
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._callbacks: list[StateChangeCallback] = []

    def update_peers(
        self, peer_health_addresses: Mapping[str, str], total_cluster_size: int, voter: bool = True
    ) -> None:
        """Adopt a committed voter configuration (voters only; learners never count)."""
        wanted = {pid: a for pid, a in peer_health_addresses.items() if pid != self._node_id}
        for pid in [
            pid
            for pid in self._stubs
            if pid not in wanted or wanted[pid] != self._peer_health_addresses.get(pid)
        ]:
            self._stubs.pop(pid)
        for pid, address in wanted.items():
            if pid not in self._stubs:
                channel = open_peer_channel(address)
                self._channels.append(channel)
                self._stubs[pid] = health_pb2_grpc.HealthServiceStub(channel)
        self._peer_health_addresses = dict(wanted)
        self._total_cluster_size = max(1, total_cluster_size)
        self._self_votes = 1 if voter else 0

    @property
    def state(self) -> MajorityState:
        return self._state

    def on_state_change(self, callback: StateChangeCallback) -> None:
        self._callbacks.append(callback)

    async def start(self) -> None:
        if self._task is not None:
            return

        self._stop_event.clear()
        self._task = asyncio.create_task(self._run())
        await asyncio.sleep(0)

    async def stop(self) -> None:
        self._stop_event.set()
        await cancel_in_flight(self._channels)  # delivered before the probe task is cancelled
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            finally:
                self._task = None

        await close_peer_channels(self._channels)

    async def probe_majority(self) -> bool:
        """Probe peers once and update the gate based on current reachability."""
        reachable_peers = 0
        tasks = [
            asyncio.create_task(self._probe_peer(peer_id, stub)) for peer_id, stub in self._stubs.items()
        ]
        try:
            for task in asyncio.as_completed(tasks):
                if await task:
                    reachable_peers += 1
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

        has_majority = (reachable_peers + getattr(self, "_self_votes", 1)) >= majority_count(
            self._total_cluster_size
        )
        await self._set_state("majority" if has_majority else "minority")
        return has_majority

    async def _run(self) -> None:
        try:
            while not self._stop_event.is_set():
                await self.probe_majority()
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self._heartbeat_interval_seconds)
                except TimeoutError:
                    continue
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Majority monitor for %s stopped unexpectedly", self._node_id)

    async def _probe_peer(self, peer_id: str, stub: health_pb2_grpc.HealthServiceStub) -> bool:
        if self._rpc_filter is not None and not self._rpc_filter(
            "Heartbeat", self._peer_health_addresses[peer_id]
        ):
            return False

        request_ts = await self._lamport_clock.tick()
        log_lamport_event(
            timestamp=request_ts,
            node_id=self._node_id,
            event_type="heartbeat_send",
            message_id=peer_id,
            description="majority probe",
        )
        request = health_pb2.Ping(
            sender_id=self._node_id,
            timestamp_ms=0,
            lamport_timestamp=request_ts,
        )
        try:
            response = await asyncio.wait_for(
                stub.Heartbeat(request), timeout=self._heartbeat_timeout_seconds
            )
            recv_ts = await self._lamport_clock.receive(response.lamport_timestamp)
            log_lamport_event(
                timestamp=recv_ts,
                node_id=self._node_id,
                event_type="heartbeat_recv",
                message_id=response.responder_id,
                description="majority probe response",
            )
            return True
        except (TimeoutError, grpc.aio.AioRpcError, ConnectionError):
            return False

    async def _set_state(self, new_state: MajorityState) -> None:
        if new_state == self._state:
            return

        self._state = new_state
        if new_state == "majority":
            # Item (h): a healed partition reopens the gate only on the primary; on any
            # other node it goes back to the reason it had before the partition.
            if self._is_primary is None or self._is_primary():
                self._gate.allow_writes()
            else:
                self._gate.block_writes("node is not primary")
        else:
            self._gate.block_writes("minority partition, refusing writes")

        for callback in self._callbacks:
            try:
                result = callback(new_state)
                if asyncio.iscoroutine(result):
                    await result
            except Exception:
                logger.exception("Majority state callback failed for %s", self._node_id)
