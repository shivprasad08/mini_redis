"""Ricart–Agrawala peer channels and outgoing RequestLock / RequestReply calls."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping

import grpc

from miniredis.logical_clock import LamportClock, log_lamport_event
from miniredis.mutex.base import ResourceState
from miniredis.mutex.proto import mutex_pb2, mutex_pb2_grpc
from miniredis.peer_channel import open_peer_channel

logger = logging.getLogger("miniredis.mutex.manager")  # same logger name as before the split


class PeerTransportMixin:
    """Channels to the peers and the outgoing calls (mixed into RicartAgrawalaManager)."""

    # Provided by RicartAgrawalaManager.__init__.
    _node_id: str
    _resources: dict[str, ResourceState]
    _lock: asyncio.Lock
    _peer_addresses: dict[str, str]
    _channels: dict[str, grpc.aio.Channel]
    _stubs: dict[str, mutex_pb2_grpc.MutexServiceStub]
    _rpc_filter: Callable[[str, str], bool] | None
    _rpc_timeout_seconds: float
    _lamport_clock: LamportClock
    _msg_sent: int
    _msg_recv: int

    @property
    def epoch(self) -> int:
        raise NotImplementedError

    async def stop(self) -> None:
        for channel in self._channels.values():
            await channel.close()

    def update_peers(self, peer_addresses: Mapping[str, str]) -> None:
        """Update peer address map dynamically upon cluster changes."""
        self._peer_addresses = dict(peer_addresses)
        # Recreate stubs for newly discovered peers
        for peer_id, addr in self._peer_addresses.items():
            if peer_id != self._node_id and peer_id not in self._stubs:
                channel = open_peer_channel(addr)
                self._channels[peer_id] = channel
                self._stubs[peer_id] = mutex_pb2_grpc.MutexServiceStub(channel)

    async def _send_request_lock(
        self,
        peer_id: str,
        stub: mutex_pb2_grpc.MutexServiceStub | None,
        resource_id: str,
        request_id: str,
        lamport_ts: int,
    ) -> tuple[bool, bool]:
        if stub is None:
            raise ConnectionError(f"no stub for peer {peer_id}")

        if self._rpc_filter is not None:
            addr = self._peer_addresses.get(peer_id, "")
            if not self._rpc_filter("RequestLock", addr):
                raise ConnectionError(f"RPC filtered to {peer_id}")

        req_ts = await self._lamport_clock.tick()
        log_lamport_event(
            timestamp=req_ts,
            node_id=self._node_id,
            event_type="mutex_request_send",
            message_id=peer_id,
            description=f"sent lock request for {resource_id}",
        )
        self._msg_sent += 1

        req = mutex_pb2.LockRequest(
            requesting_node_id=self._node_id,
            resource_id=resource_id,
            request_id=request_id,
            election_epoch=self.epoch,
            lamport_timestamp=req_ts,
        )

        resp = await asyncio.wait_for(
            stub.RequestLock(req),
            timeout=self._rpc_timeout_seconds,
        )
        recv_ts = await self._lamport_clock.receive(resp.lamport_timestamp)
        self._msg_recv += 1
        log_lamport_event(
            timestamp=recv_ts,
            node_id=self._node_id,
            event_type="mutex_ack_recv",
            message_id=peer_id,
            description=f"received lock response from {peer_id}",
        )

        return resp.granted, resp.deferred

    async def _send_reply_message(
        self,
        target_peer_id: str,
        resource_id: str,
        request_id: str,
    ) -> None:
        stub = self._stubs.get(target_peer_id)
        if stub is None:
            return

        if self._rpc_filter is not None:
            addr = self._peer_addresses.get(target_peer_id, "")
            if not self._rpc_filter("RequestReply", addr):
                return

        try:
            req_ts = await self._lamport_clock.tick()
            log_lamport_event(
                timestamp=req_ts,
                node_id=self._node_id,
                event_type="mutex_reply_send",
                message_id=target_peer_id,
                description=f"sent deferred grant for {resource_id}",
            )
            self._msg_sent += 1

            msg = mutex_pb2.ReplyMessage(
                responder_node_id=self._node_id,
                requesting_node_id=target_peer_id,
                resource_id=resource_id,
                request_id=request_id,
                granted=True,
                lamport_timestamp=req_ts,
            )
            resp = await asyncio.wait_for(stub.RequestReply(msg), timeout=self._rpc_timeout_seconds)
            await self._lamport_clock.receive(resp.lamport_timestamp)
            self._msg_recv += 1
        except Exception as exc:
            logger.warning("[%s] Failed to send RequestReply to %s: %s", self._node_id, target_peer_id, exc)
