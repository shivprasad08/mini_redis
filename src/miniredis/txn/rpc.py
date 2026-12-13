"""TxnService client calls to the other participants (Prepare, Decide, Query, ListInDoubt).

Every call is bounded by ``timeout_ms`` and turns an unreachable peer into a
``None``/``False``/empty answer instead of an exception.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Any

import grpc

from miniredis.logical_clock import LamportClock
from miniredis.peer_channel import open_peer_channel
from miniredis.txn.proto import txn_pb2, txn_pb2_grpc
from miniredis.txn.types import Txn, ops_to_proto


class TxnPeers:
    def __init__(
        self,
        node_id: str,
        members: Callable[[], dict[str, Any]],
        leader_epoch: Callable[[], int],
        lamport: LamportClock,
        rpc_filter: Callable[[str, str], bool] | None,
        timeout_ms: int,
    ) -> None:
        self.node_id = node_id
        self._members = members
        self._leader_epoch = leader_epoch
        self._lamport = lamport
        self._rpc_filter = rpc_filter
        self.timeout_ms = timeout_ms
        self._channels: dict[str, grpc.aio.Channel] = {}

    def _stub(self, address: str) -> txn_pb2_grpc.TxnServiceStub:
        if address not in self._channels:
            self._channels[address] = open_peer_channel(address)
        return txn_pb2_grpc.TxnServiceStub(self._channels[address])

    def _allowed(self, method: str, address: str) -> bool:
        return self._rpc_filter is None or self._rpc_filter(method, address)

    def address(self, node_id: str) -> str | None:
        member = self._members().get(node_id)
        return member.grpc_address if member is not None else None

    async def query(self, address: str | None, txid: str, resolve: bool) -> txn_pb2.TxnInfo | None:
        if address is None or not self._allowed("Query", address):
            return None
        try:
            return await asyncio.wait_for(
                self._stub(address).Query(
                    txn_pb2.QueryRequest(
                        txid=txid,
                        epoch=self._leader_epoch(),
                        requester_id=self.node_id,
                        resolve=resolve,
                        lamport_timestamp=await self._lamport.tick(),
                    )
                ),
                timeout=self.timeout_ms / 1000.0,
            )
        except (TimeoutError, grpc.aio.AioRpcError, OSError, ConnectionError):
            return None

    async def send_decide(self, node_id: str, txid: str, decision: str, reason: str) -> bool:
        address = self.address(node_id)
        if address is None or not self._allowed("Decide", address):
            return False
        try:
            ack = await asyncio.wait_for(
                self._stub(address).Decide(
                    txn_pb2.DecideRequest(
                        txid=txid,
                        decision=decision,
                        epoch=self._leader_epoch(),
                        reason=reason,
                        sender_id=self.node_id,
                        lamport_timestamp=await self._lamport.tick(),
                    )
                ),
                timeout=self.timeout_ms / 1000.0,
            )
            return ack.ok
        except (TimeoutError, grpc.aio.AioRpcError, OSError, ConnectionError):
            return False

    async def broadcast_decision(self, txn: Txn, decision: str, reason: str) -> None:
        others = [p for p in txn.participants if p != self.node_id]
        await asyncio.gather(*(self.send_decide(p, txn.txid, decision, reason) for p in others))

    async def remote_prepare(self, node_id: str, txn: Txn, deadline: float) -> tuple[str, bool, str, str]:
        address = self.address(node_id)
        if address is None or not self._allowed("Prepare", address):
            return node_id, False, f"{node_id} unreachable", "unreachable"
        while True:
            try:
                vote = await asyncio.wait_for(
                    self._stub(address).Prepare(
                        txn_pb2.PrepareRequest(
                            txid=txn.txid,
                            coordinator_id=self.node_id,
                            epoch=txn.epoch,
                            ops=ops_to_proto(txn.ops),
                            participants=txn.participants,
                            lamport_timestamp=await self._lamport.tick(),
                        )
                    ),
                    timeout=max(0.01, deadline - time.monotonic()),
                )
            except TimeoutError:
                return node_id, False, f"no vote from {node_id} within {self.timeout_ms} ms", "timeout"
            except (grpc.aio.AioRpcError, OSError, ConnectionError) as exc:
                # A peer that just restarted may still sit in this channel's reconnect
                # backoff (<= 1 s): keep trying until the vote deadline, then abort.
                unavailable = (
                    isinstance(exc, grpc.aio.AioRpcError) and exc.code() == grpc.StatusCode.UNAVAILABLE
                )
                if unavailable and deadline - time.monotonic() > 0.2:
                    await asyncio.sleep(0.1)
                    continue
                return node_id, False, f"{node_id} unreachable", "unreachable"
            return node_id, vote.yes, vote.reason, "" if vote.yes else "participant_no"

    async def list_in_doubt(self, address: str) -> list[txn_pb2.TxnInfo]:
        if not self._allowed("ListInDoubt", address):
            return []
        try:
            reply = await asyncio.wait_for(
                self._stub(address).ListInDoubt(
                    txn_pb2.ListRequest(
                        requester_id=self.node_id,
                        lamport_timestamp=await self._lamport.tick(),
                    )
                ),
                timeout=self.timeout_ms / 1000.0,
            )
            return list(reply.txns)
        except (TimeoutError, grpc.aio.AioRpcError, OSError, ConnectionError):
            return []

    async def close(self) -> None:
        channels, self._channels = list(self._channels.values()), {}
        await asyncio.gather(*(c.close() for c in channels), return_exceptions=True)
