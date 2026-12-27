"""The membership gRPC service: gossip probes and configuration changes."""

from __future__ import annotations

from typing import Any

from miniredis.logical_clock import LamportClock
from miniredis.membership.config import ConfigMember
from miniredis.membership.manager import ConfigManager
from miniredis.membership.proto import membership_pb2, membership_pb2_grpc

__all__ = ["ConfigManager", "MembershipServicer"]  # node.py imports both from here


class MembershipServicer(membership_pb2_grpc.MembershipServiceServicer):
    def __init__(self, gossip: Any, manager: ConfigManager, lamport_clock: LamportClock) -> None:
        self._gossip = gossip
        self._manager = manager
        self._lamport = lamport_clock

    async def Ping(self, request, context):
        del context
        return await self._gossip.handle_ping(request)

    async def PingReq(self, request, context):
        del context
        return await self._gossip.handle_ping_req(request)

    async def GetConfig(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        reply = self._manager.handle_get_config()
        reply.lamport_timestamp = await self._lamport.tick()
        return reply

    async def ProposeChange(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        member = ConfigMember(request.member.node_id, request.member.grpc_address, request.member.tcp_address)
        ok, error = await self._manager.propose(request.action, member)
        return membership_pb2.ChangeReply(
            ok=ok,
            error=error,
            config=self._manager.handle_get_config(),
            leader_hint=self._manager._leader_id() or "",
            lamport_timestamp=await self._lamport.tick(),
        )

    async def ApplyConfig(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        reply = await self._manager.handle_apply(request)
        reply.lamport_timestamp = await self._lamport.tick()
        return reply
