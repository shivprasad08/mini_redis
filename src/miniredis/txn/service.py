"""gRPC TxnService: the participant side of Prepare, Decide, Query and ListInDoubt."""

from __future__ import annotations

from typing import TYPE_CHECKING

from miniredis.logical_clock import LamportClock
from miniredis.txn.proto import txn_pb2, txn_pb2_grpc
from miniredis.txn.types import ops_from_proto

if TYPE_CHECKING:
    from miniredis.txn.manager import TxnManager


class TxnServicer(txn_pb2_grpc.TxnServiceServicer):
    def __init__(self, manager: TxnManager, lamport_clock: LamportClock) -> None:
        self._manager = manager
        self._lamport = lamport_clock

    async def Prepare(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        yes, reason = await self._manager.handle_prepare(
            request.txid,
            request.coordinator_id,
            int(request.epoch),
            ops_from_proto(request.ops),
            list(request.participants),
        )
        return txn_pb2.Vote(
            yes=yes,
            reason=reason,
            node_id=self._manager.node_id,
            lamport_timestamp=await self._lamport.tick(),
        )

    async def Decide(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        ok, state = await self._manager.handle_decide(
            request.txid, request.decision, int(request.epoch), request.reason, request.sender_id
        )
        return txn_pb2.DecideAck(ok=ok, state=state, lamport_timestamp=await self._lamport.tick())

    async def Query(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        info = self._manager.handle_query(request.txid, int(request.epoch), request.resolve)
        info.lamport_timestamp = await self._lamport.tick()
        return info

    async def ListInDoubt(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        txns = [self._manager.handle_query(t.txid, 0, False) for t in self._manager.in_doubt()]
        return txn_pb2.TxnList(txns=txns, lamport_timestamp=await self._lamport.tick())
