"""Raft's gRPC side: the servicer for RequestVote, LeaderHeartbeat and ReadIndex, and the
client calls the leader and candidates make (``miniredis.election.raft``)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import grpc

from miniredis.election.proto import election_pb2, election_pb2_grpc
from miniredis.election.raft_core import Heartbeat, HeartbeatReply, VoteReply, VoteRequest
from miniredis.logical_clock import LamportClock

if TYPE_CHECKING:
    from miniredis.election.raft import RaftElection

RPC_ERRORS = (TimeoutError, grpc.aio.AioRpcError, ConnectionError)


async def send_vote_request(
    stub: election_pb2_grpc.ElectionServiceStub, request: VoteRequest, clock: LamportClock, wait_s: float
) -> VoteReply | None:
    message = election_pb2.VoteRequest(
        term=request.term,
        candidate_id=request.candidate_id,
        log_epoch=request.log_epoch,
        log_sequence=request.log_sequence,
        pre_vote=request.pre_vote,
        lamport_timestamp=await clock.tick(),
    )
    try:
        reply = await asyncio.wait_for(stub.RequestVote(message), wait_s)
    except RPC_ERRORS:
        return None
    await clock.receive(reply.lamport_timestamp)
    return VoteReply(int(reply.term), bool(reply.granted), bool(reply.pre_vote))


async def send_heartbeat(
    stub: election_pb2_grpc.ElectionServiceStub,
    term: int,
    leader_id: str,
    leader_tcp_address: str,
    clock: LamportClock,
    wait_s: float,
    commit: tuple[int, int] = (0, 0),
) -> HeartbeatReply | None:
    request = election_pb2.LeaderHeartbeatRequest(
        term=term,
        leader_id=leader_id,
        leader_tcp_address=leader_tcp_address,
        lamport_timestamp=await clock.tick(),
        commit_term=commit[0],
        commit_seq=commit[1],
    )
    try:
        reply = await asyncio.wait_for(stub.LeaderHeartbeat(request), wait_s)
    except RPC_ERRORS:
        return None
    await clock.receive(reply.lamport_timestamp)
    return HeartbeatReply(int(reply.term), bool(reply.success))


class RaftServicer(election_pb2_grpc.ElectionServiceServicer):
    """RequestVote and LeaderHeartbeat; the Bully and Ring RPCs stay unimplemented."""

    def __init__(self, election: RaftElection) -> None:
        self._election = election

    async def RequestVote(self, request, context: grpc.aio.ServicerContext) -> election_pb2.VoteReply:
        del context
        clock = self._election._lamport_clock
        await clock.receive(request.lamport_timestamp)
        reply = await self._election.on_vote_request(
            VoteRequest(
                int(request.term),
                request.candidate_id,
                int(request.log_epoch),
                int(request.log_sequence),
                bool(request.pre_vote),
            )
        )
        return election_pb2.VoteReply(
            term=reply.term,
            granted=reply.granted,
            pre_vote=reply.pre_vote,
            lamport_timestamp=await clock.tick(),
        )

    async def LeaderHeartbeat(
        self, request, context: grpc.aio.ServicerContext
    ) -> election_pb2.LeaderHeartbeatReply:
        del context
        clock = self._election._lamport_clock
        await clock.receive(request.lamport_timestamp)
        reply = await self._election.on_heartbeat(
            Heartbeat(int(request.term), request.leader_id),
            request.leader_tcp_address,
            (int(request.commit_term), int(request.commit_seq)),
        )
        return election_pb2.LeaderHeartbeatReply(
            term=reply.term, success=reply.success, lamport_timestamp=await clock.tick()
        )

    async def ReadIndex(self, request, context: grpc.aio.ServicerContext) -> election_pb2.ReadIndexReply:
        """P6: a follower's linearizable read asks this node (the leader) for a read index."""
        del context
        clock = self._election._lamport_clock
        await clock.receive(request.lamport_timestamp)
        reads = self._election.reads
        if reads is None:
            reply = election_pb2.ReadIndexReply(term=self._election.core.term, ok=False, error="no Raft log")
        else:
            reply = await reads.on_read_index(request)
        reply.lamport_timestamp = await clock.tick()
        return reply
