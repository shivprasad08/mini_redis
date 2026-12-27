"""Closing peer channels and links leaves nothing pending in gRPC (item (l))."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import grpc
import pytest

from miniredis.links import PeerLink
from miniredis.peer_channel import close_peer_channel, close_peer_channels, open_peer_channel
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc
from tests.grpc_objects import live_grpc


class SlowReplica(replication_pb2_grpc.ReplicationServiceServicer):
    """Answers ReplicateWrite only after a long time; records when a call arrives."""

    def __init__(self) -> None:
        self.arrived = asyncio.Event()

    async def ReplicateWrite(self, request, context):
        self.arrived.set()
        await asyncio.sleep(30)
        return replication_pb2.Ack(success=True)


@pytest.fixture
async def slow_replica() -> AsyncIterator[tuple[str, SlowReplica]]:
    servicer = SlowReplica()
    server = grpc.aio.server()
    replication_pb2_grpc.add_ReplicationServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield f"127.0.0.1:{port}", servicer
    finally:
        await server.stop(grace=0)
        await server.wait_for_termination()


async def _settled(baseline: int, seconds: float = 2.0) -> int:
    """Pending call callbacks once they stop exceeding *baseline* (or the time is up)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while (pending := len(live_grpc().pending_callbacks)) > baseline and loop.time() < deadline:
        await asyncio.sleep(0.1)  # each check walks the heap on the shared loop
    return pending


async def test_grpc_internals_the_close_helper_relies_on(slow_replica) -> None:
    """peer_channel.cancel_in_flight reads three private grpc.aio names; pin them."""
    address, servicer = slow_replica
    channel = open_peer_channel(address)
    call = replication_pb2_grpc.ReplicationServiceStub(channel).ReplicateWrite(
        replication_pb2.WriteOp(key="k")
    )
    await asyncio.wait_for(servicer.arrived.wait(), 5)
    assert call in channel._active_calls
    assert isinstance(call._invocation_task, asyncio.Task)
    assert hasattr(call._cython_call, "cancel")
    await close_peer_channel(channel)


async def test_close_delivers_the_cancellation_of_an_in_flight_call(slow_replica) -> None:
    address, servicer = slow_replica
    baseline = len(live_grpc().pending_callbacks)
    channel = open_peer_channel(address)
    call = replication_pb2_grpc.ReplicationServiceStub(channel).ReplicateWrite(
        replication_pb2.WriteOp(key="k")
    )
    await asyncio.wait_for(servicer.arrived.wait(), 5)
    await close_peer_channel(channel)
    assert call._invocation_task.done(), "the core delivered the cancelled batch before close returned"
    assert await call.code() == grpc.StatusCode.CANCELLED
    with pytest.raises(asyncio.CancelledError):  # grpc.aio: a locally cancelled call
        await call
    assert channel._channel.closed()
    await close_peer_channels([channel, None])  # idempotent
    assert await _settled(baseline) <= baseline


async def test_link_closed_during_a_slow_rpc_ends_cancelled_with_nothing_pending(slow_replica) -> None:
    address, servicer = slow_replica
    baseline = len(live_grpc().pending_callbacks)
    link = PeerLink("node-a", "node-b", address, incarnation="i")
    in_flight = link.submit("ReplicateWrite", replication_pb2.WriteOp(key="k"), timeout_seconds=30)
    queued = link.submit("ReplicateWrite", replication_pb2.WriteOp(key="k2"), timeout_seconds=30)
    await asyncio.wait_for(servicer.arrived.wait(), 5)
    calls = list(link._channel._active_calls)
    assert len(calls) == 1

    loop = asyncio.get_running_loop()
    started = loop.time()
    await link.close()
    assert loop.time() - started < 1.5, "closing is bounded"

    assert calls[0]._invocation_task.done(), "cancellation delivered before close returned"
    assert await calls[0].code() == grpc.StatusCode.CANCELLED
    assert in_flight.cancelled(), "its submitter sees the cancellation"
    with pytest.raises(ConnectionError):
        await queued
    assert link._task is None and link._channel._channel.closed()
    with pytest.raises(ConnectionError):
        await link.submit("ReplicateWrite", replication_pb2.WriteOp(key="k3"))
    assert await _settled(baseline) <= baseline


async def test_link_close_twice_and_while_a_send_is_failing() -> None:
    dead = open_peer_channel("127.0.0.1:1")  # nothing listens: the send fails
    await close_peer_channel(dead)
    link = PeerLink("node-a", "node-b", "127.0.0.1:1", incarnation="i")
    failing = link.submit("ReplicateWrite", replication_pb2.WriteOp(key="k"), timeout_seconds=5)
    await asyncio.sleep(0.05)  # the send is under way (connecting, then failing)
    await asyncio.gather(link.close(), link.close())
    await link.close()
    assert failing.done(), "the failing send's submitter is answered"
    assert link._channel._channel.closed()


async def test_unused_link_closes_at_once() -> None:
    link = PeerLink("node-a", "node-b", "127.0.0.1:1", incarnation="i")
    await link.close()
    await link.close()
    assert link._channel._channel.closed()


async def test_close_finishes_when_its_caller_is_cancelled(slow_replica) -> None:
    """A task closing its channel in a ``finally`` can be cancelled there (its owner
    stops): the channel must not stay open (main CI run 50843085559)."""
    address, servicer = slow_replica
    baseline = len(live_grpc().pending_callbacks)
    channel = open_peer_channel(address)
    call = replication_pb2_grpc.ReplicationServiceStub(channel).ReplicateWrite(
        replication_pb2.WriteOp(key="k")
    )
    await asyncio.wait_for(servicer.arrived.wait(), 5)
    closing = asyncio.create_task(close_peer_channel(channel))
    await asyncio.sleep(0)  # it now waits for the call's cancellation
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert call.done()
    assert channel not in live_grpc().channels
    assert await _settled(baseline) <= baseline
