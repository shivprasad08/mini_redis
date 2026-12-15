"""Node.stop() leaves nothing alive in gRPC, is idempotent and safe after a failed start (item (l))."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable

import pytest

from miniredis.node import MiniRedisNode
from tests.grpc_objects import channel_target, live_grpc
from tests.test_leader_recovery import NODE_IDS, LocalCluster, _bootstrap


@pytest.fixture
async def clusters() -> AsyncIterator[Callable[..., LocalCluster]]:
    made: list[LocalCluster] = []

    def make(**kwargs) -> LocalCluster:
        made.append(LocalCluster(**kwargs))
        return made[-1]

    yield make
    for cluster in made:
        await cluster.close()


def _ours(cluster: LocalCluster) -> tuple[list[str], int]:
    """Open channels to this cluster's gRPC ports, and running servers overall."""
    targets = {f"127.0.0.1:{port}" for port in cluster.grpc.values()}
    found = live_grpc()
    channels = [channel_target(c) for c in found.channels]
    return [t for t in channels if t in targets], len(found.servers)


async def _pending_settles(baseline: int, seconds: float = 2.0) -> int:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while (pending := len(live_grpc().pending_callbacks)) > baseline and loop.time() < deadline:
        await asyncio.sleep(0.02)
    return pending


async def test_stop_during_in_flight_replication_leaves_nothing_alive(clusters) -> None:
    servers_before = len(live_grpc().servers)
    pending_before = len(live_grpc().pending_callbacks)
    cluster: LocalCluster = clusters(write_mode="quorum")
    await _bootstrap(cluster)
    # Every write's replication to node-b and node-c is in flight when the nodes stop.
    cluster.nodes["node-a"].dispatcher.replicator._simulate_latency_seconds = 0.5
    writes = [asyncio.create_task(cluster.command("node-a", "SET", f"k{i}", "v")) for i in range(5)]
    await asyncio.sleep(0.2)

    loop = asyncio.get_running_loop()
    started = loop.time()
    await asyncio.gather(*(cluster.stop(n) for n in NODE_IDS))
    elapsed = loop.time() - started
    await asyncio.gather(*writes, return_exceptions=True)

    channels, servers = _ours(cluster)
    assert channels == [], f"channels still open to the stopped cluster: {channels}"
    assert servers == servers_before, "every node's gRPC server stopped"
    assert await _pending_settles(pending_before) <= pending_before
    assert elapsed < 5, f"stopping three nodes took {elapsed:.1f} s"


async def test_stop_twice_and_concurrently(clusters) -> None:
    cluster: LocalCluster = clusters()
    await _bootstrap(cluster)
    node = cluster.nodes["node-b"]
    await asyncio.gather(node.stop(), node.stop())
    await node.stop()
    assert not node._grpc_server._server.is_running()


@pytest.mark.parametrize("taken", ["client", "grpc"])
async def test_stop_after_a_failed_start(clusters, taken: str) -> None:
    """A port already in use fails start() part-way (gRPC: before the server starts;
    client: after the gRPC server and the majority monitor are running)."""
    servers_before = len(live_grpc().servers)
    cluster: LocalCluster = clusters()
    port = cluster.tcp["node-a"] if taken == "client" else cluster.grpc["node-a"]
    blocker = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", port)
    node = MiniRedisNode(cluster.config("node-a"))
    try:
        with pytest.raises((OSError, RuntimeError)):
            await node.start()
    finally:
        blocker.close()
        await blocker.wait_closed()
    await node.stop()
    await node.stop()
    channels, servers = _ours(cluster)
    assert channels == [] and servers == servers_before


async def test_stop_before_start(clusters) -> None:
    cluster: LocalCluster = clusters()
    node = MiniRedisNode(cluster.config("node-a"))
    await node.stop()
    await node.stop()
