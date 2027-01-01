"""Node.stop() leaves nothing alive in gRPC, is idempotent and safe after a failed start (item (l))."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable

import pytest

from miniredis.node import MiniRedisNode
from tests.grpc_objects import channel_target, live_grpc
from tests.test_leader_recovery import NODE_IDS, PRODUCTION_RAFT_TIMING, LocalCluster, _bootstrap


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
        await asyncio.sleep(0.1)  # each check walks the heap on the shared loop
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


async def test_stop_answers_writes_in_flight_behind_an_uncommitted_one(clusters, caplog) -> None:
    """Shutdown takes the write path away before it closes the replicator: writes in
    flight are answered at once, nothing is appended after the replicator closes, and no
    lease step-down follows. Since P9 M2b the commit lock no longer covers the commit
    wait, so writes behind an uncommitted one are appended too (not queued on the lock):
    at the step-down their outcome is unknown, like the first one's (before M2b they
    waited on the lock and were refused "shutting down"). No drain (shutdown_drain_ms
    0): the step-down a crash leaves its clients with; ``test_planned_stop`` drains."""
    cluster: LocalCluster = clusters(write_mode="quorum", raft_timing=PRODUCTION_RAFT_TIMING)
    await _bootstrap(cluster)
    leader = cluster.nodes["node-a"]
    leader._config.shutdown_drain_ms = 0
    replicator = leader.dispatcher.replicator
    node_log = replicator.node_log
    closed_at, proposed_after_close = [], []
    close, propose = replicator.aclose, replicator.propose

    async def recording_aclose() -> None:
        closed_at.append(node_log.last())
        await close()

    def recording_propose(write, *args, **kwargs):
        if closed_at:
            proposed_after_close.append(write)
        return propose(write, *args, **kwargs)

    replicator.aclose, replicator.propose = recording_aclose, recording_propose
    for follower in ("node-b", "node-c"):
        cluster.faults.block("node-a", follower, {"AppendEntries"})
    first = asyncio.create_task(cluster.command("node-a", "SET", "first", "v"))
    await asyncio.sleep(0.2)  # its entry cannot commit
    queued = [asyncio.create_task(cluster.command("node-a", "SET", f"q{i}", "v")) for i in range(3)]
    await asyncio.sleep(0.1)
    caplog.set_level(logging.WARNING)

    loop = asyncio.get_running_loop()
    started = loop.time()
    await cluster.stop("node-a")
    replies = await asyncio.gather(first, *queued)
    answered = loop.time() - started
    await asyncio.sleep(1.5)  # past the 1 s lease: a stale lease check would log by now

    assert replies == [b"-ERR write outcome unknown (the leader stepped down)"] * 4
    assert answered < 1.0, f"the writes were answered {answered:.2f} s after stop() began"
    assert closed_at and node_log.last() == closed_at[0], "an entry was appended after aclose()"
    # The write path was taken away before aclose(), as on a step-down: no write reached
    # the replicator after it closed (its own refusal is a backstop).
    assert leader.dispatcher.replicator is None and not leader.dispatcher.writes_enabled
    assert proposed_after_close == []
    step_downs = [r.getMessage() for r in caplog.records if "node-a stepping down" in r.getMessage()]
    assert step_downs == []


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


async def _idle_client(
    cluster: LocalCluster, node_id: str
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """A connected client whose connection the server has accepted (it answered)."""
    reader, writer = await asyncio.open_connection("127.0.0.1", cluster.tcp[node_id])
    writer.write(b"*1\r\n$4\r\nPING\r\n")
    assert await asyncio.wait_for(reader.readline(), 5) == b"+PONG\r\n"
    return reader, writer


async def test_stop_closes_connected_clients(clusters) -> None:
    """Since Python 3.12 Server.wait_closed() waits for every client connection: a client
    that stays connected must not keep stop() from finishing."""
    cluster: LocalCluster = clusters()
    await _bootstrap(cluster)
    reader, writer = await _idle_client(cluster, "node-a")
    try:
        await asyncio.wait_for(cluster.nodes["node-a"].stop(), 10)
        assert await asyncio.wait_for(reader.read(), 5) == b"", "the client sees the connection close"
    finally:
        writer.close()


async def test_stop_is_not_held_up_by_a_client_that_does_not_read(clusters) -> None:
    cluster: LocalCluster = clusters()
    await _bootstrap(cluster)
    _, writer = await _idle_client(cluster, "node-a")
    try:
        assert await cluster.command("node-a", "SET", "big", "x" * 1_000_000) == b"+OK"
        writer.write(b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n" * 64)  # replies nobody reads
        await asyncio.sleep(0.5)
        await asyncio.wait_for(cluster.nodes["node-a"].stop(), 10)
    finally:
        writer.transport.abort()


def _running_handlers(qualname: str) -> list[asyncio.Task]:
    """Tasks still running a connection handler (by its coroutine's qualified name)."""
    return [
        t
        for t in asyncio.all_tasks()
        if not t.done() and getattr(t.get_coro(), "__qualname__", None) == qualname
    ]


async def test_stop_leaves_no_client_handler_running(clusters) -> None:
    """CI run 52739296777 (windows py3.12): a handler blocked in drain() to a client that
    does not read outlived stop() ("left running after the test: run_server.<locals>.
    _client_connected"). stop() now aborts and cancels it within its bound, and returns
    only once every handler task has ended."""
    from miniredis.client_connections import ABORT_SECONDS, FLUSH_SECONDS

    cluster: LocalCluster = clusters()
    await _bootstrap(cluster)
    _, stalled = await _idle_client(cluster, "node-a")
    _, idle = await _idle_client(cluster, "node-a")
    try:
        assert await cluster.command("node-a", "SET", "big", "x" * 1_000_000) == b"+OK"
        stalled.write(b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n" * 64)  # replies nobody reads
        await asyncio.sleep(0.5)
        assert len(_running_handlers("run_server.<locals>._client_connected")) == 2
        loop = asyncio.get_running_loop()
        started = loop.time()
        await asyncio.wait_for(cluster.nodes["node-a"].stop(), 10)
        took = loop.time() - started
        assert _running_handlers("run_server.<locals>._client_connected") == [], "no handler outlives stop()"
        assert took < FLUSH_SECONDS + 2 * ABORT_SECONDS + 2, f"stop() took {took:.2f}s"
    finally:
        stalled.transport.abort()
        idle.transport.abort()


async def test_serve_forever_can_be_cancelled_while_a_client_is_connected(clusters) -> None:
    """Ctrl+C cancels serve_forever(), then main() calls stop()."""
    cluster: LocalCluster = clusters()
    await _bootstrap(cluster)
    node = cluster.nodes["node-a"]
    serving = asyncio.create_task(node.serve_forever())
    _, writer = await _idle_client(cluster, "node-a")
    try:
        serving.cancel()
        done, _ = await asyncio.wait({serving}, timeout=5)
        assert done, "serve_forever() did not end"
        await asyncio.wait_for(node.stop(), 10)
    finally:
        writer.close()
