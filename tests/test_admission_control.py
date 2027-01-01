"""P9: admission control. A Raft leader with ``max_writes_in_flight`` writes appended and
not answered refuses new writes ``-TRYAGAIN server busy, too many writes in flight``
(nothing appended); reads are still served, a 2PC decision is never refused, and a smart
client retries the refusal after its backoff."""

from __future__ import annotations

import asyncio

from miniredis.redirect import BUSY, STOPPING
from miniredis.smart_client import SmartClient
from miniredis.write_path import WritePath
from tests.test_leader_recovery import LocalCluster, _bootstrap, _wait_until  # noqa: F401
from tests.test_node_stop import clusters  # noqa: F401
from tests.test_planned_stop import hold, release

BUSY_REPLY = b"-" + BUSY.encode()


def test_the_refusal_counts_the_writes_in_flight() -> None:
    path = WritePath()
    assert path.refusal() is None
    path.in_flight.limit = 2
    path.in_flight.add(1)
    assert path.refusal() is None
    path.in_flight.add(1)
    assert path.refusal() == BUSY_REPLY + b"\r\n"
    assert path.refusal(decided=True) is None, "a 2PC decision is never refused as busy"
    path.draining = True
    assert path.refusal() == b"-" + STOPPING.encode() + b"\r\n", "a planned stop says so"
    path.draining = False
    path.in_flight.add(-1)
    assert path.refusal() is None
    path.in_flight.limit = 0
    path.in_flight.add(5)
    assert path.refusal() is None, "0: no bound"


async def test_a_busy_leader_refuses_writes_and_still_serves_reads(clusters) -> None:  # noqa: F811
    cluster: LocalCluster = clusters(write_mode="quorum")
    await _bootstrap(cluster)
    leader = cluster.nodes["node-a"]
    path = leader.dispatcher.write_path
    assert path.in_flight.limit == 512, "the default bound is wired"
    assert await cluster.command("node-a", "SET", "before", "v") == b"+OK"
    path.in_flight.limit = 3
    hold(cluster)
    writes = [asyncio.create_task(cluster.command("node-a", "SET", f"k{i}", "v")) for i in range(3)]
    await _wait_until(lambda: path.in_flight.count == 3, 5, "three writes in flight")
    last = leader.election.node_log.last()
    reader, writer = await asyncio.open_connection("127.0.0.1", cluster.tcp["node-a"])
    writer.write(b"*3\r\n$3\r\nSET\r\n$4\r\nover\r\n$1\r\nv\r\n")
    assert await asyncio.wait_for(reader.readline(), 5) == BUSY_REPLY + b"\r\n"
    writer.write(b"*2\r\n$3\r\nGET\r\n$6\r\nbefore\r\n")
    assert await asyncio.wait_for(reader.readexactly(len(b"$1\r\nv\r\n")), 5) == b"$1\r\nv\r\n"
    writer.close()
    assert leader.election.node_log.last() == last, "the refused write was not appended"
    release(cluster)
    assert await asyncio.wait_for(asyncio.gather(*writes), 5) == [b"+OK"] * 3
    await _wait_until(lambda: path.in_flight.count == 0, 5, "none in flight")
    assert await cluster.command("node-a", "SET", "over", "v") == b"+OK"
    assert leader.store.get(b"over") == b"v"


async def test_a_smart_client_retries_a_busy_refusal(clusters) -> None:  # noqa: F811
    """The session write is refused busy while three are in flight, retried after the
    backoff, and applied once the held writes are answered."""
    cluster: LocalCluster = clusters(write_mode="quorum")
    await _bootstrap(cluster)
    leader = cluster.nodes["node-a"]
    path = leader.dispatcher.write_path
    client = SmartClient([f"127.0.0.1:{cluster.tcp['node-a']}"], timeout=5, max_attempts=10, backoff=0.1)
    await client.set("warm", "1")
    path.in_flight.limit = 3
    hold(cluster)
    writes = [asyncio.create_task(cluster.command("node-a", "SET", f"k{i}", "v")) for i in range(3)]
    await _wait_until(lambda: path.in_flight.count == 3, 5, "three writes in flight")
    retried = asyncio.create_task(client.set("late", "v"))
    await _wait_until(lambda: client.busy_refusals >= 1, 5, "the client was refused and retries")
    assert leader.store.get(b"late") is None
    release(cluster)
    await asyncio.wait_for(asyncio.gather(*writes, retried), 10)
    assert leader.store.get(b"late") == b"v"
    assert client.rediscoveries == 0, "a busy leader is still the leader: no rediscovery"
