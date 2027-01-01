"""P9 M2a: a write's outcome is decided when its entry applies, by the same code on every
node (``replication/state_machine.py``), and the leader's client gets that result.

Checked on a real three-node Raft cluster (quorum mode): every node's result for every
entry (``NodeLog.on_result``) is the same, and it is the reply the leader's client got,
for accepted and refused writes alike: a stale FENCED_SET is logged and refused with the
text the leader's plan used to give (golden ``replies.json``), a DEL or EXPIRE of a
missing key is logged and answers ``:0``, and a session request is answered from the
replicated session table.
"""

from __future__ import annotations

import asyncio
from typing import Any

from miniredis.replication.raft_log import Position
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    STEADY_LEADER_TIMEOUT_MS,
    _wait_until,
    cluster_factory,
)
from tests.test_raft import raft_cluster, wait_for_leader  # noqa: F401

STALE = b"-ERR stale fencing token 1:5:2:n1 (current high-water mark is 1:5:2:n1)\r\n"
LOWER = b"-ERR stale fencing token 1:5:1:n1 (current high-water mark is 1:5:2:n1)\r\n"


async def test_every_replica_computes_the_reply_the_leaders_client_got(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    logs = {n: cluster.nodes[n].election.node_log for n in NODE_IDS}
    results: dict[str, dict[Position, Any]] = {n: {} for n in NODE_IDS}
    for n, log in logs.items():
        log.on_result = lambda entry, result, n=n: results[n].__setitem__(entry.position, result)

    sent: list[tuple[tuple[str, ...], bytes, Position]] = []

    async def send(*args: str) -> bytes:
        reply = await raw(cluster.tcp[leader], *args)
        sent.append((args, reply, logs[leader].last()))
        return reply

    assert await send("SET", "a", "1") == b"+OK\r\n"
    assert await send("FENCED_SET", "f", "v1", "1:5:2:n1") == b"+OK\r\n"
    assert await send("FENCED_SET", "f", "v2", "1:5:2:n1") == STALE
    assert await send("FENCED_SET", "f", "v3", "1:5:1:n1") == LOWER
    assert await send("DEL", "missing") == b":0\r\n"
    assert await send("DEL", "a") == b":1\r\n"
    assert await send("EXPIRE", "missing", "10") == b":0\r\n"
    assert await send("EXPIRE", "f", "100") == b":1\r\n"
    client = (await send("SESSION", "OPEN")).split(b"\r\n")[1].decode()
    assert await send("REQ", client, "1", "0", "SET", "s", "x") == b"+OK\r\n"
    assert await send("REQ", client, "2", "1", "DEL", "nothing") == b":0\r\n"

    last = logs[leader].last()
    await _wait_until(
        lambda: all(log.applied >= last for log in logs.values()), 5, "every node applied it all"
    )
    positions = [position for _, _, position in sent]
    assert len(set(positions)) == len(positions), "every command above is one log entry"
    for args, reply, position in sent:
        on_nodes = {n: results[n].get(position) for n in NODE_IDS}
        assert set(on_nodes.values()) == {reply}, (
            f"{args} at {position}: client got {reply!r}, nodes {on_nodes}"
        )
    assert cluster.nodes[leader].store.get(b"f") == b"v1", "the refused FENCED_SETs changed nothing"
    for n in NODE_IDS:
        assert cluster.nodes[n].store.get_watermark(b"f") is not None
        assert cluster.nodes[n].store.get(b"f") == b"v1" and cluster.nodes[n].store.get(b"a") is None


async def test_a_session_retry_is_answered_from_the_table_without_an_entry(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    log = cluster.nodes[leader].election.node_log
    client = (await cluster.command(leader, "SESSION", "OPEN")).decode()
    assert await cluster.command(leader, "REQ", client, "1", "0", "DEL", "nothing") == b":0"
    before = log.last()
    assert await cluster.command(leader, "REQ", client, "1", "0", "DEL", "nothing") == b":0"
    assert log.last() == before, "the cached reply needs no new entry"


async def raw(port: int, *args: str) -> bytes:
    """One command's reply exactly as sent (RESP bytes: a line, or a bulk string)."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(f"*{len(args)}\r\n".encode() + b"".join(f"${len(a)}\r\n{a}\r\n".encode() for a in args))
        await writer.drain()
        header = await asyncio.wait_for(reader.readline(), 5)
        if header.startswith(b"$") and header != b"$-1\r\n":
            return header + await asyncio.wait_for(reader.readexactly(int(header[1:-2]) + 2), 5)
        return header
    finally:
        writer.close()
