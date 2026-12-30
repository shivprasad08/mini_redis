"""Exact reply bytes from a real Raft cluster (P6): what clients actually get.

tests/test_golden_replies.py records replies from a Dispatcher with fakes, which has no
election and no Raft log (it stands for a node without the log: Bully or Ring). Here each
case starts a real in-process 3-node cluster in quorum mode (Raft election and log, data
dirs), steers node-a in as the leader, and sends commands over TCP to the leader, a
follower, or a node that knows no leader. The replies are compared byte for byte with
tests/golden/raft_replies.json, after normalization of what differs between runs:
ports become ``<tcp:node-x>``, ROLE's and READMODE's volatile values (terms,
sequences, Merkle root, staleness) become placeholders (bulk lengths are recomputed), and
the client id SESSION OPEN returns becomes ``<client-id>``. A step's ``<client-id>``
argument is the id the case's latest SESSION OPEN returned.

Regenerate only for an intended, approved change:

    MINIREDIS_UPDATE_GOLDEN=1 python -m pytest tests/test_golden_raft.py
"""

from __future__ import annotations

import asyncio
import json
import os
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from tests.test_leader_recovery import NODE_IDS, LocalCluster, _wait_until, cluster_factory, steer_election  # noqa: F401

# MINIREDIS_GOLDEN_RAFT=<path>: record or compare elsewhere (a candidate to review first).
GOLDEN = Path(
    os.environ.get("MINIREDIS_GOLDEN_RAFT") or Path(__file__).parent / "golden" / "raft_replies.json"
)
UPDATE = os.environ.get("MINIREDIS_UPDATE_GOLDEN") == "1"
TOKEN = "1:5:2:n1"
CLIENT = "<client-id>"
STEADY_MS = 5000  # election timeout: no lease step-down on a loaded machine while a case runs
VOLATILE = {
    "epoch": "<term>",
    "replication_epoch": "<term>",
    "last_applied_sequence": "<seq>",
    "merkle_root": "<merkle>",
    "last_repair": "<repair>",
    "staleness_ms": "<ms>",
}

# A step: (node, connection name, command). READMODE is per connection.
Step = tuple[str, str, list[str]]


@dataclass
class Case:
    steps: list[Step]
    cluster: dict[str, Any] = field(default_factory=dict)
    start: tuple[str, ...] = NODE_IDS  # only node-a: no leader can be elected
    setup: Callable[[LocalCluster], Awaitable[None]] | None = None


def on(node: str, *commands: list[str], conn: str = "c1") -> list[Step]:
    return [(node, conn, command) for command in commands]


async def k_on_node_b(cluster: LocalCluster) -> None:
    """k = v, applied on node-b (its stale reads then return v, never an older state)."""
    assert await cluster.command("node-a", "SET", "k", "v") == b"+OK"
    await _wait_until(lambda: cluster.nodes["node-b"].store.get(b"k") == b"v", 5, "node-b applied k")


async def k_on_node_b_then_block_read_index(cluster: LocalCluster) -> None:
    await k_on_node_b(cluster)
    cluster.faults.block("node-b", "node-a", {"ReadIndex"})


CASES: dict[str, Case] = {
    "raft_leader": Case(
        on(
            "node-a",
            ["SET", "k", "v"],
            ["GET", "k"],
            ["EXISTS", "k"],
            ["EXPIRE", "k", "100"],
            ["DEL", "k"],
            ["GET", "k"],
            ["MULTI"],
            ["SET", "a", "1"],
            ["DEL", "k"],
            ["EXEC"],
            ["GET", "a"],
            ["FENCED_SET", "fk", "v", TOKEN],
            ["READMODE"],
            ["READMODE", "STALE", "60000"],
            ["READMODE"],
            ["GET", "a"],
            ["READMODE", "LINEARIZABLE"],
            ["ROLE"],
        )
    ),
    "raft_follower": Case(
        on("node-a", ["SET", "k", "v"])
        + on(
            "node-b",
            ["GET", "k"],
            ["EXISTS", "k"],
            ["SET", "k", "x"],
            ["DEL", "k"],
            ["EXPIRE", "k", "5"],
            ["FENCED_SET", "fk", "v", TOKEN],
            ["MULTI"],
            ["SET", "a", "1"],
            ["EXEC"],
            ["STALENESS"],
            ["READMODE", "STALE", "60000"],
            ["GET", "k"],
            ["ROLE"],
        )
    ),
    "raft_follower_reads_off": Case(
        on("node-b", ["GET", "k"], ["EXISTS", "k"], ["READMODE", "STALE", "60000"], ["GET", "k"]),
        cluster={"follower_reads": False},
        setup=k_on_node_b,
    ),
    "raft_leader_unreachable_for_reads": Case(
        on("node-b", ["GET", "k"], ["READMODE", "STALE", "60000"], ["GET", "k"]),
        setup=k_on_node_b_then_block_read_index,
    ),
    "raft_sessions": Case(
        on(
            "node-a",
            ["SESSION", "OPEN"],
            ["REQ", CLIENT, "1", "0", "SET", "k", "v"],
            ["REQ", CLIENT, "1", "0", "SET", "k", "v"],
            ["REQ", CLIENT, "2", "1", "DEL", "k"],
            ["REQ", CLIENT, "2", "1", "DEL", "k"],
            ["REQ", CLIENT, "3", "2", "SET", "k", "w", "EX", "100"],
            ["REQ", CLIENT, "4", "3", "EXPIRE", "k", "200"],
            ["REQ", CLIENT, "1", "0", "SET", "k", "v"],
            ["GET", "k"],
            ["REQ", "9.9", "1", "0", "SET", "k", "v"],
            ["REQ", CLIENT, "5", "4", "GET", "k"],
            ["REQ", CLIENT, "5", "4", "FENCED_SET", "fk", "v", TOKEN],
            ["REQ", CLIENT, "5", "4", "MULTI"],
            ["REQ", CLIENT, "5", "4", "NOSUCH", "k"],
            ["REQ", CLIENT, "5", "4", "SET", "k"],
            ["REQ", CLIENT, "5", "5", "SET", "k", "v"],
            ["REQ", CLIENT, "five", "4", "SET", "k", "v"],
            ["REQ", CLIENT, "5", "4"],
            ["SESSION", "CLOSE"],
            ["SESSION"],
        )
        + on("node-b", ["SESSION", "OPEN"], ["REQ", CLIENT, "5", "4", "SET", "k", "v"])
    ),
    "raft_no_leader": Case(
        on(
            "node-a",
            ["SESSION", "OPEN"],
            ["REQ", "1.1", "1", "0", "SET", "k", "v"],
            ["SET", "k", "v"],
            ["DEL", "k"],
            ["GET", "k"],
            ["EXISTS", "k"],
            ["STALENESS"],
            ["READMODE", "STALE", "60000"],
            ["GET", "k"],
            ["ROLE"],
        ),
        start=("node-a",),
    ),
}


# ── runner ──────────────────────────────────────────────────────────────────


def _encode(args: list[str]) -> bytes:
    return f"*{len(args)}\r\n".encode() + b"".join(
        f"${len(a.encode())}\r\n".encode() + a.encode() + b"\r\n" for a in args
    )


async def _read_reply(reader: asyncio.StreamReader) -> bytes:
    """One whole RESP reply, raw (arrays included: EXEC)."""
    line = await asyncio.wait_for(reader.readline(), 10)
    if line[:1] == b"$" and line != b"$-1\r\n":
        return line + await asyncio.wait_for(reader.readexactly(int(line[1:-2]) + 2), 10)
    if line[:1] == b"*" and line != b"*-1\r\n":
        return line + b"".join([await _read_reply(reader) for _ in range(int(line[1:-2]))])
    return line


def _normalize(reply: bytes, cluster: LocalCluster, client: str = "") -> str:
    text = reply.decode("latin-1")
    if client and text == f"${len(client)}\r\n{client}\r\n":
        return f"${len(CLIENT)}\r\n{CLIENT}\r\n"
    for node in NODE_IDS:
        text = text.replace(f"127.0.0.1:{cluster.tcp[node]}", f"<tcp:{node}>")
        text = text.replace(f"127.0.0.1:{cluster.grpc[node]}", f"<grpc:{node}>")
    if text.startswith("$") and not text.startswith("$-1"):
        body = text.split("\r\n", 1)[1][:-2]
        if body.startswith("{"):
            data = json.loads(body)
            body = json.dumps({k: VOLATILE.get(k, v) if v is not None else v for k, v in data.items()})
        text = f"${len(body.encode('latin-1'))}\r\n{body}\r\n"
    return re.sub(r"\d+\.\d+ ms", "<ms> ms", text)


async def run_case(case: Case, cluster: LocalCluster) -> list[dict[str, Any]]:
    await cluster.start(*case.start)
    if case.start == NODE_IDS:
        await steer_election(cluster, "node-a")
    if case.setup is not None:
        await case.setup(cluster)
    connections: dict[tuple[str, str], tuple[asyncio.StreamReader, asyncio.StreamWriter]] = {}
    transcript: list[dict[str, Any]] = []
    client = ""  # the latest SESSION OPEN's client id
    try:
        for node, conn, command in case.steps:
            args = [client if a == CLIENT else a for a in command]
            if (node, conn) not in connections:
                connections[node, conn] = await asyncio.open_connection("127.0.0.1", cluster.tcp[node])
            reader, writer = connections[node, conn]
            writer.write(_encode(args))
            await writer.drain()
            reply = await _read_reply(reader)
            if command == ["SESSION", "OPEN"] and reply.startswith(b"$"):
                client = reply.split(b"\r\n")[1].decode()
            transcript.append(
                {"node": node, "conn": conn, "command": command, "reply": _normalize(reply, cluster, client)}
            )
    finally:
        for _, writer in connections.values():
            writer.close()
    return transcript


def _load() -> dict[str, Any]:
    return json.loads(GOLDEN.read_text(encoding="utf-8")) if GOLDEN.exists() else {}


@pytest.mark.parametrize("name", sorted(CASES))
async def test_raft_reply_bytes_match_golden(name: str, cluster_factory, tmp_path: Path) -> None:  # noqa: F811
    case = CASES[name]
    cluster = cluster_factory(
        election_algo="raft",
        write_mode="quorum",
        data_dir=tmp_path,
        raft_election_timeout_ms=STEADY_MS,
        **case.cluster,
    )
    actual = await run_case(case, cluster)
    if UPDATE:
        golden = _load()
        golden[name] = actual
        GOLDEN.write_text(json.dumps(dict(sorted(golden.items())), indent=1) + "\n", encoding="utf-8")
        return
    expected = _load().get(name)
    assert expected is not None, f"no golden replies for {name!r}; see the module docstring"
    for i, (want, got) in enumerate(zip(expected, actual, strict=True)):
        assert got == want, f"{name} step {i}: reply bytes changed"


def test_every_raft_golden_case_still_exists() -> None:
    assert sorted(_load()) == sorted(CASES)
