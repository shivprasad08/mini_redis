"""P6 leader redirects: the reply a Raft log node gives instead of serving a command only
the leader serves (miniredis.redirect), and the CLI following it."""

from __future__ import annotations

import asyncio

import pytest

from miniredis import cli_client
from miniredis.redirect import NO_LEADER, NOT_READY, STOPPING, LeaderHint, parse_leader
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    _free_ports,
    _wait_until,
    cluster_factory,
    refused_not_leader,
    steer_election,
)


def _hint(leader: str, address: str, node_id: str = "node-b") -> LeaderHint:
    return LeaderHint(node_id, lambda: (leader, address))


def test_the_reply_names_the_leader_or_says_why_there_is_none() -> None:
    assert _hint("node-a", "10.0.0.1:6380").reply() == "LEADER node-a 10.0.0.1:6380"
    assert _hint("", "").reply() == NO_LEADER == "TRYAGAIN no leader elected yet"
    assert _hint("node-b", "10.0.0.2:6380").reply() == NOT_READY, "elected, its NOOP not applied yet"
    stopping = _hint("node-b", "10.0.0.2:6380")
    stopping.stopping = True
    assert stopping.reply() == STOPPING
    assert _hint("node-a", "").reply() == "TRYAGAIN leader node-a has no known client address"
    assert _hint("node-a", "10.0.0.1:6380").current() == ("node-a", "10.0.0.1:6380")
    assert _hint("", "").current() == (None, None)


@pytest.mark.parametrize(
    "message,parsed",
    [
        ("LEADER node-a 10.0.0.1:6380", ("node-a", "10.0.0.1:6380")),
        ("LEADER node-a", None),
        ("LEADER node-a not-an-address", None),
        ("TRYAGAIN no leader elected yet", None),
        ("ERR node is not primary", None),
    ],
)
def test_parse_leader(message: str, parsed) -> None:
    assert parse_leader(message) == parsed


async def _cli(monkeypatch, capsys, port: int, lines: list[str], **kwargs) -> list[str]:
    async def typed(prompt: str) -> str:
        if not lines:
            raise EOFError
        await asyncio.sleep(0)
        return lines.pop(0)

    monkeypatch.setattr(cli_client, "async_input", typed)
    await cli_client.run_client("127.0.0.1", port, **kwargs)
    await asyncio.sleep(0.05)
    return capsys.readouterr().out.splitlines()


async def _redirecting_server(target: str):
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while await reader.read(4096):
            writer.write(f"-LEADER node-z {target}\r\n".encode())
            await writer.drain()
        writer.close()

    return await asyncio.start_server(handle, "127.0.0.1", 0)


async def test_the_cli_shows_the_redirect_with_no_redirect(monkeypatch, capsys) -> None:
    server = await _redirecting_server("127.0.0.1:1")
    try:
        port = server.sockets[0].getsockname()[1]
        out = await _cli(monkeypatch, capsys, port, ["SET k v"], redirect=False)
    finally:
        server.close()
        await server.wait_closed()
    assert out[-1] == "(error) LEADER node-z 127.0.0.1:1"


async def test_the_cli_says_when_the_leader_is_not_reachable_from_here(monkeypatch, capsys) -> None:
    dead = f"127.0.0.1:{_free_ports(1)[0]}"
    server = await _redirecting_server(dead)
    try:
        port = server.sockets[0].getsockname()[1]
        out = await _cli(monkeypatch, capsys, port, ["SET k v"])
    finally:
        server.close()
        await server.wait_closed()
    assert out[-1] == f"(error) LEADER node-z {dead}: not reachable from here (pass --node node-z=HOST:PORT)"


async def test_the_cli_maps_a_node_id_to_the_address_given_with_node(monkeypatch, capsys) -> None:
    """--node node-z=HOST:PORT wins over the address in the redirect (a container name)."""
    target_seen: list[str] = []

    async def leader(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while await reader.read(4096):
            target_seen.append("leader")
            writer.write(b"+OK\r\n")
            await writer.drain()
        writer.close()

    leader_server = await asyncio.start_server(leader, "127.0.0.1", 0)
    follower = await _redirecting_server("node-z:6380")
    try:
        leader_port = leader_server.sockets[0].getsockname()[1]
        out = await _cli(
            monkeypatch,
            capsys,
            follower.sockets[0].getsockname()[1],
            ["SET k v", "SET k w"],
            nodes={"node-z": ("127.0.0.1", leader_port)},
        )
    finally:
        for server in (leader_server, follower):
            server.close()
            await server.wait_closed()
    assert out == [
        out[0],  # "Connecting to ..."
        out[1],  # "Connected. ..."
        f"-> redirected to leader node-z at 127.0.0.1:{leader_port}",
        "OK",
        "OK",
    ], out
    assert target_seen == ["leader", "leader"], "the REPL stays connected to the leader"


@pytest.mark.parametrize(
    "reply,retried",
    [
        (b"-LEADER node-a 127.0.0.1:6380", True),
        (b"-TRYAGAIN no leader elected yet", True),
        (b"-TRYAGAIN leader not ready yet", True),
        (b"-TRYAGAIN node is shutting down", True),
        (b"-ERR node is not primary", True),
        (b"-ERR write outcome unknown (not committed within 2s)", False),
        (b"-ERR write outcome unknown (the leader stepped down)", False),
        (b"-ERR quorum not reached, write not applied", False),
        (b"-ERR write applied but not durable: fsync failed", False),
        (b"+OK", False),
    ],
)
def test_the_test_retry_helpers_retry_only_pre_apply_refusals(reply: bytes, retried: bool) -> None:
    """leader_write and leader_transaction re-send only on these (refused before anything
    was logged); an unknown outcome is returned to the test, never re-sent."""
    assert refused_not_leader(reply) is retried


async def test_a_deposed_leader_redirects_once_it_learns_the_new_leader(cluster_factory, tmp_path) -> None:  # noqa: F811
    """node-a is cut off and steps down when its lease ends: while it knows no leader it
    answers -TRYAGAIN no leader elected yet, even after node-c is elected on the other
    side. Once healed it hears node-c's heartbeats and redirects to node-c."""
    cluster = cluster_factory(election_algo="raft", write_mode="quorum", data_dir=tmp_path)
    await cluster.start(*NODE_IDS)
    await steer_election(cluster, "node-a")
    node_a = cluster.nodes["node-a"].election
    cluster.faults.isolate("node-a")
    await _wait_until(lambda: node_a.role == "replica", 5, "node-a's lease ends")
    assert await cluster.command("node-a", "SET", "k", "v") == b"-TRYAGAIN no leader elected yet"
    await steer_election(cluster, "node-c", followers=["node-b"])
    assert node_a.current_primary_id == "", "cut off: it has not heard of node-c"
    assert await cluster.command("node-a", "SET", "k", "v") == b"-TRYAGAIN no leader elected yet"
    assert await cluster.command("node-a", "GET", "k") == b"-TRYAGAIN no leader elected yet"

    cluster.faults.heal()
    await _wait_until(lambda: node_a.current_primary_id == "node-c", 10, "node-a hears node-c")
    redirect = f"-LEADER node-c 127.0.0.1:{cluster.tcp['node-c']}".encode()
    assert await cluster.command("node-a", "SET", "k", "v") == redirect
    assert await cluster.command("node-a", "STALENESS") == redirect
