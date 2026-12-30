"""M25 tests: HTTP gateway endpoints and dashboard over a real in-process cluster."""

from __future__ import annotations

import asyncio
import json

import pytest

from miniredis.gateway import serve
from tests.test_leader_recovery import NODE_IDS, LocalCluster, _free_ports, steer_election
from tests.test_node_stop import _running_handlers


async def http(
    port: int, method: str, path: str, body: bytes | None = None, headers: str = ""
) -> tuple[int, dict | str]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    extra = f"Content-Length: {len(body)}\r\n" if body is not None else ""
    writer.write(f"{method} {path} HTTP/1.1\r\nHost: x\r\n{extra}{headers}\r\n".encode() + (body or b""))
    await writer.drain()
    raw = await asyncio.wait_for(reader.read(), 30)
    writer.close()
    head, _, payload = raw.partition(b"\r\n\r\n")
    status = int(head.split()[1])
    ctype = next(l for l in head.decode().split("\r\n") if l.lower().startswith("content-type"))
    return status, json.loads(payload) if "json" in ctype else payload.decode()


@pytest.fixture
async def gateway():
    cluster = LocalCluster()
    await cluster.start(*NODE_IDS)
    await steer_election(cluster, "node-a", timeout=10)
    port = _free_ports(1)[0]
    server = await serve([f"127.0.0.1:{cluster.tcp[n]}" for n in NODE_IDS], "127.0.0.1", port)
    yield cluster, port
    server.close()
    await server.wait_closed()
    await cluster.close()


async def test_put_get_and_ttl(gateway) -> None:
    cluster, port = gateway
    status, body = await http(port, "PUT", "/kv/greeting", b'{"value": "hello"}')
    assert status == 200 and body["stored"] and body["primary"].endswith(f":{cluster.tcp['node-a']}")
    assert await http(port, "GET", "/kv/greeting") == (200, {"key": "greeting", "value": "hello"})
    status, body = await http(port, "PUT", "/kv/temp%20key", b'{"value": "x", "ttl": 60}')
    assert status == 200 and body["key"] == "temp key"


async def test_missing_key_and_invalid_input(gateway) -> None:
    _, port = gateway
    assert (await http(port, "GET", "/kv/nope"))[0] == 404
    cases = [
        ("PUT", "/kv/k", b"not json"),
        ("PUT", "/kv/k", b'{"value": 5}'),
        ("PUT", "/kv/k", b'{"value": "v", "ttl": 0}'),
        ("PUT", "/kv/k", b'{"value": "v", "ttl": true}'),
        ("PUT", "/kv/k", b'{"value": "v", "extra": 1}'),
        ("PUT", "/kv/", b'{"value": "v"}'),
        ("GET", "/kv/" + "x" * 600, None),
    ]
    for method, path, body in cases:
        assert (await http(port, method, path, body))[0] == 400, (method, path, body)
    assert (await http(port, "PUT", "/kv/k"))[0] == 411
    assert (await http(port, "DELETE", "/kv/k"))[0] == 405
    assert (await http(port, "GET", "/nowhere"))[0] == 404


async def test_status_and_dashboard(gateway) -> None:
    _, port = gateway
    status, body = await http(port, "GET", "/status")
    assert status == 200 and body["primary"] == "node-a" and body["available"]
    assert {n["node_id"]: (n["role"], n["healthy"], n["lag"]) for n in body["nodes"]} == {
        "node-a": ("primary", True, 0),
        "node-b": ("replica", True, 0),
        "node-c": ("replica", True, 0),
    }
    status, html = await http(port, "GET", "/")
    assert status == 200 and 'fetch("/status"' in html and "setInterval(refresh, 2000)" in html
    for section in ('id="overview"', 'id="kv"', 'id="concepts"', 'id="present"'):
        assert section in html


async def test_verify_and_snapshot_endpoints(gateway) -> None:
    _, port = gateway
    assert (await http(port, "PUT", "/kv/k", b'{"value": "v"}'))[0] == 200
    status, body = await http(port, "GET", "/verify")
    assert status == 200 and len(body["nodes"]) == 3
    # Nodes in this harness run without a data dir, so VERIFY truthfully reports that.
    assert all(n["ok"] is False and "persistence is disabled" in n["error"] for n in body["nodes"])
    status, body = await http(port, "POST", "/snapshot")
    assert status == 200 and body["status"] == "COMPLETED" and body["summary"]["channels_closed"] == 6
    assert (await http(port, "GET", "/snapshot"))[0] == 405


async def test_status_reflects_failover_and_gateway_keeps_writing(gateway) -> None:
    cluster, port = gateway
    await cluster.stop("node-a")
    status, body = await http(port, "PUT", "/kv/after", b'{"value": "failover"}')
    assert status == 200, body
    _, body = await http(port, "GET", "/status")
    assert body["primary"] in ("node-b", "node-c") and [body["primary"]] == cluster.primaries()
    assert (
        next(n for n in body["nodes"] if n["address"].endswith(str(cluster.tcp["node-a"])))["healthy"]
        is False
    )
    assert await http(port, "GET", "/kv/after") == (200, {"key": "after", "value": "failover"})


async def test_unavailable_cluster_returns_503() -> None:
    port = _free_ports(1)[0]
    server = await serve(
        [f"127.0.0.1:{p}" for p in _free_ports(2)], "127.0.0.1", port, max_attempts=2, timeout=0.5
    )
    try:
        status, body = await http(port, "GET", "/status")
        assert status == 503 and body["available"] is False
        assert all(n["healthy"] is False for n in body["nodes"])
        assert (await http(port, "GET", "/kv/k"))[0] == 503
        assert (await http(port, "PUT", "/kv/k", b'{"value": "v"}'))[0] == 503
    finally:
        server.close()
        await server.wait_closed()


async def test_members_endpoint(gateway) -> None:
    _, port = gateway
    status, body = await http(port, "GET", "/members")
    assert status == 200 and body["config_epoch"] == 0 and body["majority"] == 2
    assert {m["node_id"]: m["voter"] for m in body["members"]} == {
        "node-a": True,
        "node-b": True,
        "node-c": True,
    }
    assert all(m["status"] in ("ALIVE", "UNKNOWN") for m in body["members"])
    status, html = await http(port, "GET", "/")
    assert 'fetch("/members"' in html


async def test_an_outcome_unknown_write_is_a_504_and_never_resent() -> None:
    """P5: the gateway maps the Raft log's "write outcome unknown" to 504 with
    ``"outcome": "unknown"`` (and, on a cluster without sessions, the smart client
    sends it once)."""
    from tests.test_smart_client import OutcomeUnknownPrimary

    primary = OutcomeUnknownPrimary()
    node = await asyncio.start_server(primary.handle, "127.0.0.1", 0)
    port = _free_ports(1)[0]
    server = await serve([f"127.0.0.1:{node.sockets[0].getsockname()[1]}"], "127.0.0.1", port)
    try:
        status, body = await http(port, "PUT", "/kv/k", json.dumps({"value": "v"}).encode())
        assert status == 504 and body["outcome"] == "unknown", body
        assert "write outcome unknown" in body["error"]
        assert primary.sent.count("SET") == 1
        status, body = await http(
            port, "POST", "/txn", json.dumps({"ops": [{"op": "SET", "key": "a", "value": "1"}]}).encode()
        )
        assert status == 504 and body["outcome"] == "unknown", body
        assert primary.sent.count("EXEC") == 1
    finally:
        server.close()
        await server.wait_closed()
        node.close()
        await node.wait_closed()


async def test_a_transaction_sent_to_a_follower_is_replayed_on_the_leader(gateway) -> None:
    """P6: the gateway's client believes node-b leads; EXEC there answers -LEADER and the
    whole MULTI block is replayed on node-a (nothing was applied on node-b)."""
    from miniredis.gateway import Gateway
    from miniredis.smart_client import SmartClient

    cluster, _ = gateway
    client = SmartClient([f"127.0.0.1:{cluster.tcp[n]}" for n in NODE_IDS], max_attempts=2, backoff=5.0)
    client.primary = f"127.0.0.1:{cluster.tcp['node-b']}"
    port = _free_ports(1)[0]
    server = await asyncio.start_server(Gateway(client).handle, "127.0.0.1", port)
    try:
        ops = {"ops": [{"op": "SET", "key": "a", "value": "1"}, {"op": "DEL", "key": "b"}]}
        status, body = await http(port, "POST", "/txn", json.dumps(ops).encode())
        assert status == 200 and body["committed"], body
        assert client.redirects == 1 and client.primary == f"127.0.0.1:{cluster.tcp['node-a']}"
        assert await http(port, "GET", "/kv/a") == (200, {"key": "a", "value": "1"})
    finally:
        server.close()
        await server.wait_closed()


async def test_closing_the_gateway_leaves_no_request_handler_running() -> None:
    """A client that connects and never sends its request keeps its handler waiting in
    readline(): wait_closed() returns only once every handler has ended, within the
    bound (client_connections), as Node.stop() does for the client port."""
    from miniredis.client_connections import ABORT_SECONDS, FLUSH_SECONDS

    port, unreachable = _free_ports(2)
    server = await serve([f"127.0.0.1:{unreachable}"], "127.0.0.1", port, max_attempts=1, timeout=0.2)
    _, silent = await asyncio.open_connection("127.0.0.1", port)
    try:
        await _wait_for_handlers(1)
        loop = asyncio.get_running_loop()
        started = loop.time()
        server.close()
        await asyncio.wait_for(server.wait_closed(), 10)
        took = loop.time() - started
        assert _running_handlers("serve.<locals>.handle") == [], "no handler outlives wait_closed()"
        assert took < FLUSH_SECONDS + 2 * ABORT_SECONDS + 1, f"closing took {took:.2f}s"
    finally:
        silent.transport.abort()


async def _wait_for_handlers(count: int) -> None:
    for _ in range(200):
        if len(_running_handlers("serve.<locals>.handle")) == count:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"expected {count} running gateway handler(s)")
