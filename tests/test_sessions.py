"""P6 client sessions (miniredis.sessions): SESSION OPEN and REQ, exactly-once writes.

The session table is replicated state, applied from the log on every node: these tests
check its rules on their own, then on a real three-node Raft cluster: a write whose
outcome the client does not know, retried with the same request id on the next leader,
is applied once; a leader whose clock runs ahead only refuses requests; the table
survives restarts, snapshots and Merkle repairs."""

from __future__ import annotations

import asyncio
import random
import threading
import time
from typing import Any

import pytest

from miniredis import sessions
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.protocol import Command, encode_bulk_string
from miniredis.pubsub import PubSub
from miniredis.sessions import DISCARDED, EXPIRED, NEEDS_LOG, UNSUPPORTED, SessionTable
from miniredis.smart_client import SmartClient, UncertainWriteError
from miniredis.storage import Store
from miniredis.testing.chaos.workload import Endpoint, PrimaryTracker, Workload
from miniredis.testing.history import HistoryRecorder
from miniredis.testing.linearizability import check, load_jsonl
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    LocalCluster,
    _wait_until,
    cluster_factory,
    steer_election,
)
from tests.test_smart_client import OutcomeUnknownPrimary

OK = b"+OK\r\n"

# ── the session table on its own ─────────────────────────────────────


def _req(seq: int, ack: int = 0, at_ms: int = 1_000) -> dict[str, Any]:
    return {"seq": seq, "ack": ack, "at_ms": at_ms}


class _Runs:
    """A wrapped write: counts how often the table really applies it."""

    def __init__(self, reply: bytes = OK) -> None:
        self.count = 0
        self.reply = reply

    def __call__(self) -> bytes:
        self.count += 1
        return self.reply


def test_a_duplicate_request_gets_the_first_reply_and_is_not_applied_again() -> None:
    table = SessionTable()
    assert table.open("3.7", at_ms=1_000) == encode_bulk_string(b"3.7")
    first = _Runs(b":1\r\n")
    assert table.apply("3.7", _req(1), first) == b":1\r\n"
    again = _Runs(b":0\r\n")
    assert table.apply("3.7", _req(1), again) == b":1\r\n", "the cached reply, byte for byte"
    assert (first.count, again.count) == (1, 0)
    assert table.check(sessions.Request("3.7", 1, 0), now_ms=1_000) == b":1\r\n"
    assert table.check(sessions.Request("3.7", 2, 1), now_ms=1_000) is None, "not applied yet"


def test_an_unknown_session_is_refused_and_nothing_is_applied() -> None:
    table = SessionTable()
    run = _Runs()
    assert table.apply("1.1", _req(1), run) == b"-" + EXPIRED.encode() + b"\r\n"
    assert run.count == 0 and len(table) == 0, "no seq creates a session implicitly"
    assert table.check(sessions.Request("1.1", 1, 0), now_ms=0) == b"-ERR session expired\r\n"


def test_ack_drops_replies_and_later_retries_of_them_are_refused() -> None:
    table = SessionTable()
    table.open("1.1", 0)
    for seq in (1, 2, 3):
        table.apply("1.1", _req(seq, ack=0), _Runs())
    table.apply("1.1", _req(4, ack=2), _Runs())
    assert sorted(table.sessions["1.1"].replies) == [3, 4]
    run = _Runs()
    assert table.apply("1.1", _req(2, ack=2), run) == b"-" + DISCARDED.encode() + b"\r\n"
    assert run.count == 0, "acknowledged: applied before, never again"


def test_at_most_64_replies_are_kept_per_session() -> None:
    table = SessionTable()
    table.open("1.1", 0)
    for seq in range(1, 71):
        table.apply("1.1", _req(seq), _Runs())
    session = table.sessions["1.1"]
    assert len(session.replies) == 64 and min(session.replies) == 7 and session.lowest_kept == 7
    run = _Runs()
    assert table.apply("1.1", _req(6), run) == b"-ERR request already applied, reply discarded\r\n"
    assert run.count == 0


def test_expiry_follows_the_log_clock_which_never_goes_back() -> None:
    table = SessionTable(ttl_ms=1_000)
    table.open("1.1", at_ms=10_000)
    table.apply("1.1", _req(1, at_ms=10_900), _Runs())  # active: last_active moves to 10_900
    table.apply("1.1", _req(2, at_ms=5_000), _Runs())  # a leader whose clock is behind
    assert table.clock_ms == 10_900, "the log clock is the largest at_ms applied"
    run = _Runs()
    assert table.apply("1.1", _req(3, at_ms=12_000), run) == b"-ERR session expired\r\n"
    assert run.count == 0 and "1.1" not in table.sessions


def test_a_full_table_evicts_the_least_recently_active_and_its_retry_is_refused() -> None:
    """The user's acceptance case: an evicted session's retried seq 1 is refused, never
    re-applied."""
    table = SessionTable(max_sessions=2)
    table.open("1.1", at_ms=100)
    table.open("1.2", at_ms=200)
    first = _Runs()
    table.apply("1.1", _req(1, at_ms=300), first)  # 1.1 is now the most recently active
    table.open("1.3", at_ms=400)
    assert sorted(table.sessions) == ["1.1", "1.3"], "1.2 was the least recently active"
    table.open("1.4", at_ms=500)
    assert sorted(table.sessions) == ["1.3", "1.4"]
    retry = _Runs()
    assert table.apply("1.1", _req(1, at_ms=600), retry) == b"-ERR session expired\r\n"
    assert (first.count, retry.count) == (1, 0)


def test_the_table_round_trips_through_json() -> None:
    table = SessionTable()
    table.open("2.5", at_ms=1_234)
    table.apply("2.5", _req(1, at_ms=1_300), _Runs(b"$3\r\n\xff\r\n\r\n"))  # any bytes
    table.apply("2.5", _req(2, ack=0, at_ms=1_400), _Runs(b":1\r\n"))
    state = table.state()
    copy = SessionTable()
    copy.restore(state)
    assert copy.state() == state and copy.sessions["2.5"].replies[1] == b"$3\r\n\xff\r\n\r\n"
    assert SessionTable().state() is None, "an unused table adds nothing to checkpoints"


def test_a_req_entry_carries_any_key_and_value_bytes() -> None:
    key, value = b"k\xff\r\n\x00", b"\xfe\xfa\r\nv"
    raw = sessions.req_value(sessions.Request("1.1", 3, 2), 99, "SET", key, value, 0, 0)
    fields = sessions.decode(raw)
    assert (fields["key"], fields["value"], fields["seq"], fields["ack"]) == (key, value, 3, 2)


async def test_sessions_need_the_raft_log() -> None:
    """Bully and Ring nodes (no LeaderHint) refuse SESSION and REQ."""
    d = Dispatcher(Store(), PubSub(pubsub_message_framer))
    writer: Any = object()
    for args in ([b"OPEN"], [b"1.1", b"1", b"0", b"SET", b"k", b"v"]):
        name = "SESSION" if len(args) == 1 else "REQ"
        assert await d.handle_command(Command(name, args), writer) == b"-" + NEEDS_LOG.encode() + b"\r\n"
    assert d.store.get(b"k") is None


# ── a real cluster ───────────────────────────────────────────────────


async def _send(cluster: LocalCluster, node_id: str, *args: str | bytes, timeout: float = 10) -> bytes:
    """One command with binary-safe arguments; a bulk reply is returned as its body."""
    raw = [a if isinstance(a, bytes) else a.encode() for a in args]
    reader, writer = await asyncio.open_connection("127.0.0.1", cluster.tcp[node_id])
    try:
        writer.write(b"*%d\r\n" % len(raw) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in raw))
        await writer.drain()
        header = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if header.startswith(b"$") and header != b"$-1\r\n":
            body = await asyncio.wait_for(reader.readexactly(int(header[1:-2]) + 2), timeout=timeout)
            return body[:-2]
        return header.rstrip(b"\r\n")
    finally:
        writer.close()


async def _quorum_cluster(cluster_factory, tmp_path) -> LocalCluster:  # noqa: F811
    cluster = cluster_factory(election_algo="raft", write_mode="quorum", data_dir=tmp_path)
    await cluster.start(*NODE_IDS)
    await steer_election(cluster, "node-a")
    return cluster


def _hold_fsyncs(node: Any, monkeypatch) -> threading.Event:
    """*node*'s ledger becomes durable no further until the returned event is set: its
    fsyncs wait, on the ledger's thread (a stuck disk). Bounded, so a failing test's
    teardown (which lets a running fsync finish) cannot hang."""
    release = threading.Event()
    sync = node.election.node_log.ledger.group_commit
    fsync = sync.fsync

    def held(fd: int) -> None:
        release.wait(60)
        fsync(fd)

    monkeypatch.setattr(sync, "fsync", held)
    return release


def _tables_agree(cluster: LocalCluster) -> bool:
    states = [cluster.nodes[n].store.sessions.state() for n in cluster.nodes]
    return all(s == states[0] for s in states)


async def test_session_replies_on_a_cluster(cluster_factory, tmp_path) -> None:  # noqa: F811
    cluster = await _quorum_cluster(cluster_factory, tmp_path)
    client = (await _send(cluster, "node-a", "SESSION", "OPEN")).decode()
    term, seq = (int(p) for p in client.split("."))
    assert term == cluster.nodes["node-a"].election.election_epoch and seq > 1, "its entry's position"
    redirect = f"-LEADER node-a 127.0.0.1:{cluster.tcp['node-a']}".encode()
    assert await _send(cluster, "node-b", "SESSION", "OPEN") == redirect
    assert await _send(cluster, "node-b", "REQ", client, "1", "0", "SET", "k", "v") == redirect

    assert await _send(cluster, "node-a", "REQ", client, "1", "0", "SET", "k", "v") == b"+OK"
    assert await _send(cluster, "node-a", "REQ", client, "2", "1", "DEL", "k") == b":1"
    # A retried DEL gets its first reply: not ":0" because its first copy deleted the key.
    assert await _send(cluster, "node-a", "REQ", client, "2", "1", "DEL", "k") == b":1"
    assert await _send(cluster, "node-a", "REQ", client, "3", "2", "SET", "k", "w") == b"+OK"
    assert await _send(cluster, "node-a", "REQ", client, "1", "0", "SET", "k", "v") == (
        b"-ERR request already applied, reply discarded"
    )
    assert await _send(cluster, "node-a", "GET", "k") == b"w"
    assert await _send(cluster, "node-a", "REQ", "9.9", "1", "0", "SET", "k", "x") == b"-ERR session expired"

    unsupported = b"-" + UNSUPPORTED.encode()
    assert await _send(cluster, "node-a", "REQ", client, "4", "3", "GET", "k") == unsupported
    assert await _send(cluster, "node-a", "REQ", client, "4", "3", "MULTI") == unsupported
    # FENCED_SET stays outside REQ (a lab-mode lock write).
    assert (
        await _send(cluster, "node-a", "REQ", client, "4", "3", "FENCED_SET", "k", "v", "1:1") == unsupported
    )
    assert await _send(cluster, "node-a", "REQ", client, "4", "4", "SET", "k", "v") == (
        b"-ERR REQ needs 0 <= ack < seq"
    )
    assert await _send(cluster, "node-a", "GET", "k") == b"w", "none of the refused requests applied"
    await _wait_until(lambda: _tables_agree(cluster), 5, "every node has the same session table")


async def _unknown_then_failover(
    cluster: LocalCluster, monkeypatch, key: bytes, value: bytes, skew_s: float = 0.0
) -> tuple[str, asyncio.Event]:
    """A REQ whose outcome the client does not know although it is committed later:
    node-a's own copy never becomes durable and node-c does not get the entry, so node-a
    cannot commit it and answers "outcome unknown"; node-b holds it. node-a is then cut
    off and node-b (its clock *skew_s* ahead) is elected: it commits the entry with its
    NOOP. Returns the client id and the event that releases node-a's ledger."""
    client = (await _send(cluster, "node-a", "SESSION", "OPEN")).decode()
    await _wait_until(lambda: _tables_agree(cluster), 5, "the session reached every node")
    node_a, node_b = cluster.nodes["node-a"], cluster.nodes["node-b"]
    release = _hold_fsyncs(node_a, monkeypatch)
    cluster.faults.block("node-a", "node-c", {"AppendEntries"})
    before = node_b.election.node_log.last()
    reply = await _send(cluster, "node-a", "REQ", client, "1", "0", "SET", key, value)
    assert reply.startswith(b"-ERR write outcome unknown"), reply
    assert node_b.election.node_log.last() > before, "node-b holds the entry"
    assert node_b.store.get(key) is None, "not committed yet"

    cluster.faults.heal()
    cluster.faults.isolate("node-a")
    node_b.dispatcher.write_path.wall_clock = lambda: time.time() + skew_s
    await steer_election(cluster, "node-b", followers=["node-c"])
    await _wait_until(lambda: cluster.nodes["node-c"].store.get(key) == value, 5, "node-c applied it")
    return client, release


async def test_a_retried_write_is_applied_once_across_failover_with_any_bytes(
    cluster_factory,  # noqa: F811
    tmp_path,
    monkeypatch,
) -> None:
    """The user's acceptance case: non-UTF-8 bytes and CRLF in key and value, outcome
    unknown on the old leader, retried with the same id on the new one: byte-identical
    and applied once."""
    cluster = await _quorum_cluster(cluster_factory, tmp_path)
    key, value = b"k\xff\xfe\r\nkey", b"\x00\x80v\r\n\r\nvalue\xff"
    applied: list[bytes] = []
    for node_id in ("node-b", "node-c"):
        store = cluster.nodes[node_id].store
        original = store.set

        def counting(k: bytes, v: bytes, *args: Any, _original=original, **kwargs: Any) -> None:
            if k == key:
                applied.append(v)
            _original(k, v, *args, **kwargs)

        monkeypatch.setattr(store, "set", counting)
    client, release = await _unknown_then_failover(cluster, monkeypatch, key, value)
    try:
        assert await _send(cluster, "node-b", "GET", key) == value, "byte-identical"
        assert await _send(cluster, "node-b", "REQ", client, "1", "0", "SET", key, value) == b"+OK"
        assert await _send(cluster, "node-b", "REQ", client, "1", "0", "SET", key, value) == b"+OK"
        assert applied == [value, value], "once on node-b and once on node-c, never again"
        assert await _send(cluster, "node-b", "SET", key, "newer") == b"+OK"
        assert await _send(cluster, "node-b", "REQ", client, "1", "0", "SET", key, value) == b"+OK"
        assert await _send(cluster, "node-b", "GET", key) == b"newer", "the retry did not overwrite it"
        assert await _send(cluster, "node-b", "REQ", client, "2", "1", "SET", key, b"\xff2") == b"+OK"
        await _wait_until(lambda: cluster.nodes["node-c"].store.get(key) == b"\xff2", 5, "replicated")
    finally:
        release.set()


async def test_a_leader_clock_two_hours_ahead_never_applies_a_retry_twice(
    cluster_factory,  # noqa: F811
    tmp_path,
    monkeypatch,
) -> None:
    """The user's clock-skew case: node-b's clock is 2 h ahead, beyond the 1 h TTL. Its
    entries expire the session early: the retry answers "session expired" (the client
    learns its outcome is unknown) and is not applied again, on any node."""
    cluster = await _quorum_cluster(cluster_factory, tmp_path)
    client, release = await _unknown_then_failover(cluster, monkeypatch, b"k", b"v1", skew_s=7_200)
    try:
        assert await _send(cluster, "node-b", "SET", "k", "v2") == b"+OK"
        assert await _send(cluster, "node-b", "REQ", client, "1", "0", "SET", "k", "v1") == (
            b"-ERR session expired"
        )
        assert await _send(cluster, "node-b", "GET", "k") == b"v2"
        other = (await _send(cluster, "node-b", "SESSION", "OPEN")).decode()  # moves the log clock 2 h on
        await _wait_until(lambda: other in cluster.nodes["node-c"].store.sessions.sessions, 5, "replicated")
        for node_id in ("node-b", "node-c"):
            assert client not in cluster.nodes[node_id].store.sessions.sessions, node_id
        assert await _send(cluster, "node-b", "REQ", client, "1", "0", "SET", "k", "v1") == (
            b"-ERR session expired"
        )
        assert cluster.nodes["node-c"].store.get(b"k") == b"v2"
    finally:
        release.set()


async def test_an_evicted_session_is_refused_on_the_cluster(cluster_factory, tmp_path) -> None:  # noqa: F811
    cluster = await _quorum_cluster(cluster_factory, tmp_path)
    for node in cluster.nodes.values():
        node.store.sessions.max_sessions = 1
    first = (await _send(cluster, "node-a", "SESSION", "OPEN")).decode()
    assert await _send(cluster, "node-a", "REQ", first, "1", "0", "SET", "k", "v1") == b"+OK"
    await _send(cluster, "node-a", "SESSION", "OPEN")  # evicts the first everywhere
    assert await _send(cluster, "node-a", "SET", "k", "v2") == b"+OK"
    assert await _send(cluster, "node-a", "REQ", first, "1", "0", "SET", "k", "v1") == b"-ERR session expired"
    assert await _send(cluster, "node-a", "GET", "k") == b"v2"
    await _wait_until(lambda: _tables_agree(cluster), 5, "same tables")
    assert first not in cluster.nodes["node-c"].store.sessions.sessions


@pytest.mark.parametrize("keys", [False, True])
async def test_the_table_survives_restarts_and_snapshot_installs(
    cluster_factory,  # noqa: F811
    tmp_path,
    keys: bool,
) -> None:
    """node-b misses the session entries; the leader's log no longer has them (as after
    a snapshot and more writes), so node-b installs the leader's snapshot (P7), with or
    without keys of its own. It gets the table, and its own copy of that snapshot
    restores it after a restart; the leader's log replays it too."""
    cluster = await _quorum_cluster(cluster_factory, tmp_path)
    b = cluster.nodes["node-b"]
    if keys:
        assert await _send(cluster, "node-a", "SET", "seed", "1") == b"+OK"
        await _wait_until(lambda: b.store.get(b"seed") == b"1", 5, "node-b has a key")
    cluster.faults.block("node-a", "node-b", {"AppendEntries"})
    client = (await _send(cluster, "node-a", "SESSION", "OPEN")).decode()
    assert await _send(cluster, "node-a", "REQ", client, "1", "0", "SET", "k", b"\xffv") == b"+OK"
    assert await _send(cluster, "node-a", "REQ", client, "2", "0", "DEL", "missing") == b":0"
    leader_log = cluster.nodes["node-a"].election.node_log
    await _wait_until(lambda: leader_log.applied == leader_log.last(), 5, "the leader applied them")
    leader_log.log.compact_to(leader_log.log.applied)
    cluster.faults.heal()
    assert await _send(cluster, "node-a", "SET", "trigger", "t") == b"+OK"
    installer = b.replica_servicer._installer
    await _wait_until(lambda: installer.installed >= 1, 20, "node-b installed the leader's snapshot")
    await _wait_until(lambda: _tables_agree(cluster), 10, "node-b got the session table")
    assert client in b.store.sessions.sessions
    expected = cluster.nodes["node-a"].store.sessions.state()

    for node_id in ("node-b", "node-a"):
        await cluster.stop(node_id)
        await cluster.start(node_id)
        assert cluster.nodes[node_id].store.sessions.state() == expected, f"{node_id} replayed it"
    await steer_election(cluster, "node-c")
    assert await _send(cluster, "node-c", "REQ", client, "1", "0", "SET", "k", "again") == b"+OK"
    assert await _send(cluster, "node-c", "GET", "k") == b"\xffv", "the new leader knows seq 1 was applied"


# ── the smart client and the gateway ─────────────────────────────────


async def _fake(primary: OutcomeUnknownPrimary) -> tuple[asyncio.Server, str]:
    server = await asyncio.start_server(primary.handle, "127.0.0.1", 0)
    return server, f"127.0.0.1:{server.sockets[0].getsockname()[1]}"


async def test_the_smart_client_retries_an_unknown_outcome_with_the_same_request_id() -> None:
    primary = OutcomeUnknownPrimary(sessions=True, req_replies=[OutcomeUnknownPrimary.REPLY, OK])
    server, address = await _fake(primary)
    try:
        client = SmartClient([address], max_attempts=4, backoff=0.01)
        await client.set("k", "v")
        await client.delete("k")  # answered "outcome unknown" every time: raised, below
    except UncertainWriteError:
        pass
    finally:
        server.close()
        await server.wait_closed()
    first, retry = primary.reqs[0], primary.reqs[1]
    assert first == retry == [b"7.1", b"1", b"0", b"SET", b"k", b"v"], "same session, seq and ack"
    assert primary.opened == 1 and client.retried_unknown >= 1
    deletes = primary.reqs[2:]
    assert deletes and all(r[:2] == [b"7.1", b"2"] and r[3:] == [b"DEL", b"k"] for r in deletes)
    assert all(r[2] == b"1" for r in deletes), "seq 1 got its reply: acknowledged"


async def test_session_expired_after_an_unknown_outcome_is_surfaced_not_resent() -> None:
    expired = b"-ERR session expired\r\n"
    primary = OutcomeUnknownPrimary(sessions=True, req_replies=[OutcomeUnknownPrimary.REPLY, expired])
    server, address = await _fake(primary)
    try:
        client = SmartClient([address], max_attempts=4, backoff=0.01)
        with pytest.raises(UncertainWriteError, match="session expired"):
            await client.set("k", "v")
    finally:
        server.close()
        await server.wait_closed()
    assert len(primary.reqs) == 2 and primary.opened == 1, "never re-sent in a new session"


async def test_session_expired_on_a_first_attempt_opens_a_new_session() -> None:
    """Nothing was applied (the session was unknown before the write): safe to send it
    again, under a new session."""
    primary = OutcomeUnknownPrimary(sessions=True, req_replies=[b"-ERR session expired\r\n", OK])
    server, address = await _fake(primary)
    try:
        client = SmartClient([address], max_attempts=4, backoff=0.01)
        await client.set("k", "v")
    finally:
        server.close()
        await server.wait_closed()
    assert primary.opened == 2
    assert [r[:2] for r in primary.reqs] == [[b"7.1", b"1"], [b"7.2", b"1"]]


async def test_the_gateway_retries_an_unknown_outcome_through_its_session() -> None:
    import json

    from miniredis.gateway import serve
    from tests.test_gateway import http
    from tests.test_leader_recovery import _free_ports

    primary = OutcomeUnknownPrimary(sessions=True, req_replies=[OutcomeUnknownPrimary.REPLY, OK])
    node, address = await _fake(primary)
    port = _free_ports(1)[0]
    server = await serve([address], "127.0.0.1", port)
    try:
        status, body = await http(port, "PUT", "/kv/k", json.dumps({"value": "v"}).encode())
        assert status == 200 and body["stored"] is True, body
    finally:
        server.close()
        await server.wait_closed()
        node.close()
        await node.wait_closed()
    assert primary.reqs[0] == primary.reqs[1] == [b"7.1", b"1", b"0", b"SET", b"k", b"v"]


async def test_the_smart_client_applies_a_write_once_across_a_real_failover(
    cluster_factory,  # noqa: F811
    tmp_path,
    monkeypatch,
) -> None:
    """End to end: the client's write is answered "outcome unknown" by node-a, which is
    then cut off; the client keeps retrying with the same request id and gets the
    first reply from node-b, which committed the entry. Applied once on every node."""
    cluster = await _quorum_cluster(cluster_factory, tmp_path)
    addresses = [f"127.0.0.1:{cluster.tcp[n]}" for n in NODE_IDS]
    client = SmartClient(addresses, timeout=8, max_attempts=12, backoff=0.3)
    await client.set("warm", "1")  # opens the session
    applied: list[str] = []
    for node_id in NODE_IDS:
        store = cluster.nodes[node_id].store
        original = store.set

        def counting(k: bytes, v: bytes, *args: Any, _original=original, _n=node_id, **kwargs: Any) -> None:
            if k == b"k":
                applied.append(_n)
            _original(k, v, *args, **kwargs)

        monkeypatch.setattr(store, "set", counting)
    node_a, node_b = cluster.nodes["node-a"], cluster.nodes["node-b"]
    release = _hold_fsyncs(node_a, monkeypatch)
    cluster.faults.block("node-a", "node-c", {"AppendEntries"})
    write = asyncio.create_task(client.set("k", "v"))
    try:
        await _wait_until(lambda: client.retried_unknown >= 1, 15, "the client saw an unknown outcome")
        cluster.faults.heal()
        cluster.faults.isolate("node-a")
        await steer_election(cluster, "node-b", followers=["node-c"], timeout=20)
        await asyncio.wait_for(write, 60)
    finally:
        release.set()
        if not write.done():
            write.cancel()
    assert await _send(cluster, "node-b", "GET", "k") == b"v"
    await _wait_until(lambda: cluster.nodes["node-c"].store.get(b"k") == b"v", 5, "node-c has it")
    assert sorted(applied) == ["node-b", "node-c"], (
        f"applied once per node (node-a never committed it): {applied}"
    )
    assert node_b.store.sessions.sessions[client.client_id or ""].replies


class WindowedPrimary:
    """A primary that applies every REQ to a real SessionTable and holds the reply to
    seq *held* until *release* is set, recording each request's seq and ack and whether
    the table ever evicted a reply (``lowest_kept`` beyond the acknowledged seqs)."""

    def __init__(self, held: int) -> None:
        self.table = SessionTable()
        self.held = held
        self.release = asyncio.Event()
        self.requests: list[tuple[int, int]] = []
        self.evicted = False
        self.max_ack = 0

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        from miniredis.protocol import CommandParser

        parser = CommandParser()
        command = None
        while command is None and (chunk := await reader.read(65536)):
            parser.feed(chunk)
            command = parser.try_parse()
        if command is None:
            writer.close()
            return
        if command.name == "ROLE":
            body = b'{"node_id": "p", "role": "primary", "epoch": 1, "accepts_writes": true}'
            writer.write(b"$%d\r\n%s\r\n" % (len(body), body))
        elif command.name == "MEMBERS":
            writer.write(b"-ERR membership is not enabled on this node\r\n")
        elif command.name == "SESSION":
            writer.write(self.table.open("1.2", at_ms=0))
        else:  # REQ
            seq, ack = int(command.args[1]), int(command.args[2])
            self.requests.append((seq, ack))
            if seq == self.held:
                await self.release.wait()
            reply = self.table.apply("1.2", {"seq": seq, "ack": ack, "at_ms": 0}, lambda: OK)
            self.max_ack = max(self.max_ack, ack)
            self.evicted |= self.table.sessions["1.2"].lowest_kept > self.max_ack + 1
            writer.write(reply)
        await writer.drain()
        writer.close()


async def test_the_smart_client_keeps_at_most_64_seqs_outstanding_per_session() -> None:
    """While seq 2 waits for its reply, seqs 3..65 go out and complete; seq 66 and later
    queue until seq 2 is answered. So every REQ has seq - ack <= 64 and the server never
    evicts a cached reply: a retry can never get "already applied, reply discarded"
    for a write that was not applied."""
    primary = WindowedPrimary(held=2)
    server = await asyncio.start_server(primary.handle, "127.0.0.1", 0)
    address = f"127.0.0.1:{server.sockets[0].getsockname()[1]}"
    try:
        client = SmartClient([address], timeout=20, max_attempts=2, backoff=0.01)
        await client.set("warm", "0")  # seq 1
        writes = [asyncio.create_task(client.set(f"k{i}", "v")) for i in range(150)]
        await _wait_until(lambda: len(primary.requests) >= 65, 10, "seqs 2..65 sent")
        await asyncio.sleep(0.3)  # time for any seq beyond the window to be (wrongly) sent
        assert max(seq for seq, _ in primary.requests) == 65 and client.peak_window == 64
        primary.release.set()
        await asyncio.wait_for(asyncio.gather(*writes), 20)
    finally:
        server.close()
        await server.wait_closed()
    assert sorted(seq for seq, _ in primary.requests) == list(range(1, 152)), "each seq sent once"
    assert all(seq - ack <= 64 for seq, ack in primary.requests)
    assert not primary.evicted and client.peak_window == 64


async def test_the_chaos_workload_writes_in_sessions_and_retries_unknown_outcomes(
    cluster_factory,  # noqa: F811
    tmp_path,
) -> None:
    """The chaos workload with ``sessions`` (P6/P7 stress): every SET and DEL is a REQ in
    the client's session; replication blocked longer than the client timeout makes
    outcomes unknown, and each such write is sent again with its seq once healed. The
    history (one operation per write, over all its attempts) stays linearizable."""
    cluster = await _quorum_cluster(cluster_factory, tmp_path)
    endpoints = [Endpoint(n, "127.0.0.1", cluster.tcp[n]) for n in NODE_IDS]
    tracker, stop, path = PrimaryTracker(endpoints), asyncio.Event(), tmp_path / "history.jsonl"
    await tracker.poll_once()
    with HistoryRecorder(path) as recorder:
        workload = Workload(endpoints, recorder, tracker, random.Random(3), clients=3, keys=2, sessions=True)
        task = asyncio.create_task(workload.run(stop))
        await asyncio.sleep(1.0)
        for follower in ("node-b", "node-c"):
            cluster.faults.block("node-a", follower, {"AppendEntries"})
        await asyncio.sleep(1.3)  # longer than the workload's 1 s client timeout
        cluster.faults.heal()
        await asyncio.sleep(1.5)
        stop.set()
        await task
    ops = load_jsonl(str(path))
    writes = [o for o in ops if o.op == "set"]
    assert workload.stats["sessions_opened"] == 3 and workload.stats["session_retries"] > 0
    assert len({o.value for o in writes}) == len(writes) > 20, "one operation per write"
    assert check(ops).status == "linearizable"
    assert len(cluster.nodes["node-a"].store.sessions.sessions) == 3, "one session per client"
