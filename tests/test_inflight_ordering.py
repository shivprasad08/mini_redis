"""P9, after M2b: ordering guarantees with many writes in flight.

Since M2b a leader's writes wait for their commit outside the commit lock, so many are
appended and not yet applied at once. Checked on a real three-node Raft cluster (quorum
mode), with the followers' AppendEntries blocked to hold writes in flight:

* 2PC: a transaction that locks keys with earlier writes still in flight is ordered
  after them (their entries are before its TXN entry in the log), and a write to a
  locked key is refused until the decision. PREPARE never took the commit lock, so no
  pending-keys set is needed (simulated with mutations in ``tests/test_raft_txn_sim.py``);
* WATCH: EXEC re-checks WATCH only once every entry appended before PREPARE has applied
  (the P9 M2a barrier), with many entries in flight;
* one connection: a pipelined ``SET k v`` then ``GET k`` reads the SET, and replies come
  in command order even when a later command would finish first on its own (the
  connection loop, ``server.handle_client``, runs one command at a time).
"""

from __future__ import annotations

import asyncio
from typing import Any

from tests.test_leader_recovery import wait_for_or_dump
from tests.test_transactions import (  # noqa: F401
    RespError,
    _locked,
    _pause_at,
    _read,
    _until,
    tcluster,
)

FOLLOWERS = ("node-b", "node-c")


def _resp(*args: str) -> bytes:
    return f"*{len(args)}\r\n".encode() + b"".join(f"${len(a.encode())}\r\n{a}\r\n".encode() for a in args)


def hold(cluster: Any) -> None:
    """Writes stay in flight: the leader's AppendEntries reach no follower."""
    for follower in FOLLOWERS:
        cluster.faults.block("node-a", follower, {"AppendEntries"})


def release(cluster: Any) -> None:
    for follower in FOLLOWERS:
        cluster.faults.unblock("node-a", follower, {"AppendEntries"})


async def appended(cluster: Any, count: int, before: Any) -> None:
    log = cluster.nodes["node-a"].election.node_log
    await wait_for_or_dump(
        cluster,
        _until(lambda: sum(1 for e in log.log.entries if e.position > before) >= count),
        5,
        f"{count} writes appended",
    )


async def test_a_transaction_is_ordered_after_writes_in_flight_to_its_keys(tcluster) -> None:  # noqa: F811
    """Writes to a key are appended (in flight) and then EXEC locks the key: they come
    before the TXN entry, so every node ends with the transaction's value. While the
    transaction is prepared, a new write to the key is refused."""
    cluster = await tcluster(write_mode="quorum")
    leader_log = cluster.nodes["node-a"].election.node_log
    async with cluster.session("node-a") as s:
        assert await s.cmd("SET", "acct", "0") == "OK"
        assert await s.cmd("MULTI") == "OK"
        assert await s.cmd("SET", "acct", "txn") == "QUEUED"
        hold(cluster)
        before = leader_log.last()
        earlier = [asyncio.create_task(cluster.command("node-a", "SET", "acct", f"w{i}")) for i in range(5)]
        await appended(cluster, 5, before)
        reached, resume = await _pause_at(cluster, "node-a", "local_prepared")
        exec_reply = asyncio.create_task(s.cmd("EXEC"))
        await asyncio.wait_for(reached.wait(), 5)
        assert cluster.nodes["node-a"].store.get(b"acct") == b"0", "the earlier writes are not applied"
        assert _locked(await cluster.command("node-a", "SET", "acct", "late"))
        resume.set()
        await asyncio.sleep(0.1)
        release(cluster)
        assert await asyncio.wait_for(asyncio.gather(*earlier), 10) == [b"+OK"] * 5
        assert await asyncio.wait_for(exec_reply, 10) == ["OK"]
    for node_id in ("node-a", *FOLLOWERS):
        await wait_for_or_dump(
            cluster,
            _until(lambda n=node_id: cluster.nodes[n].store.get(b"acct") == b"txn"),
            5,
            f"{node_id} applied the TXN after the earlier writes",
        )


async def test_watch_sees_one_write_among_many_in_flight(tcluster) -> None:  # noqa: F811
    """Twenty writes are in flight when EXEC runs, one of them to the watched key: EXEC
    aborts. A WATCH on a key none of them touches commits, once they have applied."""
    cluster = await tcluster(write_mode="quorum")
    leader_log = cluster.nodes["node-a"].election.node_log
    async with cluster.session("node-a") as s, cluster.session("node-a") as t:
        assert await s.cmd("SET", "balance", "10") == "OK"
        assert await t.cmd("SET", "quiet", "1") == "OK"
        assert await s.cmd("WATCH", "balance") == "OK"
        assert await t.cmd("WATCH", "quiet") == "OK"
        for session, key in ((s, "balance"), (t, "quiet")):
            assert await session.cmd("MULTI") == "OK"
            assert await session.cmd("SET", key, "txn") == "QUEUED"
        hold(cluster)
        before = leader_log.last()
        keys = [f"other{i}" for i in range(19)]
        keys.insert(9, "balance")
        writes = [asyncio.create_task(cluster.command("node-a", "SET", k, "in-flight")) for k in keys]
        await appended(cluster, 20, before)
        watched, unwatched = asyncio.create_task(s.cmd("EXEC")), asyncio.create_task(t.cmd("EXEC"))
        await asyncio.sleep(0.3)  # both EXECs wait at the barrier, behind the twenty entries
        assert not watched.done() and not unwatched.done()
        release(cluster)
        assert await asyncio.wait_for(asyncio.gather(*writes), 10) == [b"+OK"] * 20
        reply = await asyncio.wait_for(watched, 10)
        assert isinstance(reply, RespError) and "watched key 'balance' changed" in reply, reply
        assert await asyncio.wait_for(unwatched, 10) == ["OK"]
    assert await cluster.get("node-a", "balance") == b"in-flight"
    assert await cluster.get("node-a", "quiet") == b"txn"


async def test_a_pipelined_get_reads_the_set_before_it_on_the_same_connection(tcluster) -> None:  # noqa: F811
    """One connection pipelines ``SET k<i> v<i>`` then ``GET k<i>`` fifty times in one
    write, while other clients keep the leader's writes in flight: every GET reads the
    SET before it."""
    cluster = await tcluster(write_mode="quorum")
    reader, writer = await asyncio.open_connection("127.0.0.1", cluster.tcp["node-a"])
    stop = asyncio.Event()

    async def load(c: int) -> None:
        i = 0
        while not stop.is_set():
            await cluster.command("node-a", "SET", f"load{c}", str(i))
            i += 1

    loaders = [asyncio.create_task(load(c)) for c in range(8)]
    try:
        writer.write(b"".join(_resp("SET", f"k{i}", f"v{i}") + _resp("GET", f"k{i}") for i in range(50)))
        await writer.drain()
        replies = [await _read(reader) for _ in range(100)]
    finally:
        stop.set()
        await asyncio.gather(*loaders)
        writer.close()
    expected: list[Any] = []
    for i in range(50):
        expected += ["OK", f"v{i}".encode()]
    assert replies == expected


async def test_replies_on_one_connection_stay_in_command_order(tcluster) -> None:  # noqa: F811
    """A pipelined SET waits for its quorum (AppendEntries held for 0.3 s); the GET after
    it would be answered at once on its own (another connection's GET is, meanwhile).
    The replies still come in command order: the SET's, then the GET's."""
    cluster = await tcluster(write_mode="quorum")
    assert await cluster.command("node-a", "SET", "ready", "yes") == b"+OK"
    reader, writer = await asyncio.open_connection("127.0.0.1", cluster.tcp["node-a"])
    try:
        hold(cluster)
        writer.write(_resp("SET", "slow", "1") + _resp("GET", "ready") + _resp("GET", "slow"))
        await writer.drain()
        first = asyncio.create_task(_read(reader))
        assert await cluster.command("node-a", "GET", "ready") == b"yes", "alone, a GET is answered"
        await asyncio.sleep(0.3)
        assert not first.done(), "nothing is answered on the connection before the SET"
        release(cluster)
        replies = [await asyncio.wait_for(first, 10), await _read(reader), await _read(reader)]
    finally:
        writer.close()
    assert replies == ["OK", b"yes", b"1"]
