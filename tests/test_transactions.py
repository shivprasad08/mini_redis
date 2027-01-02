"""Atomic multi-key transactions with two-phase commit (MULTI/EXEC over 2PC).

Every test runs on an in-process cluster (node-a is the bootstrap primary and
the coordinator). Coordinator crashes are simulated with the transaction
manager's test hook: the coordinator is paused at a protocol stage and the node
is stopped, exactly like a process exit at that point.

An invariant checker records every node's transaction states (also just before
a node is stopped) and asserts after each test that no transaction was ever
COMMITTED on one node and ABORTED on another.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from miniredis.node import NodeConfig
from tests.test_leader_recovery import (
    RESTEER_LIMIT,
    _wait_until_or_dump,
    election_bound,
    refused_not_leader,
    resteer,
    steer_election,
    wait_for_or_dump,
)
from tests.test_membership import ALL, CORE, MemberCluster, _join_d


class RespError(str):
    pass


async def _read(reader: asyncio.StreamReader) -> Any:
    line = await asyncio.wait_for(reader.readline(), timeout=15)
    kind, rest = line[:1], line[1:-2]
    if kind == b"+":
        return rest.decode()
    if kind == b"-":
        return RespError(rest.decode())
    if kind == b":":
        return int(rest)
    if kind == b"$":
        size = int(rest)
        return None if size < 0 else (await reader.readexactly(size + 2))[:-2]
    if kind == b"*":
        return [await _read(reader) for _ in range(int(rest))]
    raise AssertionError(f"unexpected reply {line!r}")


class Session:
    """One client connection: MULTI/EXEC state lives per connection."""

    def __init__(self, port: int) -> None:
        self.port = port

    async def __aenter__(self) -> Session:
        self.reader, self.writer = await asyncio.open_connection("127.0.0.1", self.port)
        return self

    async def __aexit__(self, *exc) -> None:
        self.writer.close()

    async def cmd(self, *args: str) -> Any:
        self.writer.write(
            f"*{len(args)}\r\n".encode() + b"".join(f"${len(a.encode())}\r\n{a}\r\n".encode() for a in args)
        )
        await self.writer.drain()
        return await _read(self.reader)

    async def transaction(self, ops: list[tuple[str, ...]], watch: tuple[str, ...] = ()) -> Any:
        if watch:
            assert await self.cmd("WATCH", *watch) == "OK"
        assert await self.cmd("MULTI") == "OK"
        for op in ops:
            assert await self.cmd(*op) == "QUEUED"
        return await self.cmd("EXEC")


class TxnCluster(MemberCluster):
    def __init__(self, data_dir: Path | None = None, **kwargs) -> None:
        super().__init__(data_dir, **kwargs)
        self.observed: list[dict[str, str]] = []

    def config(self, node_id: str) -> NodeConfig:
        config = super().config(node_id)
        config.txn_timeout_ms = 1000
        return config

    def observe(self) -> None:
        for node in self.nodes.values():
            self.observed.append(node.txn.states())

    async def stop(self, node_id: str) -> None:
        self.observed.append(self.nodes[node_id].txn.states())
        await super().stop(node_id)

    def check_invariant(self) -> None:
        decided: dict[str, set[str]] = {}
        for states in self.observed:
            for txid, state in states.items():
                if state in ("COMMITTED", "ABORTED"):
                    decided.setdefault(txid, set()).add(state)
        conflicts = {txid: s for txid, s in decided.items() if len(s) > 1}
        assert not conflicts, f"committed on one node and aborted on another: {conflicts}"

    def session(self, node_id: str) -> Session:
        return Session(self.tcp[node_id])

    async def leader_transaction(self, node_id: str, ops: list[tuple[str, ...]]) -> Any:
        """MULTI/EXEC on *node_id*, the leader the test steered in. Retried only after EXEC
        is refused as not primary (refused before the transaction starts, see
        leader_write), with *node_id* steered back in first."""
        for _ in range(RESTEER_LIMIT + 1):
            async with self.session(node_id) as s:
                reply = await s.transaction(ops)
            if not (isinstance(reply, RespError) and refused_not_leader(b"-" + reply.encode())):
                return reply
            await resteer(self, node_id, "EXEC refused: not primary")
        raise AssertionError(f"{node_id} still refuses EXEC as not primary after re-steering")

    async def get(self, node_id: str, key: str) -> Any:
        async with self.session(node_id) as s:
            return await s.cmd("GET", key)

    async def txstatus(self, node_id: str, txid: str | None = None) -> dict:
        async with self.session(node_id) as s:
            reply = await s.cmd("TXSTATUS", *([txid] if txid else []))
        assert not isinstance(reply, RespError), reply
        return json.loads(reply)

    def state(self, node_id: str, txid: str) -> str | None:
        txn = self.nodes[node_id].txn.get(txid)
        return txn.display_state if txn is not None else None

    def last_txid(self, node_id: str = "node-a") -> str:
        return list(self.nodes[node_id].txn._txns)[-1]


@pytest.fixture
async def tcluster(tmp_path: Path):
    clusters: list[TxnCluster] = []

    async def make(persistent: bool = False, **kwargs) -> TxnCluster:
        cluster = TxnCluster(tmp_path if persistent else None, **kwargs)
        clusters.append(cluster)
        await cluster.start(*CORE)
        await steer_election(cluster, "node-a", timeout=election_bound(cluster, "node-a"))
        return cluster

    yield make
    for cluster in clusters:
        cluster.observe()
        await cluster.close()
        cluster.check_invariant()


def _locked(reply: Any) -> bool:
    if isinstance(reply, bytes):  # raw reply from cluster.command
        return reply.startswith(b"-ERR") and b"is locked by transaction" in reply
    return isinstance(reply, RespError) and "is locked by transaction" in reply


async def _pause_at(cluster: TxnCluster, node_id: str, stage: str) -> tuple[asyncio.Event, asyncio.Event]:
    """Pause node_id's coordinator at *stage*: returns (reached, resume)."""
    reached, resume = asyncio.Event(), asyncio.Event()
    manager = cluster.nodes[node_id].txn

    async def hook(at: str, txn) -> None:
        if at == stage:
            reached.set()
            stopped = asyncio.ensure_future(manager.stopped.wait())
            resumed = asyncio.ensure_future(resume.wait())
            await asyncio.wait({stopped, resumed}, return_when=asyncio.FIRST_COMPLETED)
            stopped.cancel()
            resumed.cancel()

    manager.test_hook = hook
    return reached, resume


async def _exec_in_background(cluster: TxnCluster, ops) -> asyncio.Task:
    async def run() -> Any:
        try:
            async with cluster.session("node-a") as s:
                return await s.transaction(ops)
        except (TimeoutError, ConnectionError, asyncio.IncompleteReadError) as exc:
            return exc  # coordinator crashed: outcome unknown to this client

    return asyncio.create_task(run())


TRANSFER = [("SET", "acct:a", "50"), ("SET", "acct:b", "150")]


async def _follow_the_primary(cluster: TxnCluster, *nodes: str) -> str:
    """Wait until one primary leads and each of *nodes* is it or follows it; return it.

    An unlocked read on a replica goes through the leader (a Raft follower read), so a
    node that restarted and knows no leader yet answers ``-TRYAGAIN no leader elected
    yet``. A restarted node can learn a 2PC decision over the transaction RPC before the
    leader's first AppendEntries reaches it (CI run 52984025192, and on main in runs
    52692898126 and 52703652680). Reads of a locked key are refused before that point.
    """

    def ready() -> bool:
        primaries = cluster.primaries()
        return len(primaries) == 1 and all(
            n == primaries[0] or cluster.follows(n, primaries[0]) for n in nodes
        )

    await _wait_until_or_dump(cluster, ready, 15, f"{', '.join(nodes)} serve reads (a known primary)")
    return cluster.primaries()[0]


# ── normal operation ─────────────────────────────────────────────────


async def test_all_yes_commits_everywhere_as_one_replication_entry(tcluster) -> None:
    cluster = await tcluster(persistent=True)
    a = cluster.nodes["node-a"]
    seq_before = a.progress.snapshot().last_applied_sequence
    assert await cluster.leader_transaction("node-a", TRANSFER + [("DEL", "missing")]) == ["OK", "OK", 0]
    assert a.progress.snapshot().last_applied_sequence == seq_before + 1, "one replication entry"
    txid = cluster.last_txid()
    await _wait_until_or_dump(
        cluster,
        lambda: cluster.in_sync("node-b", "node-a") and cluster.in_sync("node-c", "node-a"),
        10,
        "replicas",
    )
    for node in CORE:
        assert await cluster.get(node, "acct:a") == b"50" and await cluster.get(node, "acct:b") == b"150"
        assert json.loads(await cluster.command(node, "VERIFY"))["ok"] is True
    status = await cluster.txstatus("node-a", txid)
    assert status["decision"] == "COMMITTED" and set(status["nodes"].values()) == {"COMMITTED"}
    assert status["votes"] == {n: "YES" for n in CORE}
    report = await cluster.txstatus("node-a")
    assert report["metrics"]["commits"] == 1 and report["metrics"]["in_doubt"] == 0


async def test_participant_voting_no_aborts_everywhere(tcluster) -> None:
    cluster = await tcluster()
    b = cluster.nodes["node-b"]
    epoch = cluster.nodes["node-a"].election.election_epoch
    # Another prepared transaction holds acct:b on node-b only.
    assert (await b.txn.handle_prepare("other-1", "node-x", epoch, [("SET", b"acct:b", b"x")], ["node-b"]))[0]
    async with cluster.session("node-a") as s:
        reply = await s.transaction(TRANSFER)
    assert (
        isinstance(reply, RespError)
        and "node-b voted NO" in reply
        and "locked by transaction other-1" in reply
    )
    txid = cluster.last_txid()
    await _wait_until_or_dump(
        cluster, lambda: all(cluster.state(n, txid) == "ABORTED" for n in CORE), 5, "aborted everywhere"
    )
    assert await cluster.get("node-a", "acct:a") is None, "no partial state"
    assert await cluster.get("node-c", "acct:a") is None
    await b.txn.handle_decide("other-1", "ABORT", epoch, "test cleanup", "node-x")
    assert (await cluster.txstatus("node-a"))["metrics"]["aborts"] == {"participant_no": 1}


async def test_unreachable_participant_aborts(tcluster) -> None:
    cluster = await tcluster()
    cluster.faults.block("node-a", "node-c", {"Prepare"})
    async with cluster.session("node-a") as s:
        reply = await s.transaction(TRANSFER)
    assert isinstance(reply, RespError) and "node-c unreachable" in reply
    assert await cluster.get("node-a", "acct:a") is None
    cluster.faults.heal()
    assert await cluster.leader_transaction("node-a", TRANSFER) == ["OK", "OK"], (
        "commits again once node-c answers"
    )


async def test_watch_conflict_aborts(tcluster) -> None:
    cluster = await tcluster()
    async with cluster.session("node-a") as s:
        assert await s.cmd("SET", "balance", "10") == "OK"
        assert await s.cmd("WATCH", "balance") == "OK"
        assert await cluster.command("node-a", "SET", "balance", "20") == b"+OK"  # another client
        reply = await s.transaction([("SET", "balance", "30")])
    assert isinstance(reply, RespError) and "watched key 'balance' changed" in reply
    assert await cluster.get("node-a", "balance") == b"20"
    async with cluster.session("node-a") as s:  # unchanged watch: commits
        assert await s.transaction([("SET", "balance", "30")], watch=("balance",)) == ["OK"]


async def test_watch_sees_a_write_appended_before_exec_but_applied_after_its_check(tcluster) -> None:
    """P9 M2a: a write to a watched key that passed its checks (and was appended) before
    EXEC, but applies only after EXEC's WATCH check, comes before the transaction in the
    log: the transaction must abort. Before the fix the check read the store while that
    write was still in flight, so the EXEC committed and overwrote it (lost update)."""
    cluster = await tcluster(write_mode="quorum")  # async applies at append: no window
    leader_log = cluster.nodes["node-a"].election.node_log
    async with cluster.session("node-a") as s:
        assert await s.cmd("SET", "balance", "10") == "OK"
        assert await s.cmd("WATCH", "balance") == "OK"
        assert await s.cmd("MULTI") == "OK"
        assert await s.cmd("SET", "balance", "30") == "QUEUED"
        for follower in ("node-b", "node-c"):  # the other client's write waits for its quorum
            cluster.faults.block("node-a", follower, {"AppendEntries"})
        before = leader_log.last()
        other = asyncio.create_task(cluster.command("node-a", "SET", "balance", "20"))
        await wait_for_or_dump(
            cluster, _until(lambda: leader_log.last() > before), 5, "the other write is appended"
        )
        assert cluster.nodes["node-a"].store.get(b"balance") == b"10", "appended, not applied"
        exec_reply = asyncio.create_task(s.cmd("EXEC"))
        await asyncio.sleep(0.3)  # EXEC's WATCH check runs while the other write is in flight
        for follower in ("node-b", "node-c"):
            cluster.faults.unblock("node-a", follower, {"AppendEntries"})
        assert await asyncio.wait_for(other, 10) == b"+OK"
        reply = await asyncio.wait_for(exec_reply, 10)
    assert isinstance(reply, RespError) and "watched key 'balance' changed" in reply, reply
    assert await cluster.get("node-a", "balance") == b"20"


async def test_watch_in_async_mode_needs_no_quorum(tcluster) -> None:
    """Async mode applies the leader's writes at append, so there is no in-flight write
    for EXEC's WATCH barrier to wait for: a WATCH transaction still commits while the
    followers receive nothing (as before P9 M2a)."""
    cluster = await tcluster()  # async
    async with cluster.session("node-a") as s:
        assert await s.cmd("SET", "balance", "10") == "OK"
        for follower in ("node-b", "node-c"):
            cluster.faults.block("node-a", follower, {"AppendEntries"})
        assert await s.cmd("SET", "balance", "20") == "OK"
        reply = await s.transaction([("SET", "balance", "30")], watch=("balance",))
        for follower in ("node-b", "node-c"):
            cluster.faults.unblock("node-a", follower, {"AppendEntries"})
    assert reply == ["OK"], reply


async def _until(predicate) -> None:
    while not predicate():
        await asyncio.sleep(0.01)


async def test_concurrent_conflicting_transactions_exactly_one_commits(tcluster) -> None:
    cluster = await tcluster()
    reached, resume = await _pause_at(cluster, "node-a", "local_prepared")
    first = await _exec_in_background(cluster, [("SET", "hot", "first"), ("SET", "x", "1")])
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    cluster.nodes["node-a"].txn.test_hook = None
    async with cluster.session("node-a") as s:
        second = await s.transaction([("SET", "hot", "second"), ("SET", "y", "1")])
    resume.set()
    assert await first == ["OK", "OK"]
    assert isinstance(second, RespError) and "locked by transaction" in second
    assert await cluster.get("node-a", "hot") == b"first" and await cluster.get("node-a", "y") is None


async def test_reads_never_see_a_prepared_value(tcluster) -> None:
    cluster = await tcluster()
    async with cluster.session("node-a") as s:
        assert await s.cmd("SET", "acct:a", "100") == "OK"
    reached, resume = await _pause_at(cluster, "node-a", "votes_collected")
    task = await _exec_in_background(cluster, TRANSFER)
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    for node in CORE:  # every participant is prepared: no old or new value is readable
        assert _locked(await cluster.get(node, "acct:a")), node
        assert _locked(await cluster.get(node, "acct:b")), node
    assert _locked(await cluster.command("node-a", "SET", "acct:a", "999"))
    assert _locked(await cluster.command("node-a", "DEL", "acct:b"))
    resume.set()
    assert await task == ["OK", "OK"]
    await _wait_until_or_dump(
        cluster,
        lambda: cluster.in_sync("node-b", "node-a") and cluster.in_sync("node-c", "node-a"),
        10,
        "replicas",
    )
    for node in CORE:
        assert await cluster.get(node, "acct:a") == b"50" and await cluster.get(node, "acct:b") == b"150"


# ── coordinator and participant failures ─────────────────────────────


async def _fail_over(cluster: TxnCluster) -> None:
    await cluster.stop("node-a")
    await steer_election(cluster, "node-c")


async def test_coordinator_crash_after_partial_decision_new_primary_commits(tcluster) -> None:
    cluster = await tcluster()
    a = cluster.nodes["node-a"]

    async def hook(stage: str, txn) -> None:
        if stage == "decided":  # COMMIT is durable; it reaches node-b only, then node-a dies
            await a.txn._send_decide("node-b", txn.txid, "COMMIT", "")
            reached.set()
            await a.txn.stopped.wait()

    reached = asyncio.Event()
    a.txn.test_hook = hook
    task = await _exec_in_background(cluster, TRANSFER)
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    txid = cluster.last_txid()
    assert cluster.state("node-b", txid) == "COMMITTED" and cluster.state("node-c", txid) == "PREPARED"
    await _fail_over(cluster)
    await task
    await _wait_until_or_dump(
        cluster, lambda: cluster.state("node-c", txid) == "COMMITTED", 10, "new primary commits"
    )
    await _wait_until_or_dump(cluster, lambda: cluster.in_sync("node-b", "node-c"), 10, "node-b follows")
    for node in ("node-b", "node-c"):
        assert await cluster.get(node, "acct:a") == b"50" and await cluster.get(node, "acct:b") == b"150"


async def test_coordinator_crash_before_deciding_new_primary_aborts(tcluster) -> None:
    cluster = await tcluster(persistent=True)
    reached, _ = await _pause_at(cluster, "node-a", "local_prepared")  # node-a prepared, nobody else
    task = await _exec_in_background(cluster, TRANSFER)
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    txid = cluster.last_txid()
    await _fail_over(cluster)
    await task
    assert await cluster.get("node-c", "acct:a") is None
    await cluster.start("node-a")  # replays its PREPARE: keys locked until recovery aborts it
    await _wait_until_or_dump(
        cluster, lambda: cluster.state("node-a", txid) == "ABORTED", 15, "recovery aborts on node-a"
    )
    assert cluster.state("node-c", txid) == "ABORTED"
    await _wait_until_or_dump(cluster, lambda: cluster.follows("node-a", "node-c"), 10, "node-a follows")
    assert await cluster.get("node-a", "acct:a") is None, "unlocked, no partial state"


async def test_coordinator_alone_with_the_decision_blocks_until_it_returns(tcluster) -> None:
    cluster = await tcluster(persistent=True)
    reached, _ = await _pause_at(cluster, "node-a", "decided")  # COMMIT durable on node-a only
    task = await _exec_in_background(cluster, TRANSFER)
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    txid = cluster.last_txid()
    await _fail_over(cluster)
    await task
    # 2PC's blocking problem: node-b and node-c both voted YES and cannot know the outcome.
    await _wait_until_or_dump(
        cluster, lambda: cluster.state("node-c", txid) == "IN_DOUBT", 10, "IN_DOUBT on the new primary"
    )
    for node in ("node-b", "node-c"):
        assert _locked(await cluster.get(node, "acct:a")), node
    assert _locked(await cluster.command("node-c", "SET", "acct:a", "1")), "new primary keeps the keys locked"
    status = await cluster.txstatus("node-c", txid)
    assert status["decision"] == "IN_DOUBT" and status["nodes"]["node-a"] == "UNREACHABLE"
    assert (await cluster.txstatus("node-c"))["metrics"]["in_doubt"] == 1

    await cluster.start("node-a")  # its ledger has the COMMIT decision
    await _wait_until_or_dump(
        cluster, lambda: all(cluster.state(n, txid) == "COMMITTED" for n in CORE), 15, "completed everywhere"
    )
    await _wait_until_or_dump(
        cluster,
        lambda: cluster.in_sync("node-a", "node-c") and cluster.in_sync("node-b", "node-c"),
        15,
        "in sync",
    )
    for node in CORE:
        assert await cluster.get(node, "acct:a") == b"50" and await cluster.get(node, "acct:b") == b"150"


async def test_participant_restart_while_prepared_stays_locked(tcluster) -> None:
    cluster = await tcluster(persistent=True)
    reached, resume = await _pause_at(cluster, "node-a", "votes_collected")
    task = await _exec_in_background(cluster, TRANSFER)
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    txid = cluster.last_txid()
    await cluster.stop("node-b")
    await cluster.start("node-b")
    assert cluster.state("node-b", txid) == "PREPARED", "PREPARE replayed from the ledger"
    assert _locked(await cluster.get("node-b", "acct:a"))
    resume.set()
    assert await task == ["OK", "OK"]
    await _wait_until_or_dump(
        cluster, lambda: cluster.state("node-b", txid) == "COMMITTED", 10, "node-b decided"
    )
    await _wait_until_or_dump(cluster, lambda: cluster.in_sync("node-b", "node-a"), 15, "node-b caught up")
    assert await cluster.get("node-b", "acct:a") == b"50" and await cluster.get("node-b", "acct:b") == b"150"


# ── membership and epochs ────────────────────────────────────────────


async def test_four_voters_after_join_and_stale_epoch_refused(tcluster) -> None:
    cluster = await tcluster()
    await _join_d(cluster)
    assert await cluster.leader_transaction("node-a", TRANSFER) == ["OK", "OK"]
    txid = cluster.last_txid()
    assert set(cluster.nodes["node-a"].txn.get(txid).votes) == set(ALL), "node-d is a participant"
    await _wait_until_or_dump(cluster, lambda: cluster.in_sync("node-d", "node-a"), 10, "node-d replicated")
    assert await cluster.get("node-d", "acct:b") == b"150"

    b = cluster.nodes["node-b"]
    stale = cluster.nodes["node-a"].election.election_epoch - 1
    ok, reason = await b.txn.handle_prepare("stale-1", "node-x", stale, [("SET", b"k", b"v")], list(ALL))
    assert not ok and "stale coordinator epoch" in reason
    ok, reason = await b.txn.handle_decide(txid, "ABORT", stale, "", "node-x")
    assert not ok and "stale epoch" in reason
    assert cluster.state("node-b", txid) == "COMMITTED"


async def test_multi_command_errors(tcluster) -> None:
    cluster = await tcluster()
    async with cluster.session("node-a") as s:
        assert isinstance(await s.cmd("EXEC"), RespError)
        assert await s.cmd("MULTI") == "OK"
        assert isinstance(await s.cmd("MULTI"), RespError)
        assert isinstance(await s.cmd("EXPIRE", "k", "5"), RespError)
        assert (await s.cmd("EXEC")).startswith("EXECABORT")
        assert await s.cmd("MULTI") == "OK"
        assert await s.cmd("SET", "k", "v") == "QUEUED"
        assert await s.cmd("DISCARD") == "OK"
    assert await cluster.get("node-a", "k") is None
    async with cluster.session("node-b") as s:  # replicas refuse EXEC like any write
        reply = await s.transaction([("SET", "k", "v")])
    assert isinstance(reply, RespError) and (
        "refusing writes" in reply or "not primary" in reply or reply.startswith("LEADER ")  # P6 redirect
    )


# ── smart client and gateway ─────────────────────────────────────────


async def test_a_committed_transaction_not_yet_applied_on_a_node_answers_tryagain(tcluster) -> None:
    """A COMMIT keeps its keys locked on a node until that node applies the TXN entry,
    which can trail the client's reply. A follow-up transaction on those keys then gets a
    retryable -TRYAGAIN (nothing applied, counted as "applying"), not a conflict abort;
    single-key commands there get TRYAGAIN too, and the smart client retries through it."""
    from miniredis.smart_client import SmartClient

    cluster = await tcluster()  # async: node-a applies at append, node-b never gets the entry
    cluster.faults.block("node-a", "node-b", {"AppendEntries"})
    async with cluster.session("node-a") as s:
        assert await s.transaction([("SET", "acct:x", "1")]) == ["OK"]
        first = cluster.last_txid()
        b = cluster.nodes["node-b"].txn
        await _wait_until_or_dump(
            cluster, lambda: b.committed_holder(b"acct:x") == first, 5, "node-b committed, not applied"
        )
        reply = await s.transaction([("SET", "acct:x", "2")])
    assert isinstance(reply, RespError) and reply.startswith("TRYAGAIN transaction "), reply
    assert f"key 'acct:x' is committed by transaction {first} and not applied on node-b yet" in reply
    assert await cluster.get("node-a", "acct:x") == b"1"
    second = cluster.last_txid()
    await _wait_until_or_dump(
        cluster, lambda: all(cluster.state(n, second) == "ABORTED" for n in CORE), 5, "aborted everywhere"
    )
    assert (await cluster.txstatus("node-a"))["metrics"]["aborts"] == {"applying": 1}
    single = cluster.nodes["node-b"].dispatcher.locked(b"acct:x")  # its refusal for GET/SET/...
    assert (
        single
        == f"-TRYAGAIN key 'acct:x' is committed by transaction {first} and not applied on this node yet\r\n".encode()
    )

    client = SmartClient([f"127.0.0.1:{cluster.tcp[n]}" for n in CORE], max_attempts=10, backoff=0.1)
    pending = asyncio.ensure_future(client.transaction([("SET", "acct:x", "4")]))
    await asyncio.sleep(0.3)
    assert not pending.done(), "still retrying while node-b has not applied the first"
    cluster.faults.heal()
    assert await asyncio.wait_for(pending, 10) == {"committed": True, "results": ["OK"]}
    assert client.rediscoveries == 0, "TRYAGAIN for a committed lock keeps the leader"


async def test_smart_client_and_gateway_transactions(tcluster) -> None:
    from miniredis.gateway import serve
    from miniredis.smart_client import SmartClient
    from tests.test_gateway import http
    from tests.test_leader_recovery import _free_ports

    cluster = await tcluster()
    client = SmartClient([f"127.0.0.1:{cluster.tcp[n]}" for n in CORE])
    outcome = await client.transaction([("SET", "acct:a", "50"), ("DEL", "nothing")])
    assert outcome == {"committed": True, "results": ["OK", 0]}
    await client.set("w", "1")
    await _wait_until_or_dump(
        cluster,
        lambda: not any(cluster.nodes[n].txn.lock_holder(b"acct:a") for n in CORE),
        10,
        "the committed transaction's key is released",
    )
    cluster.faults.block("node-a", "node-b", {"Prepare"})
    aborted = await client.transaction([("SET", "acct:a", "60")])
    assert aborted["committed"] is False and "node-b unreachable" in aborted["reason"] and aborted["txid"]
    cluster.faults.heal()

    port = _free_ports(1)[0]
    server = await serve([f"127.0.0.1:{cluster.tcp[n]}" for n in CORE], "127.0.0.1", port)
    try:
        body = b'{"ops": [{"op": "SET", "key": "acct:alice", "value": "40"}, {"op": "SET", "key": "acct:bob", "value": "160"}]}'
        status, reply = await http(port, "POST", "/txn", body)
        assert status == 200 and reply["committed"] and reply["results"] == ["OK", "OK"]
        # A COMMIT holds its keys until each participant applies it, which can trail the
        # reply under load: wait, so the next PREPARE is refused only by the fault.
        await _wait_until_or_dump(
            cluster,
            lambda: (
                not any(
                    cluster.nodes[n].txn.lock_holder(k) for n in CORE for k in (b"acct:alice", b"acct:bob")
                )
            ),
            10,
            "the committed transaction's keys are released",
        )
        cluster.faults.block("node-a", "node-c", {"Prepare"})
        status, reply = await http(port, "POST", "/txn", body)
        assert status == 409 and reply["decision"] == "ABORT" and "node-c unreachable" in reply["reason"]
        cluster.faults.heal()
        for bad in (
            b'{"ops": []}',
            b'{"ops": [{"op": "EXPIRE", "key": "k"}]}',
            b'{"ops": [{"op": "SET", "key": "k"}]}',
            b"nope",
        ):
            assert (await http(port, "POST", "/txn", bad))[0] == 400, bad
        status, report = await http(port, "GET", "/txns")
        assert (
            status == 200
            and report["metrics"]["commits"] == 2
            and report["metrics"]["aborts"]["unreachable"] == 2
        )
        assert {t["state"] for t in report["recent"] if t["participants"]} == {"COMMITTED", "ABORTED"}
        status, html = await http(port, "GET", "/")
        assert 'fetch("/txns"' in html and 'id="txgo"' in html and "Two-phase commit" in html
    finally:
        server.close()
        await server.wait_closed()


# ── termination rule: the coordinator decides whether a COMMIT can exist ──


async def test_reachable_undecided_coordinator_aborts_despite_a_down_participant(tcluster) -> None:
    cluster = await tcluster(persistent=True)
    reached, _ = await _pause_at(cluster, "node-a", "votes_collected")  # all YES, no decision
    task = await _exec_in_background(cluster, TRANSFER)
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    txid = cluster.last_txid()
    await cluster.stop("node-b")  # a non-coordinator participant goes down
    await cluster.stop("node-a")  # then the coordinator, before deciding
    await task
    await cluster.start("node-a")  # the coordinator returns (PREPARED, undecided); node-b stays down
    await _wait_until_or_dump(
        cluster, lambda: cluster.primaries() in (["node-a"], ["node-c"]), 15, "a primary"
    )
    await _wait_until_or_dump(
        cluster,
        lambda: all(cluster.state(n, txid) == "ABORTED" for n in ("node-a", "node-c")),
        15,
        "ABORT even though node-b is unreachable",
    )
    primary = await _follow_the_primary(cluster, "node-a")
    assert await cluster.get(primary, "acct:a") is None, "keys unlocked, no partial state"
    assert await cluster.get("node-a", "acct:b") is None
    await cluster.start("node-b")  # returns PREPARED from its ledger and learns the decision
    await _wait_until_or_dump(
        cluster, lambda: cluster.state("node-b", txid) == "ABORTED", 15, "node-b learns ABORT"
    )
    await _follow_the_primary(cluster, "node-b")
    assert await cluster.get("node-b", "acct:a") is None


async def test_removed_participant_does_not_lock_keys_forever(tcluster) -> None:
    cluster = await tcluster(persistent=True)
    await _join_d(cluster)
    reached, _ = await _pause_at(cluster, "node-a", "votes_collected")
    task = await _exec_in_background(cluster, TRANSFER)
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    txid = cluster.last_txid()
    await cluster.stop("node-b")  # an in-doubt participant that never comes back...
    assert await cluster.command("node-a", "LEAVE", "node-b") == b"+OK"  # ...is removed
    await _wait_until_or_dump(cluster, lambda: "node-b" not in cluster.voters("node-c"), 10, "node-b removed")
    await cluster.stop("node-a")  # coordinator down: IN_DOUBT, keys locked
    await task
    await steer_election(cluster, "node-d")  # 2 of the 3 voters
    await _wait_until_or_dump(
        cluster,
        lambda: cluster.state("node-d", txid) == "IN_DOUBT",
        10,
        "IN_DOUBT while the coordinator is down",
    )
    assert _locked(await cluster.get("node-c", "acct:a"))
    await cluster.start("node-a")  # coordinator back, undecided: ABORT although node-b is gone for good
    await _wait_until_or_dump(
        cluster,
        lambda: all(cluster.state(n, txid) == "ABORTED" for n in ("node-a", "node-c", "node-d")),
        15,
        "aborted",
    )
    await _follow_the_primary(cluster, "node-c", "node-d")
    for node in ("node-c", "node-d"):
        assert await cluster.get(node, "acct:a") is None, node


# ── snapshot installs keep 2PC state ─────────────────────────────────


async def test_snapshot_fallback_past_a_missed_commit_releases_its_keys(tcluster) -> None:
    """node-b votes YES, then misses the TXN entry and the decision; the leader's log no
    longer has the entry (compacted past it) and Merkle repair is unavailable, so it
    catches up by full snapshot to a position past the commit. It must not keep the keys
    locked forever (that entry is never re-sent). P7: a Raft follower catches up through
    InstallSnapshot (the leader's snapshot is past the commit), not a full SyncSnapshot."""
    cluster = await tcluster(persistent=True)
    b = cluster.nodes["node-b"]
    cluster.faults.block("node-a", "node-b", {"AppendEntries", "Decide"})
    cluster.faults.block("node-b", "node-a", {"MerkleBegin"})
    assert await cluster.leader_transaction("node-a", TRANSFER) == ["OK", "OK"]
    txid = cluster.last_txid()
    assert cluster.state("node-b", txid) == "PREPARED" and _locked(await cluster.get("node-b", "acct:a"))
    leader_log = cluster.nodes["node-a"].election.node_log
    await _wait_until_or_dump(
        cluster, lambda: leader_log.applied == leader_log.last(), 5, "the TXN entry is applied"
    )
    leader_log.log.compact_to(
        leader_log.log.applied
    )  # as after a snapshot and more writes: node-b needs a snapshot

    installer = b.replica_servicer._installer
    assert installer is not None
    before = installer.installed
    cluster.faults.heal()  # replication back, decision still lost, Merkle still unavailable
    cluster.faults.block("node-a", "node-b", {"Decide"})
    cluster.faults.block("node-b", "node-a", {"MerkleBegin"})
    assert await cluster.command("node-a", "SET", "trigger", "1") == b"+OK"  # arrives as a gap
    await _wait_until_or_dump(
        cluster,
        lambda: installer.installed > before,
        15,
        "node-b installed the leader's snapshot",
    )
    cluster.faults.heal()
    await _wait_until_or_dump(
        cluster,
        lambda: cluster.state("node-b", txid) == "COMMITTED" and not b.txn.lock_holder(b"acct:a"),
        10,
        "keys released: the installed snapshot already contains the commit",
    )
    assert await cluster.get("node-b", "acct:a") == b"50" and await cluster.get("node-b", "acct:b") == b"150"

    await cluster.stop("node-b")  # the release survives a restart (ledger replay)
    await cluster.start("node-b")
    assert cluster.state("node-b", txid) == "COMMITTED" and not cluster.nodes["node-b"].txn.lock_holder(
        b"acct:a"
    )
    await _wait_until_or_dump(cluster, lambda: cluster.in_sync("node-b", "node-a"), 15, "node-b in sync")
    assert await cluster.get("node-b", "acct:b") == b"150"


async def test_undecided_transaction_survives_a_full_snapshot_install(tcluster) -> None:
    cluster = await tcluster(persistent=True)
    reached, resume = await _pause_at(cluster, "node-a", "votes_collected")
    task = await _exec_in_background(cluster, TRANSFER)
    await wait_for_or_dump(cluster, reached.wait(), 5, "the coordinator reaches its test pause")
    txid = cluster.last_txid()
    b = cluster.nodes["node-b"]
    b.store.set(b"rogue", b"x")
    cluster.faults.block("node-b", "node-a", {"MerkleBegin"})
    assert await b._sync_from(f"127.0.0.1:{cluster.grpc['node-a']}")
    assert b.repairs[-1]["method"] == "full_snapshot" and b.store.get(b"rogue") is None
    assert cluster.state("node-b", txid) == "PREPARED" and b.txn.undecided_holder(b"acct:a") == txid
    assert _locked(await cluster.get("node-b", "acct:a")), "no unlocked value for a prepared key"
    cluster.faults.heal()
    resume.set()
    assert await task == ["OK", "OK"]
    await _wait_until_or_dump(
        cluster, lambda: cluster.state("node-b", txid) == "COMMITTED", 10, "decided on node-b"
    )
    await _wait_until_or_dump(cluster, lambda: cluster.in_sync("node-b", "node-a"), 10, "node-b in sync")
    assert await cluster.get("node-b", "acct:a") == b"50"


async def test_leader_transaction_surfaces_an_unknown_outcome_and_never_resends() -> None:
    """P5: EXEC is retried only after "not primary" (refused before 2PC began); an
    UNCERTAIN / outcome-unknown reply may still commit, so it is returned after one try."""
    from contextlib import asynccontextmanager

    class Scripted:
        def __init__(self, reply: RespError) -> None:
            self.reply, self.execs = reply, 0

        @asynccontextmanager
        async def session(self, node_id: str):
            outer = self

            class Session:
                async def transaction(self, ops):
                    outer.execs += 1
                    return outer.reply

            yield Session()

    for reply in (
        RespError("UNCERTAIN transaction 3-1 committed but not applied here: commit outcome unknown: ..."),
        RespError("ERR write outcome unknown (the leader stepped down)"),
    ):
        cluster = Scripted(reply)
        assert await TxnCluster.leader_transaction(cluster, "node-a", TRANSFER) == reply  # type: ignore[arg-type]
        assert cluster.execs == 1
