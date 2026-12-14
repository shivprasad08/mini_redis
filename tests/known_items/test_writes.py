"""Items (a), (e), (h), (i), (j): what a client can observe after a write."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path

import grpc
import pytest

from miniredis.cluster import WriteAdmissionGate
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.ledger import LedgerWriteError
from miniredis.mutex.protocol import FencingToken
from miniredis.protocol import Command
from miniredis.pubsub import PubSub
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2_grpc
from miniredis.replication.replicator import ReplicaServicer, Replicator
from miniredis.storage import Store
from miniredis.testing.history import HistoryRecorder, RecordingClient
from miniredis.testing.linearizability import Operation, check, load_jsonl
from tests.known_items._setup import known_item_setup, require
from tests.test_leader_recovery import LocalCluster, _bootstrap, _free_ports, _wait_until
from tests.test_transactions import TRANSFER, _locked

TOKEN = str(FencingToken(epoch=1, lamport_ts=1, counter=1, node_id="client")).encode()


@dataclass
class OneOfFive:
    """A quorum-mode primary of a five-node cluster that reaches only one replica."""

    dispatcher: Dispatcher
    replica_store: Store


@pytest.fixture
async def one_of_five() -> AsyncIterator[OneOfFive]:
    replica_store = Store()
    progress = ReplicationProgress("node-b", role="replica", epoch=0)
    progress.update_role_and_epoch("replica", 5)
    server = grpc.aio.server()
    replication_pb2_grpc.add_ReplicationServiceServicer_to_server(
        ReplicaServicer(replica_store, node_id="node-b", progress=progress), server
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    dead = [f"127.0.0.1:{p}" for p in _free_ports(3)]  # nothing listens: connection refused
    replicator = Replicator(
        [f"127.0.0.1:{port}", *dead],
        total_cluster_size=5,
        write_mode="quorum",
        write_timeout_seconds=1.0,
        epoch=5,
        node_id="node-a",
    )
    gate = WriteAdmissionGate(can_serve_writes=True)
    dispatcher = Dispatcher(Store(), PubSub(pubsub_message_framer), writes_enabled=True, write_gate=gate)
    dispatcher.set_replicator(replicator)
    try:
        yield OneOfFive(dispatcher, replica_store)
    finally:
        await replicator.aclose()
        await server.stop(grace=0)


def op(kind: str, value: str | None, start: int, end: int, result: str = "ok", error: str = "") -> Operation:
    return Operation("c1", kind, "k", value, start, end, result, error=error)


async def test_a_characterize_failed_quorum_write_is_applied_on_the_replica_that_acked(one_of_five) -> None:
    """Item (a), the mechanism: the replica applies before the quorum is known."""
    reply = await one_of_five.dispatcher.handle_command(Command("SET", [b"k", b"v"]), object())
    assert reply == b"-ERR quorum not reached, write not applied\r\n"
    assert one_of_five.dispatcher.store.get(b"k") is None, "the primary did not apply it"
    assert one_of_five.replica_store.get(b"k") == b"v", "but the replica that acked did"
    # Read from that replica: under "a failed write did not happen" this is a violation;
    # counting quorum errors as unknown (--quorum-error-as unknown) it is linearizable.
    history = [op("set", "v", 0, 1, "fail", reply.decode().strip("-\r\n")), op("get", "v", 2, 3)]
    assert check(history).status == "violation"
    assert check(history, quorum_error_as="unknown").status == "linearizable"


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="item (a): replicas apply a write before the quorum is known, so a write reported "
    "'not applied' is readable on a replica and is adopted if that replica becomes primary "
    "(P5: commit only after a quorum, then apply)",
)
async def test_a_failed_quorum_write_is_not_visible_anywhere(one_of_five) -> None:
    reply = await one_of_five.dispatcher.handle_command(Command("SET", [b"k", b"v"]), object())
    require(reply.startswith(b"-ERR quorum not reached"), f"the write did not fail its quorum: {reply!r}")
    assert one_of_five.replica_store.get(b"k") is None


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="item (i): FENCED_SET's quorum failure is '-READONLY quorum write failed: ' with an "
    "empty reason (strings.py:219 formats the write gate's reason, which is empty while the gate "
    "is open) and a READONLY code for what SET reports as '-ERR quorum not reached' (P12)",
)
async def test_i_fenced_set_quorum_failure_names_its_reason(one_of_five) -> None:
    reply = await one_of_five.dispatcher.handle_command(Command("FENCED_SET", [b"k", b"v", TOKEN]), object())
    require(reply.startswith(b"-"), f"FENCED_SET did not fail its quorum: {reply!r}")
    message = reply.decode().strip("-\r\n")
    assert message.split(":", 1)[-1].strip(), f"no reason in {message!r}"


async def test_i_characterize_empty_reason(one_of_five) -> None:
    reply = await one_of_five.dispatcher.handle_command(Command("FENCED_SET", [b"k", b"v", TOKEN]), object())
    assert reply == b"-READONLY quorum write failed: \r\n"


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="item (h): FENCED_SET's plan checks only the write gate (open on any node in the "
    "majority), never WritePath.refusal(), so a replica applies it locally and replies +OK "
    "(strings.py:179; P12)",
)
async def test_h_fenced_set_on_a_replica_is_refused() -> None:
    store = Store()
    gate = WriteAdmissionGate(can_serve_writes=True)  # a replica on the majority side
    replica = Dispatcher(store, PubSub(pubsub_message_framer), writes_enabled=False, write_gate=gate)
    refused = await replica.handle_command(Command("SET", [b"k", b"v"]), object())
    require(refused == b"-ERR node is not primary\r\n", f"SET on the replica got {refused!r}")
    reply = await replica.handle_command(Command("FENCED_SET", [b"k", b"v", TOKEN]), object())
    assert reply.startswith(b"-"), reply
    assert store.get(b"k") is None


async def test_h_characterize_replica_diverges_after_a_partition_heals(cluster_factory) -> None:
    """A replica's gate starts closed ("node is not primary"), but the majority monitor
    reopens it on any node when a partition heals (cluster.py:223)."""
    cluster: LocalCluster = cluster_factory(write_mode="quorum")
    await _bootstrap(cluster)
    b = cluster.nodes["node-b"]
    assert (
        await cluster.command("node-b", "FENCED_SET", "k", "v", TOKEN.decode())
        == b"-READONLY node is not primary"
    )
    cluster.faults.isolate("node-b", {"Heartbeat"})
    await _wait_until(
        lambda: not b.write_gate.can_serve_writes and "minority" in b.write_gate.reason, 10, "minority"
    )
    cluster.faults.heal()
    await _wait_until(lambda: b.write_gate.can_serve_writes, 10, "node-b's gate reopens")
    assert b.election.role == "replica" and not b.dispatcher.writes_enabled
    assert await cluster.command("node-b", "FENCED_SET", "k", "replica-only", TOKEN.decode()) == b"+OK"
    assert await cluster.command("node-b", "GET", "k") == b"replica-only"
    assert await cluster.command("node-a", "GET", "k") == b"$-1", "the primary never saw it"


async def test_e_async_mode_loses_an_acknowledged_write_on_failover(cluster_factory, tmp_path: Path) -> None:
    """Item (e): expected in async mode (README "async mode can lose acknowledged writes");
    the checker reports the lost write as a violation."""
    cluster: LocalCluster = cluster_factory(write_mode="async")
    await _bootstrap(cluster)
    path = tmp_path / "async-failover.jsonl"
    with HistoryRecorder(path) as recorder:
        writer = RecordingClient("writer", "127.0.0.1", cluster.tcp["node-a"], recorder)
        assert (await writer.set("k", "kept"))["result"] == "ok"
        await _wait_until(
            lambda: cluster.in_sync("node-b", "node-a") and cluster.in_sync("node-c", "node-a"),
            5,
            "first write replicated",
        )
        for replica in ("node-b", "node-c"):
            cluster.faults.block("node-a", replica, {"ReplicateWrite"})
        assert (await writer.set("k", "lost"))["result"] == "ok", "async mode acknowledges at once"
        await writer.close()
        await cluster.stop("node-a")
        await _wait_until(lambda: cluster.primaries() == ["node-c"], 15, "node-c takes over")
        reader = RecordingClient("reader", "127.0.0.1", cluster.tcp["node-c"], recorder)
        assert (await reader.get("k"))["value"] == "kept"
        await reader.close()
    verdict = check(load_jsonl(str(path)))
    assert verdict.status == "violation"
    assert [o.value for o in verdict.violations[0].window if o.op == "set"][-1] == "lost"


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="item (j): if the coordinator's ledger refuses the committed TXN entry "
    "(write_path.py:218), the transaction stays COMMITTED but unapplied on the coordinator, "
    "so its keys stay locked there until a restart or snapshot install (P5)",
)
async def test_j_keys_are_released_after_an_unpersisted_commit(tcluster) -> None:
    with known_item_setup("item (j): commit with one ledger failure"):
        cluster = await tcluster(persistent=True)
        a = await _commit_with_one_ledger_failure(cluster)
    await asyncio.sleep(3)  # several reconcile rounds: time for any recovery to run
    assert not _locked(await cluster.get("node-a", "acct:a")), "acct:a still locked on node-a"
    assert a.ledger is not None and a.ledger.failed is None


async def test_j_characterize_keys_stay_locked_on_the_coordinator(tcluster) -> None:
    cluster = await tcluster(persistent=True)
    await _commit_with_one_ledger_failure(cluster)
    await asyncio.sleep(1)
    assert _locked(await cluster.get("node-a", "acct:a"))
    assert await cluster.get("node-b", "acct:a") == b"50", "replicas applied the TXN entry"
    assert await cluster.get("node-a", "other") is None, "other keys and the ledger still work"


async def _commit_with_one_ledger_failure(cluster):
    a = cluster.nodes["node-a"]
    ledger = a.ledger
    assert ledger is not None
    original = ledger.append_op

    def fail_txn_once(**kwargs):
        if kwargs.get("op") == "TXN":
            ledger.append_op = original  # transient: only this append fails
            raise LedgerWriteError("injected: disk full")
        return original(**kwargs)

    ledger.append_op = fail_txn_once
    async with cluster.session("node-a") as s:
        reply = await s.transaction(TRANSFER)
    assert "UNCERTAIN" in str(reply) or "not persisted" in str(reply), reply
    return a
