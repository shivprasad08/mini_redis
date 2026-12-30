"""Merkle-tree anti-entropy: the tree, the repair record, and repair in a cluster.

Repair compares the replica's tree with a frozen view of the primary at one
replication sequence S, transfers only the buckets that differ and applies only
the keys that differ (deletions included), then adopts (epoch, S, digest).
"""

from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path

import grpc
import pytest

from miniredis.ledger import WriteLedger, verify_file
from miniredis.ledger_replay import replay
from miniredis.merkle import LEAVES, bucket_of
from miniredis.peer_channel import open_peer_channel
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc
from miniredis.storage import Store
from tests.test_leader_recovery import _wait_until, leader_write, steer_election
from tests.test_membership import CORE, MemberCluster

# ── the tree ──────────────────────────────────────────────────────────


def test_incremental_tree_matches_a_full_rebuild() -> None:
    now = [1000.0]
    store = Store(clock=lambda: now[0])
    rnd = random.Random(7)
    for i in range(4000):
        key = f"k{rnd.randrange(500)}".encode()
        r = rnd.random()
        if r < 0.5:
            store.set(key, str(i).encode())
        elif r < 0.65:
            store.delete(key)
        elif r < 0.75:
            store.expire_at(key, now[0] + rnd.randrange(1, 40))
        elif r < 0.85:
            store.apply_ops([("SET", key, b"txn"), ("DEL", f"k{rnd.randrange(500)}".encode(), b"")])
        else:
            now[0] += 1
            store.get(key)  # may evict an expired key
        if i % 997 == 0:
            store.merkle.root  # interleave reads: hashes are refreshed lazily
    store.purge_expired()
    rebuilt = Store(clock=lambda: now[0])
    rebuilt.replace_all(store.snapshot_items())
    assert store.merkle.hashes() == rebuilt.merkle.hashes()
    assert store.merkle.rehashed_buckets < 4000, "no per-write rebuild"


def test_one_differing_key_changes_one_bucket_path() -> None:
    a, b = Store(), Store()
    for i in range(300):
        a.set(f"key{i}".encode(), b"v")
        b.set(f"key{i}".encode(), b"v")
    assert a.merkle.root == b.merkle.root
    b.set(b"key7", b"changed")
    leaves = [i for i in range(LEAVES) if a.merkle.level(2)[i] != b.merkle.level(2)[i]]
    middles = [i for i in range(16) if a.merkle.level(1)[i] != b.merkle.level(1)[i]]
    assert leaves == [bucket_of(b"key7")] and middles == [bucket_of(b"key7") // 16]


async def test_repair_record_replays_and_is_hash_chained(tmp_path: Path) -> None:
    # async (not asyncio.run): asyncio.run would unset the session-wide event loop
    ledger = WriteLedger(tmp_path)
    ledger.open()
    ledger.append_op(epoch=1, seq=1, op="SET", key=b"a", value=b"1")
    ledger.append_op(epoch=1, seq=2, op="SET", key=b"gone", value=b"x")
    ledger.append_repair(
        epoch=1,
        seq=7,
        digest="d" * 64,
        adopt_head="",
        changes=[(b"a", b"2", None), (b"gone", None, None), (b"new", b"n", 4102444800.0)],
        watermarks={},
    )
    ledger.append_op(epoch=1, seq=8, op="SET", key=b"after", value=b"y")
    await ledger.close()

    assert verify_file(tmp_path / "ledger.jsonl").ok
    reopened = WriteLedger(tmp_path)
    store = Store()
    epoch, seq = replay(reopened.open(), store)
    await reopened.close()
    assert (epoch, seq) == (1, 8)
    assert (
        store.get(b"a") == b"2"
        and store.get(b"gone") is None
        and store.get(b"new") == b"n"
        and store.get(b"after") == b"y"
    )

    path = tmp_path / "ledger.jsonl"
    lines = path.read_bytes().split(b"\n")
    lines[2] = lines[2].replace(b'"seq":7', b'"seq":6')  # tamper with the repair record
    path.write_bytes(b"\n".join(lines))
    assert not verify_file(path).ok


# ── repair in a cluster ───────────────────────────────────────────────


@pytest.fixture
async def mcluster(tmp_path: Path):
    clusters: list[MemberCluster] = []

    async def make(persistent: bool = True) -> MemberCluster:
        cluster = MemberCluster(tmp_path if persistent else None)
        clusters.append(cluster)
        await cluster.start(*CORE)
        await steer_election(cluster, "node-a", timeout=10)
        return cluster

    yield make
    for cluster in clusters:
        await cluster.close()


async def _fill(cluster: MemberCluster, n: int) -> None:
    for i in range(n):
        assert await leader_write(cluster, "node-a", "SET", f"key{i}", f"v{i}") == b"+OK"
    await _wait_until(
        lambda: cluster.in_sync("node-b", "node-a") and cluster.in_sync("node-c", "node-a"), 15, "filled"
    )


def _primary_address(cluster: MemberCluster) -> str:
    return f"127.0.0.1:{cluster.grpc['node-a']}"


def _same_data(cluster: MemberCluster, a: str, b: str) -> bool:
    return cluster.nodes[a].store.snapshot_items() == cluster.nodes[b].store.snapshot_items() or sorted(
        cluster.nodes[a].store.snapshot_items()
    ) == sorted(cluster.nodes[b].store.snapshot_items())


async def test_gap_is_repaired_by_transferring_only_differing_keys(mcluster) -> None:
    cluster = await mcluster()
    await _fill(cluster, 300)
    b = cluster.nodes["node-b"]
    before = len(b.repairs)  # node-b's startup catch-up (empty store: full snapshot) is not part of this test
    cluster.faults.block("node-a", "node-b", {"AppendEntries"})  # node-b misses these writes
    missed = {"key1": "new1", "key2": "new2", "fresh1": "f1", "fresh2": "f2"}
    for key, value in missed.items():
        assert await leader_write(cluster, "node-a", "SET", key, value) == b"+OK"
    for key in ("key3", "key4"):
        assert await leader_write(cluster, "node-a", "DEL", key) == b":1"
    # The leader's log no longer has what node-b misses (as after a snapshot and more
    # writes): it asks node-b to re-synchronize, and node-b repairs by Merkle diff.
    leader_log = cluster.nodes["node-a"].election.node_log
    await _wait_until(lambda: leader_log.applied == leader_log.last(), 5, "the leader applied the writes")
    leader_log.log.compact_to(leader_log.log.applied)
    cluster.faults.heal()
    assert await leader_write(cluster, "node-a", "SET", "trigger", "t") == b"+OK"

    # The repair is recorded after its ledger record is durable, which can be just after in_sync.
    await _wait_until(
        lambda: (
            cluster.in_sync("node-b", "node-a") and any(r["method"] == "merkle" for r in b.repairs[before:])
        ),
        20,
        "node-b repaired",
    )
    repair = next(r for r in reversed(b.repairs) if r["method"] == "merkle")
    assert repair["ok"], repair
    assert set(repair["changed_keys"]) >= set(missed) | {"key3", "key4"}
    assert repair["changed"] <= len(missed) + 3, "only the differing keys were applied"
    assert repair["keys_transferred"] <= 40 and repair["buckets_fetched"] <= 12, (
        "only differing buckets were fetched"
    )
    assert all(r["method"] == "merkle" for r in b.repairs[before:]), b.repairs
    await _wait_until(lambda: _same_data(cluster, "node-a", "node-b"), 10, "same data")
    assert b.store.merkle.root == cluster.nodes["node-a"].store.merkle.root
    assert await cluster.command("node-b", "GET", "key3") == b"$-1"

    assert json.loads(await cluster.command("node-b", "VERIFY"))["ok"] is True
    report = await cluster.staleness("node-a")
    assert report["node-b"]["status"] == "IN_SYNC"
    kinds = [
        json.loads(line)["kind"]
        for line in (Path(b._config.data_dir) / "ledger.jsonl").read_text().splitlines()
    ]
    assert "repair" in kinds and "checkpoint" not in kinds[kinds.index("repair") :]
    snapshot = json.loads(await cluster.command("node-a", "SNAPSHOT"))
    assert snapshot["status"] == "COMPLETED"

    await cluster.stop("node-b")  # the repair record replays after a restart
    await cluster.start("node-b")
    await _wait_until(lambda: cluster.in_sync("node-b", "node-a"), 15, "node-b back in sync")
    assert _same_data(cluster, "node-a", "node-b")
    assert json.loads(await cluster.command("node-b", "VERIFY"))["ok"] is True


async def test_divergent_replica_is_corrected_key_by_key(mcluster) -> None:
    cluster = await mcluster()
    await _fill(cluster, 200)
    b = cluster.nodes["node-b"]
    b.store.set(b"rogue", b"only-on-b")  # extra key
    b.store.set(b"key10", b"diverged")  # different value
    b.store.delete(b"key11")  # missing key
    assert await b._sync_from(_primary_address(cluster))
    repair = b.repairs[-1]
    assert repair["method"] == "merkle" and repair["ok"]
    assert sorted(repair["changed_keys"]) == ["key10", "key11", "rogue"]
    assert (
        b.store.get(b"rogue") is None and b.store.get(b"key10") == b"v10" and b.store.get(b"key11") == b"v11"
    )
    assert b.store.merkle.root == cluster.nodes["node-a"].store.merkle.root
    assert b.progress.snapshot().history_digest == cluster.nodes["node-a"].progress.snapshot().history_digest


async def test_primary_view_is_frozen_at_one_sequence(mcluster) -> None:
    cluster = await mcluster(persistent=False)
    await _fill(cluster, 50)
    a = cluster.nodes["node-a"]
    seq_before = a.progress.snapshot().last_applied_sequence
    channel = open_peer_channel(_primary_address(cluster))
    try:
        stub = replication_pb2_grpc.ReplicationServiceStub(channel)
        begin = await stub.MerkleBegin(replication_pb2.MerkleBeginRequest(requester_node_id="test"))
        assert begin.sequence == seq_before and begin.root == a.store.merkle.root
        for i in range(20):  # the primary moves on after S
            assert await leader_write(cluster, "node-a", "SET", f"late{i}", "x") == b"+OK"
        assert await leader_write(cluster, "node-a", "DEL", "key0") == b":1"
        buckets = sorted({bucket_of(f"late{i}".encode()) for i in range(20)} | {bucket_of(b"key0")})
        reply = await stub.MerkleBucket(
            replication_pb2.MerkleBucketRequest(session_id=begin.session_id, buckets=buckets)
        )
        keys = {item.raw_key for entries in reply.buckets for item in entries.items}
        assert not any(k.startswith(b"late") for k in keys) and b"key0" in keys, "bucket contents are as of S"
        nodes = await stub.MerkleNodes(
            replication_pb2.MerkleNodesRequest(session_id=begin.session_id, level=0, indexes=[0])
        )
        assert [h.hex() for h in nodes.raw_hashes] == [begin.root] != [a.store.merkle.root]
        await stub.MerkleEnd(replication_pb2.MerkleEndRequest(session_id=begin.session_id))
        with pytest.raises(grpc.aio.AioRpcError):
            await stub.MerkleNodes(
                replication_pb2.MerkleNodesRequest(session_id=begin.session_id, level=0, indexes=[0])
            )
    finally:
        await channel.close()


async def test_repair_during_concurrent_writes_converges(mcluster) -> None:
    """A leader-requested re-sync while writes continue: node-b misses entries the
    leader's log no longer has, the leader asks it to re-sync, and node-b repairs by
    Merkle diff while the leader and node-c keep committing writes. node-b refuses
    AppendEntries until its repair is installed, so its store stays still while it is
    compared, and the leader neither steps down nor loses its term meanwhile."""
    cluster = await mcluster(persistent=False)
    await _fill(cluster, 100)
    a, b = cluster.nodes["node-a"], cluster.nodes["node-b"]
    term = a.election.election_epoch
    stop = asyncio.Event()

    async def writer() -> int:
        i = 0
        while not stop.is_set():
            assert await leader_write(cluster, "node-a", "SET", f"w{i % 30}", str(i)) == b"+OK"
            i += 1
        return i

    cluster.faults.block("node-a", "node-b", {"AppendEntries"})
    task = asyncio.create_task(writer())
    try:
        await asyncio.sleep(0.3)
        b.store.set(b"rogue", b"x")  # a divergence only a state transfer can repair
        await _wait_until(lambda: a.election.node_log.applied > (term, 101), 5, "writes committed")
        a.election.node_log.log.compact_to(
            a.election.node_log.log.applied
        )  # as after a snapshot and more writes
        before = len(b.repairs)
        cluster.faults.heal()
        await _wait_until(
            lambda: any(r["method"] == "merkle" and r["ok"] for r in b.repairs[before:]),
            15,
            "node-b repaired by Merkle diff while writes continue",
        )
        await asyncio.sleep(0.3)
    finally:
        stop.set()
        writes = await task
    assert writes > 20
    assert cluster.primaries() == ["node-a"] and a.election.election_epoch == term, "no step-down"
    await _wait_until(
        lambda: cluster.in_sync("node-b", "node-a") and _same_data(cluster, "node-a", "node-b"),
        15,
        "converged",
    )
    assert b.store.get(b"rogue") is None


async def test_keys_locked_by_an_undecided_transaction_are_not_changed(mcluster) -> None:
    cluster = await mcluster(persistent=False)
    await _fill(cluster, 50)
    b = cluster.nodes["node-b"]
    epoch = cluster.nodes["node-a"].election.election_epoch
    assert (await b.txn.handle_prepare("t-1", "node-x", epoch, [("SET", b"key5", b"z")], ["node-b"]))[0]
    b.store.set(b"key6", b"diverged")  # an unlocked difference is repaired...
    assert await b._sync_from(_primary_address(cluster))
    assert b.repairs[-1]["method"] == "merkle" and b.repairs[-1]["changed_keys"] == ["key6"]
    assert b.txn.undecided_holder(b"key5") == "t-1", "...and the lock is untouched"

    b.store.set(b"key5", b"diverged")  # a locked key that differs is never changed by repair
    from miniredis.replication.sync import merkle_repair_from_primary

    result = await merkle_repair_from_primary(
        _primary_address(cluster),
        b.store,
        b.replica_servicer,
        b.progress,
        b.lamport_clock,
        "node-b",
        undecided_holder=b.txn.undecided_holder,
    )
    assert not result.ok and "locked by undecided transaction t-1" in result.reason
    assert b.store.get(b"key5") == b"diverged"
    await b.txn.handle_decide("t-1", "ABORT", epoch, "test cleanup", "node-x")


async def test_falls_back_to_a_full_snapshot_when_merkle_repair_is_unavailable(mcluster) -> None:
    cluster = await mcluster(persistent=False)
    await _fill(cluster, 30)
    b = cluster.nodes["node-b"]
    b.store.set(b"rogue", b"x")
    cluster.faults.block("node-b", "node-a", {"MerkleBegin"})
    assert await b._sync_from(_primary_address(cluster))
    assert [r["method"] for r in b.repairs[-2:]] == ["merkle", "full_snapshot"]
    assert not b.repairs[-2]["ok"] and b.repairs[-1]["ok"]
    assert b.store.get(b"rogue") is None


# ── MERKLE / REPAIR / DEBUG commands and the gateway ─────────────────


class DebugCluster(MemberCluster):
    def config(self, node_id: str):
        config = super().config(node_id)
        config.enable_debug_commands = True
        return config


async def test_debug_commands_are_refused_without_the_flag(mcluster) -> None:
    cluster = await mcluster(persistent=False)
    reply = await cluster.command("node-b", "DEBUG", "CORRUPT", "k", "v")
    assert reply.startswith(b"-ERR DEBUG commands are disabled")
    assert (await cluster.command("node-b", "DEBUG", "DROP", "k")).startswith(
        b"-ERR DEBUG commands are disabled"
    )
    assert await cluster.command("node-b", "GET", "k") == b"$-1"


async def test_repair_command_fixes_corrupted_and_dropped_keys(tmp_path: Path) -> None:
    """Bully (lab mode): REPAIR repairs any replica on demand. Under the Raft log it runs
    only when a re-sync is pending (test_repair_is_refused_under_the_log_unless_pending)."""
    cluster = DebugCluster(tmp_path, election_algo="bully")
    await cluster.start(*CORE)
    try:
        await steer_election(cluster, "node-a", timeout=10)
        await _fill(cluster, 200)
        for i in range(3):
            assert await cluster.command("node-b", "DEBUG", "CORRUPT", f"key{i}", "bad") == b"+OK"
        for i in (3, 4):
            assert await cluster.command("node-b", "DEBUG", "DROP", f"key{i}") == b":1"
        root_a = json.loads(await cluster.command("node-a", "MERKLE"))["root"]
        merkle_b = json.loads(await cluster.command("node-b", "MERKLE"))
        assert merkle_b["root"] != root_a and merkle_b["buckets"] == 256

        assert (await cluster.command("node-a", "REPAIR")).startswith(b"-ERR REPAIR refused"), (
            "never on the primary"
        )
        stats = json.loads(await cluster.command("node-b", "REPAIR"))
        assert stats["ok"] and stats["method"] == "merkle"
        assert set(stats["changed_keys"]) == {f"key{i}" for i in range(5)}
        assert (
            1 <= stats["buckets_differing"] <= 5 and stats["buckets_compared"] >= stats["buckets_differing"]
        )
        assert stats["keys_transferred"] < 50 and stats["bytes_transferred"] > 0
        # With only 200 small keys the tree hashes cost more than the data itself, so no
        # size comparison here; scripts/merkle_benchmark.py measures where Merkle wins.
        assert (
            stats["full_snapshot_estimate_bytes"] > 0
            and stats["source_keys"] == 200
            and stats["duration_ms"] > 0
        )
        assert json.loads(await cluster.command("node-b", "MERKLE"))["root"] == root_a
        assert (
            json.loads(await cluster.command("node-b", "MERKLE"))["last_repair"]["trigger"]
            == "REPAIR command"
        )
        assert json.loads(await cluster.command("node-b", "VERIFY"))["ok"] is True
        assert (await cluster.staleness("node-a"))["node-b"]["status"] == "IN_SYNC"
        assert (
            await cluster.command("node-b", "GET", "key0") == b"v0"
            and await cluster.command("node-b", "GET", "key3") == b"v3"
        )

        from miniredis.gateway import serve
        from tests.test_gateway import http
        from tests.test_leader_recovery import _free_ports

        port = _free_ports(1)[0]
        server = await serve([f"127.0.0.1:{cluster.tcp[n]}" for n in CORE], "127.0.0.1", port)
        try:
            assert await cluster.command("node-c", "DEBUG", "DROP", "key7") == b":1"
            status, body = await http(port, "GET", "/merkle")
            assert status == 200 and body["roots_match"] is False
            assert {n["node_id"]: n["root"] == root_a for n in body["nodes"]} == {
                "node-a": True,
                "node-b": True,
                "node-c": False,
            }
            status, body = await http(port, "POST", "/repair/node-c")
            assert status == 200 and body["changed_keys"] == ["key7"]
            assert (await http(port, "POST", "/repair/node-a"))[0] == 409
            assert (await http(port, "POST", "/repair/nope"))[0] == 404
            assert (await http(port, "GET", "/repair/node-c"))[0] == 405
            status, body = await http(port, "GET", "/merkle")
            assert body["roots_match"] is True
            status, html = await http(port, "GET", "/")
            assert "data-repair" in html and '"/repair/"' in html
        finally:
            server.close()
            await server.wait_closed()
    finally:
        await cluster.close()


async def test_repair_is_refused_under_the_log_unless_a_resync_is_pending(tmp_path: Path) -> None:
    """B1 (P5): a re-sync replaces the follower's log, dropping entries it acknowledged
    that the leader may count; so REPAIR runs only when the leader requested a re-sync."""
    from miniredis.gateway import serve
    from miniredis.replication.log_wiring import REPAIR_NOT_PENDING
    from tests.test_gateway import http
    from tests.test_leader_recovery import _free_ports

    cluster = DebugCluster(tmp_path)
    await cluster.start(*CORE)
    try:
        await steer_election(cluster, "node-a", timeout=10)
        await _fill(cluster, 20)
        assert await cluster.command("node-b", "DEBUG", "CORRUPT", "key0", "bad") == b"+OK"
        assert (
            await cluster.command("node-b", "REPAIR") == f"-ERR REPAIR refused: {REPAIR_NOT_PENDING}".encode()
        )
        assert await cluster.command("node-b", "GET", "key0") == b"bad", "nothing was changed"
        assert (await cluster.command("node-a", "REPAIR")).startswith(b"-ERR REPAIR refused: this node is")
        port = _free_ports(1)[0]
        server = await serve([f"127.0.0.1:{cluster.tcp[n]}" for n in CORE], "127.0.0.1", port)
        try:
            status, body = await http(port, "POST", "/repair/node-b")
            assert status == 409 and REPAIR_NOT_PENDING in body["error"], body
            status, html = await http(port, "GET", "/")
            assert "Not run: " in html, "the dashboard shows the refusal, not an HTTP error"
        finally:
            server.close()
            await server.wait_closed()
    finally:
        await cluster.close()
