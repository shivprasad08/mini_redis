"""Raft log replication end to end (P5): in-process clusters in quorum mode, where the
leader replicates through its log (AppendEntries) instead of ReplicateWrite."""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path

import pytest

from miniredis.ledger_log import NOOP, TS_VERSION
from miniredis.replication.append_service import entry_to_proto
from miniredis.replication.log_replicator import LogReplicator
from miniredis.replication.node_log import Write
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import Entry
from tests.test_durability import _gate
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    PRODUCTION_RAFT_TIMING,
    STEADY_LEADER_TIMEOUT_MS,
    _free_ports,
    _wait_until,
    cluster_factory,
    setup_write,
)
from tests.test_persistence import _cmd, _single_node, pcluster  # noqa: F401
from tests.test_raft import raft_cluster, wait_for_leader  # noqa: F401, F811


def _v2_ops(path: Path) -> list[tuple[int, int, str]]:
    lines = [json.loads(line) for line in (path / "ledger.jsonl").read_bytes().split(b"\n")[:-1]]
    # P9: a live node writes every entry with its timestamp (version 3)
    return [(r["epoch"], r["seq"], r["op"]) for r in lines if r.get("v") == TS_VERSION and r["kind"] == "op"]


async def test_writes_are_replicated_through_the_log(raft_cluster, tmp_path: Path) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    node = cluster.nodes[leader]
    assert isinstance(node.dispatcher.replicator, LogReplicator)
    term = node.election.election_epoch
    assert node.election.node_log.applied >= (term, 1), "the term's NOOP is applied before writes open"
    assert await cluster.command(leader, "SET", "k", "v") == b"+OK"
    for n in NODE_IDS:
        await _wait_until(lambda n=n: cluster.nodes[n].store.get(b"k") == b"v", 5, f"{n} has k")
        await _wait_until(
            lambda n=n: cluster.nodes[n].election.node_log.applied == node.election.node_log.applied,
            5,
            f"{n} applied the leader's log",
        )
    for n in NODE_IDS:
        ops = _v2_ops(tmp_path / n)
        assert (term, 1, NOOP) in ops and (term, 2, "SET") in ops, (n, ops)
        await cluster.nodes[n].ledger.settle()
        assert cluster.nodes[n].ledger.verify().ok


async def test_a_write_never_sent_is_answered_not_applied_and_never_applied(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    followers = [n for n in NODE_IDS if n != leader]
    for f in followers:
        cluster.faults.block(leader, f, {"AppendEntries"})
    reply = await cluster.command(leader, "SET", "lost", "x")
    assert reply == b"-ERR quorum not reached, write not applied"
    for f in followers:
        cluster.faults.unblock(leader, f, {"AppendEntries"})
    assert await cluster.command(leader, "SET", "after", "y") == b"+OK"
    for n in NODE_IDS:
        await _wait_until(lambda n=n: cluster.nodes[n].store.get(b"after") == b"y", 5, f"{n} has after")
        assert cluster.nodes[n].store.get(b"lost") is None


async def test_a_never_sent_write_is_not_applied_when_the_loop_stalls_at_its_deadline(
    raft_cluster,  # noqa: F811
    monkeypatch,
) -> None:
    """Regression (CI run 52585922896, macOS and Windows, Python 3.12): the event loop
    stalls across the write's 2 s deadline, so the deadline and a sender's retry fall due
    in the same loop iteration. The retry's request is then queued in the link, not yet
    refused, when the write decides; on Python 3.12+ (``wait_for`` on ``asyncio.timeout``)
    the decision runs first and counted it as sent: "outcome unknown". A request still
    queued is withdrawn (never sent), so the write is "not applied"."""
    proposed: list[float] = []
    propose = LogReplicator.propose

    def timed(self, *args, **kwargs):
        proposed.append(time.monotonic())
        return propose(self, *args, **kwargs)

    monkeypatch.setattr(LogReplicator, "propose", timed)
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    followers = [n for n in NODE_IDS if n != leader]
    for f in followers:
        cluster.faults.block(leader, f, {"AppendEntries"})
    proposed.clear()
    write = asyncio.ensure_future(cluster.command(leader, "SET", "lost", "x"))
    while not proposed:
        await asyncio.sleep(0.001)
    stall_at = proposed[0] + 1.95 - time.monotonic()  # 50 ms before the deadline, for 250 ms
    asyncio.get_running_loop().call_later(stall_at, time.sleep, 0.25)
    assert await write == b"-ERR quorum not reached, write not applied"
    for f in followers:
        cluster.faults.unblock(leader, f, {"AppendEntries"})
    assert await cluster.command(leader, "SET", "after", "y") == b"+OK"
    for n in NODE_IDS:
        await _wait_until(lambda n=n: cluster.nodes[n].store.get(b"after") == b"y", 5, f"{n} has after")
        assert cluster.nodes[n].store.get(b"lost") is None


async def test_a_write_that_may_have_been_sent_is_answered_outcome_unknown(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    for f in [n for n in NODE_IDS if n != leader]:
        await cluster.stop(f)
    reply = await cluster.command(leader, "SET", "k", "v")
    assert reply.startswith(b"-ERR write outcome unknown"), reply


async def test_a_restarted_follower_keeps_its_log_and_catches_up(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    follower = next(n for n in NODE_IDS if n != leader)
    assert await setup_write(cluster, leader, "SET", "a", "1") == b"+OK"
    await _wait_until(lambda: cluster.nodes[follower].store.get(b"a") == b"1", 5, "follower has a")
    await cluster.stop(follower)
    other = next(n for n in NODE_IDS if n not in (leader, follower))
    assert await setup_write(cluster, leader, "SET", "b", "2", followers=[other]) == b"+OK"  # leader + other
    await cluster.start(follower)
    await _wait_until(lambda: cluster.nodes[follower].store.get(b"b") == b"2", 10, "follower catches up")
    assert cluster.nodes[follower].store.get(b"a") == b"1"


@pytest.mark.parametrize("write_mode", ["quorum", "async"])
async def test_a_restart_keeps_the_uncommitted_tail_in_the_log(tmp_path: Path, write_mode: str) -> None:
    """A crash after an entry is durable but before its commit record: the restarted
    node keeps the entry in its log (it votes with it, and may have acknowledged it)
    and the next term's NOOP commits it."""
    port, grpc_port = _free_ports(2)
    node = await _single_node(tmp_path, port, grpc_port, write_mode=write_mode)
    try:
        assert await _cmd(port, "SET", "k", "v") == b"+OK"
        position = node.election.node_log.last()
    finally:
        await node.stop()
    path = tmp_path / "solo" / "ledger.jsonl"
    lines = path.read_bytes().splitlines(keepends=True)
    entry = next(i for i, line in enumerate(lines) if json.loads(line).get("op") == "SET")
    path.write_bytes(b"".join(lines[: entry + 1]))  # its commit record never reached the disk

    port, grpc_port = _free_ports(2)
    node = await _single_node(tmp_path, port, grpc_port, write_mode=write_mode)
    try:
        assert node.election.node_log.commit > position, "a new term's NOOP committed it"
        assert await _cmd(port, "GET", "k") == b"v"
    finally:
        await node.stop()


async def test_async_mode_answers_at_append_and_followers_apply_at_commit(raft_cluster) -> None:  # noqa: F811
    """Async mode on the log (option A): the leader applies and answers once its own copy
    is durable, without a quorum; followers apply the entry when it commits."""
    cluster = raft_cluster(write_mode="async")
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    log = cluster.nodes[leader].election.node_log
    followers = [n for n in NODE_IDS if n != leader]
    for f in followers:
        cluster.faults.block(leader, f, {"AppendEntries"})
    assert await cluster.command(leader, "SET", "k", "v") == b"+OK", "no quorum needed"
    assert cluster.nodes[leader].store.get(b"k") == b"v"
    assert log.ahead == log.last() > log.commit, "applied ahead of the commit"
    assert all(cluster.nodes[f].store.get(b"k") is None for f in followers)
    for f in followers:
        cluster.faults.unblock(leader, f, {"AppendEntries"})
    for f in followers:
        await _wait_until(lambda f=f: cluster.nodes[f].store.get(b"k") == b"v", 5, f"{f} applied it")
    await _wait_until(lambda: log.commit == log.last(), 5, "committed")


async def test_a_follower_refusing_entries_until_it_has_a_snapshot_causes_no_step_down(raft_cluster) -> None:  # noqa: F811
    """B1: a follower that needs a snapshot (P7: its store holds entries its log lost)
    refuses AppendEntries until the leader's InstallSnapshot replaced its state. Refusals
    are not term changes: the leader keeps its lease and term, no node campaigns, and
    writes still commit with the other follower."""
    cluster = raft_cluster(write_mode="quorum", raft_timing=PRODUCTION_RAFT_TIMING)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    lead = cluster.nodes[leader]
    follower, other = (n for n in NODE_IDS if n != leader)
    term = lead.election.election_epoch
    cluster.faults.block(leader, follower, {"InstallSnapshot"})  # the snapshot cannot arrive
    cluster.nodes[follower].election.node_log.needs_snapshot = True
    before = cluster.nodes[follower].store.get(b"k")
    for i in range(15):  # 3 s: past the 1 s lease and the 1.5 s election timeout
        assert await cluster.command(leader, "SET", "k", str(i)) == b"+OK"
        await asyncio.sleep(0.2)
    assert cluster.nodes[follower].store.get(b"k") == before, "the follower applied nothing"
    assert cluster.nodes[follower].election.node_log.needs_snapshot
    assert cluster.primaries() == [leader]
    assert {cluster.nodes[n].election.election_epoch for n in NODE_IDS} == {term}, "no new election"
    assert cluster.nodes[other].store.get(b"k") == b"14"
    cluster.faults.heal()
    await _wait_until(
        lambda: cluster.nodes[follower].store.get(b"k") == b"14", 10, "installed, then caught up"
    )
    assert not cluster.nodes[follower].election.node_log.needs_snapshot
    assert lead.dispatcher.replicator.snapshots_sent >= 1, "through InstallSnapshot"
    assert lead.election.election_epoch == term


async def test_a_leader_that_steps_down_with_an_entry_in_flight_answers_outcome_unknown(
    pcluster,  # noqa: F811
) -> None:
    """Item (p) stress, seed 1 (P5): the leader's lease expired while its AppendEntries
    carrying a write was in flight. Cancelling the send made it forget the entry had
    left, so it dropped it and answered "not applied"; the followers held it and the
    next leader committed it. Here the followers hold the entry (their fsync, and so
    their reply, is held back) when node-a steps down: the reply is exactly "outcome
    unknown", node-a keeps the entry, and every node ends with the write."""
    cluster = await pcluster(write_mode="quorum")
    assert await setup_write(cluster, "node-a", "SET", "k", "old") == b"+OK"
    followers = ("node-b", "node-c")
    leader = cluster.nodes["node-a"]
    before = leader.election.node_log.last()
    for f in followers:
        # Caught up first: the heartbeat that brings the commit appends a commit record,
        # and a gate that catches that record's fsync (on the writer thread, P9 b) holds
        # the follower's replies before it ever sees the new entry.
        node, commit = cluster.nodes[f], cluster.nodes[f].ledger._commit
        await _wait_until(
            lambda n=node, c=commit: n.election.node_log.commit == before and c.durable == c.written,
            5,
            f"{f} committed and fsynced everything so far",
        )
    gates = {f: _gate(cluster.nodes[f]) for f in followers}
    write = asyncio.ensure_future(cluster.command("node-a", "SET", "k", "new", timeout=10))

    def held() -> bool:
        # Each follower appended the new entry, and its fsync (so its reply) is held.
        last = leader.election.node_log.last()
        return last != before and all(
            g.entered.is_set() and cluster.nodes[f].election.node_log.last() == last for f, g in gates.items()
        )

    await _wait_until(held, 5, "both followers hold it")
    position = leader.election.node_log.last()
    await leader.election.step_down("test: the lease expired with a request in flight")
    try:
        assert await asyncio.wait_for(write, 5) == b"-ERR write outcome unknown (the leader stepped down)"
        assert leader.election.node_log.log.contains(position), "node-a did not drop it"
    finally:
        for g in gates.values():
            g.gate.set()
    for n in NODE_IDS:
        await _wait_until(lambda n=n: cluster.nodes[n].store.get(b"k") == b"new", 15, f"{n} has the write")


@pytest.mark.parametrize("who", ["follower", "deposed_leader"])
async def test_a_truncate_outside_append_entries_halts_the_node(pcluster, who: str) -> None:  # noqa: F811
    """The truncate invariant (P5): outside a leader's AppendEntries, only the leader of
    an entry's term may drop it. Anything else is refused and halts the node (fail-stop)."""
    cluster = await pcluster(write_mode="quorum")
    assert await setup_write(cluster, "node-a", "SET", "k", "v") == b"+OK"
    name = "node-b" if who == "follower" else "node-a"
    node = cluster.nodes[name]
    if who == "deposed_leader":
        await node.election.step_down("test")
    log = node.election.node_log
    position = log.last()
    records = node.ledger.record_count
    assert log.drop_unsent(position) == []
    assert log.last() == position and node.ledger.record_count == records, "nothing was truncated"
    reply = await cluster.command(name, "GET", "k")
    assert reply.startswith(b"-ERR node halted: log safety check failed (truncate at"), reply


async def test_an_append_entries_conflict_below_the_commit_halts_the_follower(pcluster) -> None:  # noqa: F811
    """A leader's AppendEntries that would truncate a committed entry means divergent
    committed histories: the follower refuses it, truncates nothing and halts (fail-stop)."""
    cluster = await pcluster(write_mode="quorum")
    assert await setup_write(cluster, "node-a", "SET", "k", "v") == b"+OK"
    follower = cluster.nodes["node-b"]
    log = follower.election.node_log
    await _wait_until(lambda: log.commit == log.last() and log.applied == log.last(), 5, "node-b committed")
    committed, entries, records = log.commit, list(log.log.entries), follower.ledger.record_count
    term = follower.election.election_epoch
    request = replication_pb2.AppendEntriesRequest(
        term=term,
        leader_id="node-a",
        prev_term=log.log.before(committed)[0],
        prev_seq=log.log.before(committed)[1],
        entries=[entry_to_proto(Entry(term + 1, 1, Write(NOOP)))],  # replaces the committed entry
        commit_term=committed[0],
        commit_seq=committed[1],
    )
    reply = await follower.replica_servicer.AppendEntries(request, None)
    assert not reply.success
    assert log.commit == committed and list(log.log.entries) == entries, "nothing truncated"
    assert follower.ledger.record_count == records
    halted = await cluster.command("node-b", "GET", "k")
    assert halted.startswith(b"-ERR node halted: log safety check failed (AppendEntries conflict"), halted


# ── a node never acknowledges or acts on what it has not written (CI run 52530142990) ──


def _append(follower, prev, entries, commit) -> replication_pb2.AppendEntriesRequest:
    return replication_pb2.AppendEntriesRequest(
        term=follower.election.election_epoch,
        leader_id="node-a",
        prev_term=prev[0],
        prev_seq=prev[1],
        entries=[entry_to_proto(e) for e in entries],
        commit_term=commit[0],
        commit_seq=commit[1],
    )


# The tests that only need one committed write before they talk to a follower directly
# run with STEADY_LEADER_TIMEOUT_MS (CI run 52604547982, windows py3.11).


async def _committed_follower(cluster, node_id: str = "node-b"):
    assert cluster.raft_election_timeout_ms == STEADY_LEADER_TIMEOUT_MS
    assert await setup_write(cluster, "node-a", "SET", "before", "1") == b"+OK"
    follower = cluster.nodes[node_id]
    log = follower.election.node_log
    await _wait_until(
        lambda: log.commit == log.last() and log.applied == log.last(), 5, f"{node_id} committed"
    )
    cluster.faults.block("node-a", node_id, {"AppendEntries"})  # only this test's requests reach it
    return follower, log


async def test_a_halted_follower_refuses_append_entries_it_could_not_persist(pcluster) -> None:  # noqa: F811
    """A follower whose ledger failed refuses every AppendEntries before touching its
    log. Before, it took the entries into memory, failed to persist them, and then
    answered a request without entries (prev = those entries) with success: the leader
    recorded entries the node never wrote as replicated, its sender went idle, and the
    restarted node (log back at its disk) was never sent them (CI run 52530142990)."""
    cluster = await pcluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    follower, log = await _committed_follower(cluster)
    follower.ledger._commit.fail("fsync failed: injected")  # halts node-b
    last, commit = log.last(), log.commit
    entry = Entry(last[0], last[1] + 1, Write("SET", b"x", b"1"))
    first = await follower.replica_servicer.AppendEntries(_append(follower, last, [entry], commit), None)
    assert not first.success
    assert log.last() == last and log.commit == commit, "nothing it could not write is in its log"
    empty = await follower.replica_servicer.AppendEntries(_append(follower, entry.position, [], commit), None)
    assert not empty.success, "never acknowledges an entry it does not hold durably"
    again = await follower.replica_servicer.AppendEntries(_append(follower, last, [], commit), None)
    assert not again.success, "a halted node behaves as crashed: it refuses even a matching request"


async def test_a_failed_write_of_new_entries_is_refused_and_halts_the_follower(pcluster) -> None:  # noqa: F811
    """The entries (and any truncation) go to the ledger before the log changes. With the
    writer thread (P9 b) the write fails after the append returned: the node halts before
    its durability wait returns, so the reply is a refusal, and the same entries sent
    again (now matched in memory) are refused too: never acknowledged. Inline (no writer
    thread) a failed write still leaves memory unchanged (``test_node_log``)."""
    cluster = await pcluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    follower, log = await _committed_follower(cluster)
    last = log.last()

    def failing(_file, _data: bytes) -> None:
        raise OSError(28, "No space left on device")

    follower.ledger.group_commit.write = failing
    entry = Entry(last[0], last[1] + 1, Write("SET", b"x", b"1"))
    request = _append(follower, last, [entry], last)
    reply = await follower.replica_servicer.AppendEntries(request, None)
    assert not reply.success
    assert follower.dispatcher.halted is not None, "halted before the reply"
    again = await follower.replica_servicer.AppendEntries(_append(follower, entry.position, [], last), None)
    assert not again.success, "a request matching the unwritten entry in memory is refused"
    halted = await cluster.command("node-b", "GET", "before")
    assert halted.startswith(b"-ERR node halted: ledger failed (write failed: OSError"), halted


async def test_a_follower_acknowledges_entries_it_only_matched_once_they_are_durable(pcluster) -> None:  # noqa: F811
    """A resent request carries entries the follower already holds in memory: nothing new
    is written, but the earlier write of those entries may not be durable yet. The
    success waits for it (P9 b: the entries may not even be written yet)."""
    cluster = await pcluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    follower, log = await _committed_follower(cluster)
    last = log.last()
    fsync = _gate(follower)
    entry = Entry(last[0], last[1] + 1, Write("SET", b"x", b"1"))
    first = asyncio.ensure_future(
        follower.replica_servicer.AppendEntries(_append(follower, last, [entry], last), None)
    )
    await _wait_until(fsync.entered.is_set, 5, "the entry's fsync started")
    resent = asyncio.ensure_future(
        follower.replica_servicer.AppendEntries(_append(follower, last, [entry], last), None)
    )
    await asyncio.sleep(0.2)
    assert log.last() == entry.position and not resent.done(), "no success before the entry is durable"
    fsync.gate.set()
    assert (await asyncio.wait_for(first, 5)).success and (await asyncio.wait_for(resent, 5)).success


async def _durable_entry(follower, log):
    """A committed follower takes one more entry X from a direct request; returns X once
    everything the follower wrote is durable."""
    last = log.last()
    entry = Entry(last[0], last[1] + 1, Write("SET", b"x", b"1"))
    request = _append(follower, last, [entry], last)
    assert (await asyncio.wait_for(follower.replica_servicer.AppendEntries(request, None), 5)).success
    commit = follower.ledger._commit
    await _wait_until(lambda: commit.durable == commit.written, 5, "the follower's records durable")
    return entry


async def test_a_commit_only_request_is_answered_before_the_commit_marker_is_durable(pcluster) -> None:  # noqa: F811
    """The success waits for the records that changed the log (entries, truncations), not
    for a commit marker: a heartbeat that only moves the commit is answered while the
    marker's fsync is still running. Before, a reply waited for everything written, and
    a slow marker fsync held back the replies the leader needs to send new entries."""
    cluster = await pcluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    follower, log = await _committed_follower(cluster)
    entry = await _durable_entry(follower, log)
    fsync = _gate(follower)
    request = _append(follower, entry.position, [], entry.position)
    commit_only = asyncio.ensure_future(follower.replica_servicer.AppendEntries(request, None))
    await _wait_until(fsync.entered.is_set, 5, "the commit marker's fsync started")
    done, _ = await asyncio.wait({commit_only}, timeout=2)
    assert done, "the commit-only request waited for the commit marker's fsync"
    reply = commit_only.result()
    assert reply.success and (reply.match_term, reply.match_seq) == entry.position
    assert log.commit == entry.position and not fsync.gate.is_set()
    fsync.gate.set()


async def test_a_follower_acknowledges_only_once_its_last_truncation_is_durable(pcluster) -> None:  # noqa: F811
    """A truncate record changes the log as an entry does: a success sent before it is
    durable, then a crash, and the dropped entries are back in the log. The success waits
    for the last record that changed the log, a truncation included. (A truncation by
    AppendEntries is always followed by the entry it makes room for; a truncation is the
    last such record after a node drops entries it never sent, done here by hand.)"""
    cluster = await pcluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    follower, log = await _committed_follower(cluster)
    entry = await _durable_entry(follower, log)
    last = log.log.before(entry.position)
    fsync = _gate(follower)
    follower.ledger.append_truncate(last)  # as NodeLog.drop_unsent does
    assert [e.position for e in log.log.truncate_after(last)] == [entry.position]
    await _wait_until(fsync.entered.is_set, 5, "the truncate record's fsync started")
    request = _append(follower, last, [], last)
    matched = asyncio.ensure_future(follower.replica_servicer.AppendEntries(request, None))
    await asyncio.sleep(0.2)
    assert not matched.done(), "a success before the truncate record is durable"
    fsync.gate.set()
    reply = await asyncio.wait_for(matched, 5)
    assert reply.success and (reply.match_term, reply.match_seq) == last


async def test_a_halted_follower_catches_up_after_a_restart_without_a_new_write(pcluster) -> None:  # noqa: F811
    """The never_sent rejoin stall: node-c halts, the leader commits a write with node-b,
    node-c restarts from its disk and must catch up from the leader's retries alone."""
    cluster = await pcluster(write_mode="quorum")
    assert await setup_write(cluster, "node-a", "SET", "before", "1") == b"+OK"
    node_c = cluster.nodes["node-c"]
    log_c = node_c.election.node_log
    await _wait_until(lambda: log_c.applied == log_c.last(), 5, "node-c applied before")
    node_c.ledger._commit.fail("fsync failed: injected")  # node-c halts
    assert await setup_write(cluster, "node-a", "SET", "x", "1", followers=["node-b"]) == b"+OK"
    await asyncio.sleep(0.5)  # the leader's sender has had its exchanges with halted node-c
    await cluster.stop("node-c")
    await cluster.start("node-c")
    await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 10, "restarted node-c catches up")
    assert cluster.nodes["node-c"].store.get(b"x") == b"1"


async def test_a_cluster_with_one_halted_node_elects_and_commits_with_the_other_two(pcluster) -> None:  # noqa: F811
    cluster = await pcluster(write_mode="quorum")
    assert await setup_write(cluster, "node-a", "SET", "before", "1") == b"+OK"
    cluster.nodes["node-c"].ledger._commit.fail("fsync failed: injected")  # node-c halts
    node_a = cluster.nodes["node-a"]
    term = node_a.election.election_epoch
    node_a.election.observe_higher_epoch(term + 1)  # node-a steps down: a new election, node-c refusing votes
    await _wait_until(
        lambda: (
            [n for n in cluster.primaries() if n != "node-c"]
            and cluster.nodes["node-c"].election.role != "primary"
        ),
        15,
        "node-a or node-b elected",
    )
    leader = cluster.primaries()[0]
    assert leader in ("node-a", "node-b") and cluster.nodes[leader].election.election_epoch > term
    assert (
        await setup_write(
            cluster, leader, "SET", "after", "2", followers=[n for n in ("node-a", "node-b") if n != leader]
        )
        == b"+OK"
    )
