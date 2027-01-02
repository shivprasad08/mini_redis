"""Ledger fsyncs off the event loop, in a running cluster (item (k)).

* A slow fsync no longer stalls the shared event loop, so the leader keeps its lease.
* Quorum: a client's ``+OK`` means a majority (the leader and enough replicas) has
  fsynced the write; the leader's and each replica's fsync are both waited for.
* Single node (and async mode): a read can see a write whose fsync has not finished;
  an OS crash in that window loses it (pinned here, documented in the ledger).
* Fail-stop: a failed fsync halts the node until restart; another node takes over and
  the restarted node replays only what was durable, then catches up as a replica.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from miniredis import ledger as ledger_module
from miniredis.ledger import verify_file
from tests.test_leader_recovery import (
    PRODUCTION_RAFT_TIMING,
    _free_ports,
    _wait_until,
    leader_write,
    setup_write,
)
from tests.test_ledger_fsync import GatedFsync
from tests.test_persistence import _cmd, _single_node, pcluster  # noqa: F401

HALTED = b"-ERR node halted: ledger failed"


def _gate(node) -> GatedFsync:
    fsync = GatedFsync()
    fsync.ledger = node.ledger
    node.ledger._commit.fsync = fsync
    return fsync


async def test_slow_fsyncs_do_not_stall_the_loop_or_cost_the_leader_its_lease(pcluster) -> None:  # noqa: F811
    cluster = await pcluster(write_mode="quorum", raft_timing=PRODUCTION_RAFT_TIMING)
    term = cluster.nodes["node-a"].election.election_epoch

    def slow(fd: int) -> None:
        time.sleep(0.4)  # three of these in a row would outlast the 1 s lease
        ledger_module.os.fsync(fd)

    for node in cluster.nodes.values():
        node.ledger._commit.fsync = slow
    lags: list[float] = []
    stop = asyncio.Event()

    async def monitor() -> None:
        while not stop.is_set():
            started = time.perf_counter()
            await asyncio.sleep(0.01)
            lags.append(time.perf_counter() - started - 0.01)

    watcher = asyncio.create_task(monitor())
    try:
        for i in range(3):
            assert await cluster.command("node-a", "SET", f"k{i}", "v", timeout=10) == b"+OK"
    finally:
        stop.set()
        await watcher
    assert max(lags) < 0.2, f"the event loop stalled for {max(lags):.3f} s"
    assert cluster.primaries() == ["node-a"], "the leader kept its lease"
    assert cluster.nodes["node-a"].election.election_epoch == term, "no new election"


class _SlowFile:
    """Before P9 (b): the ledger wrote on the event loop through this file object."""

    def __init__(self, real, seconds: float) -> None:
        self._real, self._seconds = real, seconds

    def write(self, data: bytes) -> int:
        time.sleep(self._seconds)
        return self._real.write(data)

    def __getattr__(self, name: str):
        return getattr(self._real, name)


def _stall(node, step: str, seconds: float) -> None:
    """Every ledger *step* ("write" or "fsync") of *node* takes *seconds* (a stalled disk).
    With the writer thread (P9 b) the write is the thread's; before it, it ran on the loop."""
    ledger, sync = node.ledger, node.ledger.group_commit
    if step == "fsync":
        real_fsync = sync.fsync

        def slow_fsync(fd: int) -> None:
            time.sleep(seconds)
            real_fsync(fd)

        sync.fsync = slow_fsync
    elif hasattr(sync, "write"):
        real_write = sync.write

        def slow_write(file, data: bytes) -> None:
            time.sleep(seconds)
            real_write(file, data)

        sync.write = slow_write
    else:  # before P9 (b)
        ledger._file = _SlowFile(ledger._file, seconds)


@pytest.mark.parametrize("step", ["write", "fsync"])
async def test_a_250ms_disk_stall_does_not_stall_the_loop_or_cost_the_leader_its_lease(
    pcluster,  # noqa: F811
    step: str,
) -> None:
    """Every write (or fsync) of every node takes 250 ms while clients keep writing. The
    writes wait; the event loops do not, so heartbeats go out and the leader keeps its
    lease and its term. Before P9 (b) the write ran on the event loop: a burst of writes
    blocked it for seconds and cost the leader its lease."""
    cluster = await pcluster(write_mode="quorum", raft_timing=PRODUCTION_RAFT_TIMING)
    term = cluster.nodes["node-a"].election.election_epoch
    for node in cluster.nodes.values():
        _stall(node, step, 0.25)
    lags: list[float] = []
    stop = asyncio.Event()

    async def monitor() -> None:
        while not stop.is_set():
            started = time.perf_counter()
            await asyncio.sleep(0.01)
            lags.append(time.perf_counter() - started - 0.01)

    watcher = asyncio.create_task(monitor())
    try:
        for round_ in range(3):
            replies = await asyncio.gather(
                *(cluster.command("node-a", "SET", f"k{round_}-{i}", "v", timeout=10) for i in range(16))
            )
            assert replies == [b"+OK"] * 16, replies
    finally:
        stop.set()
        await watcher
    depth = max(node.ledger.group_commit.__dict__.get("max_queue", 0) for node in cluster.nodes.values())
    print(f"\n{step} stall: max loop lag {max(lags) * 1000:.0f} ms, max writer queue {depth} records")
    assert max(lags) < 0.2, f"the event loop stalled for {max(lags):.3f} s"
    assert cluster.primaries() == ["node-a"], "the leader kept its lease"
    assert cluster.nodes["node-a"].election.election_epoch == term, "no new election"


async def test_a_failed_write_on_the_writer_thread_halts_the_leader_promptly(pcluster) -> None:  # noqa: F811
    """P9 (b): the write fails on the thread, after the append returned. The failure reaches
    the loop at once (``call_soon_threadsafe``): the leader halts before it acknowledges
    the write, refuses everything after, and another node takes over."""
    cluster = await pcluster(write_mode="quorum")
    assert await setup_write(cluster, "node-a", "SET", "before", "1") == b"+OK"
    leader = cluster.nodes["node-a"]

    def failing(_file, _data: bytes) -> None:
        raise OSError(28, "No space left on device")

    leader.ledger.group_commit.write = failing
    started = time.monotonic()
    reply = await cluster.command("node-a", "SET", "lost", "x", timeout=10)
    assert reply.startswith(b"-ERR") and reply != b"+OK", reply
    assert leader.dispatcher.halted is not None and time.monotonic() - started < 1.0, "halted promptly"
    assert "write failed: OSError" in leader.ledger.failed
    assert (await cluster.command("node-a", "GET", "before")).startswith(HALTED), "reads are refused"

    def other_leader() -> str | None:
        leaders = cluster.primaries()
        return leaders[0] if len(leaders) == 1 and leaders[0] != "node-a" else None

    await _wait_until(lambda: other_leader() is not None, 20, "another node takes over")


def _entry_ends(node) -> dict[tuple[int, int], int]:
    """Each log entry's end offset in *node*'s ledger, as it is written."""
    ledger, ends = node.ledger, {}
    append = ledger._append

    def recording(payload):
        record = append(payload)
        if payload["kind"] == "op":
            ends[(payload["epoch"], payload["seq"])] = record.end_offset
        return record

    ledger._append = recording
    return ends


def _acks(node) -> list[tuple[tuple[int, int], int]]:
    """Each successful AppendEntries reply *node* sends: (position matched, durable offset then)."""
    servicer, acks = node.replica_servicer, []
    reply = servicer._append_reply

    async def recording(success, match=(0, 0), hint=(0, 0)):
        if success:
            acks.append((match, node.ledger._commit.durable))
        return await reply(success, match, hint)

    servicer._append_reply = recording
    return acks


async def test_quorum_ok_means_the_leader_and_a_replica_fsynced_the_write(pcluster) -> None:  # noqa: F811
    """+OK means the entry was durable on the leader and on a replica before each counted
    it: node-b's ack for the SET left with the entry's end offset already fsynced. (Not
    "everything node-b wrote is durable": the commit marker it writes on learning the
    commit is not waited for, and it can be written before the client reads +OK: macOS
    py3.11, CI run 52569123657, durable 703 = the entry's end, written 893 = the marker.)

    The gates go in only once every node has committed the leader's log and made all it
    wrote durable: a gate installed earlier can be entered by node-c's fsync of the
    NOOP's commit marker, not by the SET (under load, 6 runs in 180)."""
    cluster = await pcluster(write_mode="quorum")
    a, b, c = (cluster.nodes[n] for n in ("node-a", "node-b", "node-c"))
    last = a.election.node_log.last()
    await _wait_until(
        lambda: all(
            n.election.node_log.commit == last and n.ledger._commit.durable == n.ledger._commit.written
            for n in (a, b, c)
        ),
        5,
        "every node committed the leader's log, everything written durable",
    )
    ends = {node.node_id: _entry_ends(node) for node in (a, b, c)}
    b_acks = _acks(b)
    replicas = {n: _gate(cluster.nodes[n]) for n in ("node-b", "node-c")}
    write = asyncio.ensure_future(cluster.command("node-a", "SET", "k", "1", timeout=10))
    await _wait_until(lambda: all(f.entered.is_set() for f in replicas.values()), 5, "replica fsyncs start")
    await asyncio.sleep(0.2)
    assert not write.done(), "no +OK while no replica has fsynced the write"
    replicas["node-b"].gate.set()
    assert await asyncio.wait_for(write, 5) == b"+OK"
    entry = max(ends["node-a"])
    assert a.ledger._commit.durable >= ends["node-a"][entry], "the leader fsynced it before its +OK"
    first_ack = next(durable for match, durable in b_acks if match >= entry)
    assert first_ack >= ends["node-b"][entry], "node-b fsynced it before its ack"
    assert c.ledger._commit.durable < ends["node-c"][entry], (
        "node-c has not: node-b and the leader are the majority"
    )
    replicas["node-c"].gate.set()

    # The leader's own fsync is waited for too, even with every replica durable.
    for name in replicas:
        cluster.nodes[name].ledger._commit.fsync = ledger_module.os.fsync
    leader = _gate(cluster.nodes["node-a"])
    write = asyncio.ensure_future(cluster.command("node-a", "SET", "k", "2", timeout=10))
    await _wait_until(leader.entered.is_set, 5, "the leader's fsync starts")
    await asyncio.sleep(0.2)
    assert not write.done(), "no +OK before the leader's own fsync returns"
    leader.gate.set()
    assert await asyncio.wait_for(write, 5) == b"+OK"


async def test_single_node_a_read_can_see_a_write_an_os_crash_would_lose(tmp_path: Path) -> None:
    """Characterization (documented): in async mode the leader applies an entry at its
    append, before it is durable, so a read may return a write whose fsync has not
    finished; an OS crash before the fsync loses it. Its writer never got +OK for it."""
    port, grpc_port = _free_ports(2)
    node = await _single_node(tmp_path, port, grpc_port, write_mode="async")
    try:
        assert await _cmd(port, "SET", "k", "old") == b"+OK"
        durable = node.ledger.durable_offset
        fsync = _gate(node)
        write = asyncio.ensure_future(_cmd(port, "SET", "k", "new"))
        await _wait_until(fsync.entered.is_set, 5, "the fsync for SET k new starts")
        assert await _cmd(port, "GET", "k") == b"new", "the read sees the write before its fsync"
        assert not write.done(), "the writer has no +OK yet"
        # What an OS crash right now leaves on disk: only the fsynced bytes.
        crashed = tmp_path / "crashed"
        (crashed / "solo").mkdir(parents=True)
        on_disk = (tmp_path / "solo" / "ledger.jsonl").read_bytes()
        (crashed / "solo" / "ledger.jsonl").write_bytes(on_disk[:durable])
        fsync.gate.set()
        assert await write == b"+OK"
    finally:
        await node.stop()
    port, grpc_port = _free_ports(2)
    after_crash = await _single_node(crashed, port, grpc_port)
    try:
        assert await _cmd(port, "GET", "k") == b"old", "the write the read saw is gone"
    finally:
        await after_crash.stop()


async def test_single_node_quorum_reads_never_see_a_write_before_its_fsync(tmp_path: Path) -> None:
    """Quorum mode (the default): an entry commits once a majority holds it durably, which on
    a single node is the leader's own fsync, so no read sees it before then."""
    port, grpc_port = _free_ports(2)
    node = await _single_node(tmp_path, port, grpc_port, write_mode="quorum")
    try:
        assert await _cmd(port, "SET", "k", "old") == b"+OK"
        fsync = _gate(node)
        write = asyncio.ensure_future(_cmd(port, "SET", "k", "new"))
        await _wait_until(fsync.entered.is_set, 5, "the fsync for SET k new starts")
        assert await _cmd(port, "GET", "k") == b"old", "not committed before its fsync"
        assert not write.done()
        fsync.gate.set()
        assert await write == b"+OK"
        assert await _cmd(port, "GET", "k") == b"new"
    finally:
        await node.stop()


@pytest.mark.parametrize("case", ["committed_first", "never_sent"])
async def test_a_failed_fsync_halts_the_leader_until_a_restart(pcluster, case: str) -> None:  # noqa: F811
    """Raft log (P5), one exact reply per case:

    * committed_first: the followers fsync and acknowledge the entry, so it commits and is
      applied, then the leader's own fsync fails: "write applied but not durable".
    * never_sent: AppendEntries cannot leave the leader, then its fsync fails and it steps
      down: "write outcome unknown". Not "not applied": the failed fsync may still have
      left the entry on the leader's disk, and a restarted node-a holding it could win an
      election and commit it, so "never applied" is not provable."""
    cluster = await pcluster(write_mode="quorum")
    assert await setup_write(cluster, "node-a", "SET", "before", "1") == b"+OK"
    leader = cluster.nodes["node-a"]
    commit = leader.ledger._commit  # the Raft log's commit record is not waited for: let it settle
    await _wait_until(lambda: commit.durable == commit.written, 5, "every record so far is fsynced")
    records, durable = leader.ledger.record_count, leader.ledger.durable_offset
    followers = ("node-b", "node-c")
    fsync = _gate(leader)
    if case == "never_sent":
        for f in followers:
            cluster.faults.block("node-a", f, {"AppendEntries"})
        fsync.error = OSError(5, "I/O error")
        fsync.gate.set()
        reply = await cluster.command("node-a", "SET", "lost", "x")
        assert reply == b"-ERR write outcome unknown (the leader stepped down)", reply
        for f in followers:
            cluster.faults.unblock("node-a", f, {"AppendEntries"})
    else:
        write = asyncio.ensure_future(cluster.command("node-a", "SET", "lost", "x", timeout=10))
        await _wait_until(fsync.entered.is_set, 5, "the leader's fsync of SET lost starts")
        position = leader.election.node_log.last()
        await _wait_until(lambda: leader.election.node_log.applied >= position, 5, "committed and applied")
        assert not write.done(), "no reply before the leader's own fsync returns"
        fsync.error = OSError(5, "I/O error")
        fsync.gate.set()
        reply = await asyncio.wait_for(write, 10)
        assert reply.startswith(b"-ERR write applied but not durable"), reply
    assert (await cluster.command("node-a", "GET", "before")).startswith(HALTED), "reads are refused"
    assert (await cluster.command("node-a", "SET", "after", "y")).startswith(HALTED), "writes are refused"
    assert leader.election.role == "replica", "the leader stepped down"

    def other_leader() -> str | None:
        leaders = cluster.primaries()
        return leaders[0] if len(leaders) == 1 and leaders[0] != "node-a" else None

    await _wait_until(lambda: other_leader() is not None, 20, "another node takes over")
    deadline = time.monotonic() + 20
    while (reply := await cluster.command(other_leader() or "node-b", "SET", "after", "y")) != b"+OK":
        assert time.monotonic() < deadline, reply
        await asyncio.sleep(0.1)
    assert (await cluster.command("node-a", "GET", "after")).startswith(HALTED), "still halted"
    assert leader.election.role == "replica" and leader.election.core.halted, "it never campaigns again"

    # Restart. The OS may have dropped the unsynced pages: keep only the durable bytes.
    path = cluster.ledger_path("node-a")
    await cluster.stop("node-a")
    path.write_bytes(path.read_bytes()[:durable])
    assert verify_file(path).records == records, "the restart replays only the durable records"
    await cluster.start("node-a")
    restarted = cluster.nodes["node-a"]
    await _wait_until(
        lambda: (lead := other_leader()) is not None and cluster.in_sync("node-a", lead),
        20,
        "node-a rejoins as a replica of the new leader",
    )
    assert restarted.election.role == "replica"
    assert [restarted.store.get(k) for k in (b"before", b"after")] == [b"1", b"y"], (
        "caught up from the leader"
    )
    expected = b"x" if case == "committed_first" else None  # committed on the followers, or never sent
    assert restarted.store.get(b"lost") == expected
    assert cluster.nodes[other_leader() or "node-b"].store.get(b"lost") == expected


async def test_concurrent_async_writes_share_the_leaders_fsyncs(pcluster) -> None:  # noqa: F811
    """Async mode on the Raft log: the commit lock covers the append and the apply only;
    each reply then waits for the leader's own fsync outside the lock, so concurrent
    writes share batched fsyncs (group commit), as before P5. P5 had kept the lock across
    that wait: N concurrent writes cost N leader fsyncs in a row (50 for 50 writes,
    against 6-7 before P5), and on a slow disk the last client waited N fsyncs.

    The property is the count: shared fsyncs stay well under one per write (2 for 20
    writes locally, on main and P7, idle or under CPU load). Wall time is not checked: it
    also measures the runner (CI run 52984025192: 0.69 s on windows with the count in
    bounds)."""
    cluster = await pcluster(write_mode="async", fsync_policy="batch")
    assert await leader_write(cluster, "node-a", "SET", "warm", "1") == b"+OK"
    fsyncs = 0

    def slow(fd: int) -> None:  # one fsync thread per ledger: the counter has one writer
        nonlocal fsyncs
        fsyncs += 1
        time.sleep(0.05)
        ledger_module.os.fsync(fd)

    cluster.nodes["node-a"].ledger._commit.fsync = slow
    writes = 20
    replies = await asyncio.gather(
        *(cluster.command("node-a", "SET", f"c{i}", str(i), timeout=30) for i in range(writes))
    )
    assert replies == [b"+OK"] * writes
    assert fsyncs <= writes // 2, (
        f"{fsyncs} leader fsyncs for {writes} concurrent writes: they no longer share fsyncs "
        f"(one each, in a row, would be {writes})"
    )
