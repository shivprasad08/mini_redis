"""P9 a4: a leader's commit waits share one timer, and one call per fsync counts its
own entries (``replication.deadlines``, ``GroupCommit.ack_listeners``).

Before a4 each write cost a ``wait_for(shield(...))`` (a timer, a timeout context, a
shielding future) and a task awaiting its record's fsync. The replies stay the same
bytes (the goldens); these tests pin what changed underneath: a timed-out wait fails
with the same text and its entry still commits and applies; one fsync counts every
entry it covers at once, with no task per entry; an entry dropped before its fsync is
never counted; the interval policy counts an entry once written (P9 b: by the writer
thread), before its fsync.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from miniredis.cluster import WriteAdmissionGate
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.ledger import WriteLedger
from miniredis.protocol import Command
from miniredis.pubsub import PubSub
from miniredis.replication.deadlines import Deadlines
from miniredis.replication.log_replicator import LogReplicator
from miniredis.replication.node_log import NodeLog, OutcomeUnknown, Write
from miniredis.storage import Store
from tests.test_ledger_fsync import GatedFsync, _until

PEERS = ["127.0.0.1:1", "127.0.0.1:2"]


async def test_commit_waits_share_one_timer_and_fail_in_deadline_order(monkeypatch) -> None:
    loop = asyncio.get_running_loop()
    armed: list[float] = []
    call_at = loop.call_at

    def counting(when: float, callback: Any, *args: Any, **kwargs: Any) -> asyncio.TimerHandle:
        armed.append(when)
        return call_at(when, callback, *args, **kwargs)

    monkeypatch.setattr(loop, "call_at", counting)
    deadlines, failed = Deadlines(), []
    futures = [loop.create_future() for _ in range(100)]
    for index, future in enumerate(futures):
        future.add_done_callback(lambda _f, i=index: failed.append(i))
    waits = [asyncio.ensure_future(deadlines.wait(f, 0.05)) for f in futures]
    await asyncio.sleep(0)
    assert len(armed) == 1, "a hundred waits, one timer"
    early = loop.create_future()
    early.add_done_callback(lambda _f: failed.append(-1))
    waits.append(asyncio.ensure_future(deadlines.wait(early, 0.01)))
    await asyncio.sleep(0)
    assert len(armed) == 2, "an earlier deadline re-arms the one timer"
    results = await asyncio.gather(*waits, return_exceptions=True)
    assert all(isinstance(r, OutcomeUnknown) for r in results)
    assert {str(r) for r in results[:-1]} == {"not committed within 0.05s"}  # the text before a4
    assert str(results[-1]) == "not committed within 0.01s"
    assert failed == [-1, *range(100)], "failed in deadline order"
    assert len(deadlines) == 0 and deadlines._timer is None


async def test_a_wait_resolved_in_time_returns_its_result_and_its_deadline_passes_harmlessly() -> None:
    loop = asyncio.get_running_loop()
    deadlines = Deadlines()
    future = loop.create_future()
    wait = asyncio.ensure_future(deadlines.wait(future, 0.02))
    await asyncio.sleep(0)
    future.set_result(b"+OK")
    assert await wait == b"+OK"
    assert await deadlines.wait(future, 0.02) == b"+OK" and len(deadlines) == 1, "a done future: no wait"
    await asyncio.sleep(0.05)
    assert len(deadlines) == 0 and deadlines._timer is None, "its deadline passed without effect"


async def _leader(
    tmp_path: Path, peers: list[str], policy: str = "always", timeout_s: float = 5
) -> tuple[LogReplicator, GatedFsync]:
    ledger = WriteLedger(tmp_path, policy, None if policy == "always" else 5)
    ledger.open()
    await ledger.start()
    fsync = GatedFsync()
    fsync.ledger = ledger
    fsync.gate.set()
    ledger.group_commit.fsync = fsync
    node_log = NodeLog(Store(), None, ledger, "n1")
    node_log.leader_term = 1
    log = LogReplicator(
        node_log,
        peers,
        total_cluster_size=len(peers) + 1,
        write_mode="quorum",
        write_timeout_seconds=timeout_s,
        epoch=1,
        node_id="n1",
        rpc_filter=lambda rpc, target: False,  # peers: every send refused before it leaves
    )
    return log, fsync


async def _close(log: LogReplicator, fsync: GatedFsync) -> None:
    fsync.gate.set()
    await log.aclose()
    await log.node_log.ledger.close()


async def test_a_timed_out_write_still_commits_and_applies_once_durable(tmp_path: Path) -> None:
    log, fsync = await _leader(tmp_path, [])
    try:
        fsync.gate.clear()
        entry, future, _ = log.propose(Write("SET", b"k", b"v"))
        with pytest.raises(OutcomeUnknown, match=r"^not committed within 0\.05s$"):
            await log.outcome(future, 0.05)
        assert log.node_log.commit < entry.position and log.node_log.log.contains(entry.position)
        fsync.gate.set()
        await _until(lambda: log.node_log.commit >= entry.position)
        assert log.node_log.store.get(b"k") == b"v", (
            "applied; its future stays failed (unknown to the client)"
        )
    finally:
        await _close(log, fsync)


async def test_one_fsync_counts_every_entry_it_covers_with_no_task_per_entry(
    tmp_path: Path, monkeypatch
) -> None:
    log, fsync = await _leader(tmp_path, [])
    advances: list[int] = []
    listener_calls: list[int] = []
    advance = log._advance

    def counted() -> None:
        advances.append(1)
        advance()

    monkeypatch.setattr(log, "_advance", counted)
    sync = log.node_log.ledger.group_commit
    sync.ack_listeners.append(listener_calls.append)
    try:
        fsync.gate.clear()
        first, _, _ = log.propose(Write("SET", b"k0", b"v"))
        await _until(fsync.entered.is_set)  # the first fsync is running and holds the thread
        entries = [log.propose(Write("SET", f"k{i}".encode(), b"v"))[0] for i in range(1, 50)]
        assert not log._tasks, "no task per entry"
        assert len(log._unsynced) == 50
        fsync.gate.set()
        await _until(lambda: log.node_log.commit == entries[-1].position)
        assert len(listener_calls) == len(fsync.calls) <= 3, "one call per fsync"
        assert len(advances) == len(listener_calls), "the commit recomputed once per fsync"
        assert not log._unsynced
    finally:
        await _close(log, fsync)


async def test_an_entry_dropped_before_its_fsync_is_never_counted(tmp_path: Path) -> None:
    log, fsync = await _leader(tmp_path, PEERS)
    try:
        before = log._durable
        fsync.gate.clear()
        dropped, _, _ = log.propose(Write("SET", b"k", b"old"))
        assert log.drop_unsent(dropped.position)
        fsync.gate.set()
        sync = log.node_log.ledger.group_commit
        await _until(lambda: sync.durable == sync.written)
        assert log._durable == before, "the fsync covered the dropped entry's record: not counted"
        again, _, _ = log.propose(Write("SET", b"k", b"new"))
        assert again.position == dropped.position, "a new entry at the same position"
        await _until(lambda: log._durable == again.position)
    finally:
        await _close(log, fsync)


@pytest.mark.parametrize("fsync_fails", [False, True], ids=["durable", "fsync_fails"])
async def test_a_dropped_write_is_not_applied_only_once_its_truncate_record_is_durable(
    tmp_path: Path, fsync_fails: bool
) -> None:
    """A write that missed its deadline and never left the leader is dropped: its
    truncate record goes to the ledger, and "not applied" is answered only once that
    record is durable. A crash before brings the entry back, and a leader elected with
    it commits it (P9 b: the writer thread writes the record later). If the fsync fails
    the outcome is unknown."""
    log, fsync = await _leader(tmp_path, PEERS, timeout_s=0.5)
    sync = log.node_log.ledger.group_commit
    dispatcher = Dispatcher(
        log.node_log.store,
        PubSub(message_framer=pubsub_message_framer),
        replicator=log,
        write_gate=WriteAdmissionGate(),
    )
    try:
        command = Command(name="SET", args=[b"k", b"v"])
        write = asyncio.ensure_future(dispatcher.handle_command(command, None))  # type: ignore[arg-type]
        await _until(lambda: log.node_log.log.last() > (0, 0) and sync.durable == sync.written)
        position = log.node_log.log.last()
        fsync.entered.clear()
        fsync.gate.clear()  # the entry is durable; its truncate record's fsync is held
        await _until(fsync.entered.is_set, timeout=5)
        assert not log.node_log.log.contains(position), "dropped at the deadline"
        await asyncio.sleep(0.2)
        assert not write.done(), "no reply before the truncate record is durable"
        if fsync_fails:
            fsync.error = OSError(5, "I/O error")
        fsync.gate.set()
        reply = await asyncio.wait_for(write, 5)
        expected = (
            b"-ERR write outcome unknown" if fsync_fails else b"-ERR quorum not reached, write not applied"
        )
        assert reply.startswith(expected), reply
    finally:
        await _close(log, fsync)


async def test_the_interval_policy_counts_an_entry_once_written_before_its_fsync(tmp_path: Path) -> None:
    log, fsync = await _leader(tmp_path, [], policy="interval")
    try:
        fsync.gate.clear()
        entry, future, record = log.propose(Write("SET", b"k", b"v"))
        assert await log.outcome(future, 1) == b"+OK\r\n"
        sync = log.node_log.ledger.group_commit
        assert sync.flushed >= record.end_offset > sync.durable, "acknowledged once written, before its fsync"
    finally:
        await _close(log, fsync)
