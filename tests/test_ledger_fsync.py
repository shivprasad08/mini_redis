"""The ledger's writes and fsyncs run on one writer thread, off the event loop (item (k),
P9 b).

Writes keep their order on disk (queued by the loop in commit order, written in order);
a record is acknowledged only once an fsync that covers it has returned; one fsync
covers every record written before it started; a failed fsync fails every waiter and
the ledger; ``close`` never closes the file under a running fsync.
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from pathlib import Path

import pytest

from miniredis import ledger as ledger_module
from miniredis.ledger import LedgerWriteError, WriteLedger


class GatedFsync:
    """An fsync that blocks its thread until released (or fails when told to)."""

    def __init__(self) -> None:
        self.gate = threading.Event()
        self.entered = threading.Event()
        self.calls: list[tuple[int, int]] = []  # (written offset when it started, thread id)
        self.error: OSError | None = None
        self.ledger: WriteLedger | None = None

    def __call__(self, fd: int) -> None:
        assert self.ledger is not None
        self.calls.append((self.ledger._commit.written, threading.get_ident()))
        self.entered.set()
        self.gate.wait(10)
        if self.error is not None:
            raise self.error
        ledger_module.os.fsync(fd)


async def _open(tmp_path: Path, policy: str = "always") -> tuple[WriteLedger, GatedFsync]:
    ledger = WriteLedger(tmp_path, policy, None if policy == "always" else 5)
    ledger.open()
    await ledger.start()
    fsync = GatedFsync()
    fsync.ledger = ledger
    ledger._commit.fsync = fsync
    return ledger, fsync


async def _until(predicate, timeout: float = 5) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "condition not reached"
        await asyncio.sleep(0.005)


async def test_the_event_loop_keeps_running_while_an_fsync_blocks(tmp_path: Path) -> None:
    ledger, fsync = await _open(tmp_path)
    record = ledger.append_op(epoch=1, seq=1, op="SET", key=b"k", value=b"v")
    ack = asyncio.ensure_future(ledger.wait_durable(record))
    await _until(fsync.entered.is_set)
    started = time.perf_counter()
    for _ in range(20):  # 20 loop turns while the fsync is blocked
        await asyncio.sleep(0.005)
    assert time.perf_counter() - started < 1, "the loop ran while the fsync was blocked"
    assert fsync.calls[0][1] != threading.get_ident(), "the fsync ran off the event-loop thread"
    assert not ack.done(), "no acknowledgement before the fsync returns"
    fsync.gate.set()
    await asyncio.wait_for(ack, 5)
    await ledger.close()


async def test_records_keep_their_order_and_one_fsync_covers_all_earlier_ones(tmp_path: Path) -> None:
    ledger, fsync = await _open(tmp_path)
    first = ledger.append_op(epoch=1, seq=1, op="SET", key=b"a", value=b"1")
    first_ack = asyncio.ensure_future(ledger.wait_durable(first))
    await _until(fsync.entered.is_set)  # fsync 1 covers record 1 only
    later = [ledger.append_op(epoch=1, seq=i, op="SET", key=b"a", value=str(i).encode()) for i in range(2, 7)]
    later_acks = [asyncio.ensure_future(ledger.wait_durable(r)) for r in later]
    await asyncio.sleep(0.02)
    assert not first_ack.done() and not any(a.done() for a in later_acks)
    fsync.gate.set()
    await asyncio.wait_for(asyncio.gather(first_ack, *later_acks), 5)
    assert [start for start, _ in fsync.calls] == [first.end_offset, later[-1].end_offset], (
        "two fsyncs: the second covers the five records written while the first ran"
    )
    seqs = [json.loads(line)["seq"] for line in (tmp_path / "ledger.jsonl").read_bytes().splitlines()]
    assert seqs == [1, 2, 3, 4, 5, 6], "on disk in commit order"
    await ledger.close()


async def test_a_record_is_not_durable_until_an_fsync_that_started_after_it_returns(tmp_path: Path) -> None:
    ledger, fsync = await _open(tmp_path)
    one = ledger.append_op(epoch=1, seq=1, op="SET", key=b"a", value=b"1")
    await _until(fsync.entered.is_set)
    two = ledger.append_op(epoch=1, seq=2, op="SET", key=b"a", value=b"2")  # written during fsync 1
    acks = asyncio.ensure_future(ledger.wait_durable(one)), asyncio.ensure_future(ledger.wait_durable(two))
    first_gate, fsync.gate = (
        fsync.gate,
        threading.Event(),
    )  # fsync 1 waits on first_gate; fsync 2 on the new one
    fsync.entered.clear()
    first_gate.set()  # fsync 1 returns
    await asyncio.wait_for(acks[0], 5)
    await _until(fsync.entered.is_set)  # fsync 2 is running
    await asyncio.sleep(0.02)
    assert not acks[1].done(), "record 2 was written after fsync 1 started: fsync 1 does not cover it"
    fsync.gate.set()
    await asyncio.wait_for(acks[1], 5)
    await ledger.close()


@pytest.mark.parametrize("policy", ["always", "batch"])
async def test_a_failed_fsync_fails_every_waiter_and_the_ledger(tmp_path: Path, policy: str) -> None:
    ledger, fsync = await _open(tmp_path, policy)
    failures: list[str] = []
    ledger.set_failure_listener(failures.append)
    fsync.error = OSError(5, "I/O error")
    records = [ledger.append_op(epoch=1, seq=i, op="SET", key=b"k", value=b"v") for i in (1, 2)]
    acks = [asyncio.ensure_future(ledger.wait_durable(r)) for r in records]
    fsync.gate.set()
    for ack in acks:
        with pytest.raises(LedgerWriteError, match="fsync failed"):
            await asyncio.wait_for(ack, 5)
    assert ledger.failed and len(failures) == 1 and "I/O error" in failures[0]
    with pytest.raises(LedgerWriteError, match="earlier failure"):
        ledger.append_op(epoch=1, seq=3, op="SET", key=b"k", value=b"v")
    with pytest.raises(LedgerWriteError):
        await ledger.wait_durable(records[0])
    await ledger.close()


async def test_a_failed_write_also_reports_the_failure_once(tmp_path: Path) -> None:
    ledger, _ = await _open(tmp_path)
    failures: list[str] = []
    ledger.set_failure_listener(failures.append)

    def broken(_file, _data: bytes) -> None:
        raise OSError(28, "No space left on device")

    ledger.group_commit.write = broken  # the writer thread's write (P9 b): it fails later, not in append
    record = ledger.append_op(epoch=1, seq=1, op="SET", key=b"k", value=b"v")
    with pytest.raises(LedgerWriteError, match="write failed: OSError: .*No space"):
        await asyncio.wait_for(ledger.wait_durable(record), 5)
    with pytest.raises(LedgerWriteError, match="earlier failure"):
        ledger.append_op(epoch=1, seq=2, op="SET", key=b"k", value=b"v")
    assert len(failures) == 1
    await ledger.close()


async def test_close_waits_for_a_running_fsync_and_leaves_no_thread(tmp_path: Path) -> None:
    ledger, fsync = await _open(tmp_path)
    record = ledger.append_op(epoch=1, seq=1, op="SET", key=b"k", value=b"v")
    await _until(fsync.entered.is_set)
    closing = asyncio.ensure_future(ledger.close())
    await asyncio.sleep(0.05)
    assert not closing.done(), "close waits for the fsync in progress"
    assert ledger.group_commit.file is not None, "the file stays open while the fsync runs"
    fsync.gate.set()
    await asyncio.wait_for(closing, 5)
    assert ledger.durable_offset >= record.end_offset
    assert not [t for t in threading.enumerate() if t.name.startswith("ledger-writer")], "thread stopped"


async def test_close_fsyncs_what_is_left(tmp_path: Path) -> None:
    ledger = WriteLedger(tmp_path, "interval", 60_000)  # the background fsync would wait a minute
    ledger.open()
    await ledger.start()
    calls: list[int] = []
    ledger._commit.fsync = lambda fd: (calls.append(fd), ledger_module.os.fsync(fd))[1]
    ledger.append_op(epoch=1, seq=1, op="SET", key=b"k", value=b"v")
    await asyncio.wait_for(ledger.close(), 5)
    assert len(calls) == 1


@pytest.mark.parametrize("policy", ["always", "batch"])
async def test_always_and_batch_acks_wait_for_the_fsync(tmp_path: Path, policy: str) -> None:
    ledger, fsync = await _open(tmp_path, policy)
    record = ledger.append_op(epoch=1, seq=1, op="SET", key=b"k", value=b"v")
    ack = asyncio.ensure_future(ledger.wait_durable(record))
    await asyncio.sleep(0.05)
    assert not ack.done()
    fsync.gate.set()
    await asyncio.wait_for(ack, 5)
    await ledger.close()
