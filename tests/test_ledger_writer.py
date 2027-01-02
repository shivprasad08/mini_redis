"""P9 (b): the ledger's writes leave the event loop for one writer thread per ledger.

* Records reach the file in append (hash-chain) order, rotations included.
* A stalled write does not stall the loop: appends go on (queued), acknowledgements wait.
* A failed write or fsync on the thread is fail-stop: nothing at or after it is
  acknowledged, the failure reaches the loop once (``call_soon_threadsafe``), later
  appends are refused, and a restart finds every acknowledged record.
* Compaction never deletes a segment the writer may still write or has not fsynced.
* A process killed mid-stream loses no acknowledged record, under every policy; a
  torn tail is moved aside and the chain verifies.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from miniredis import ledger as ledger_module
from miniredis.ledger import LedgerWriteError, WriteLedger
from tests.test_ledger_fsync import _until

SMALL = 2048  # bytes per segment: a rotation every few records


async def _open(tmp_path: Path, policy: str = "always", segment_bytes: int | None = None) -> WriteLedger:
    ledger = WriteLedger(tmp_path, policy, None if policy == "always" else 5, segment_bytes=segment_bytes)
    ledger.open()
    await ledger.start()
    return ledger


def _op(ledger: WriteLedger, value: bytes = b"v" * 40):
    return ledger.append_op(
        epoch=1, seq=ledger.last_sequence + 1, op="SET", key=b"k", value=value, entry=True, ts_ms=1
    )


class GatedWrite:
    """The writer's write, blocked until released (or failing from the *fail_at*-th call)."""

    def __init__(self, fail_at: int | None = None) -> None:
        self.gate = threading.Event()
        self.gate.set()
        self.calls = 0
        self.fail_at = fail_at
        self.threads: set[int] = set()

    def __call__(self, file, data: bytes) -> None:
        self.calls += 1
        self.threads.add(threading.get_ident())
        self.gate.wait(10)
        if self.fail_at is not None and self.calls >= self.fail_at:
            raise OSError(28, "No space left on device")
        file.write(data)
        file.flush()


async def test_records_reach_the_file_in_append_order_across_rotations(tmp_path: Path) -> None:
    ledger = await _open(tmp_path, segment_bytes=SMALL)
    appended = []
    for i in range(1, 121):
        appended.append(_op(ledger))
        if i % 7 == 0:
            appended.append(ledger.append_commit((1, ledger.last_sequence)))
        if i % 11 == 0:
            appended.append(
                ledger.append_txn(
                    phase="PREPARE", txid=f"t{i}", coordinator="n1", txepoch=1, participants=["n1"]
                )
            )
        if i % 13 == 0:
            await asyncio.sleep(0)  # let the writer take a batch now and then
    await ledger.settle()
    assert len(ledger.segments) > 5, "rotations happened while records were queued"
    assert ledger.verify().ok
    await ledger.close()
    reopened = WriteLedger(tmp_path, segment_bytes=SMALL)
    replayed = reopened.open()
    assert [r.hash for r in replayed] == [r.hash for r in appended if r is not None], "append order"
    await reopened.close()


async def test_a_stalled_write_does_not_stall_the_loop_and_appends_queue_behind_it(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    write = GatedWrite()
    ledger.group_commit.write = write
    write.gate.clear()
    first = _op(ledger)
    await _until(lambda: write.calls == 1)  # the writer is stuck in its first write
    started = time.perf_counter()
    records = [_op(ledger) for _ in range(200)]
    await asyncio.sleep(0.05)
    assert time.perf_counter() - started < 0.5, "appends do not wait for the disk"
    waits = [asyncio.ensure_future(ledger.wait_durable(r)) for r in [first, *records]]
    await asyncio.sleep(0.05)
    assert not any(w.done() for w in waits), "nothing acknowledged before it is written"
    assert ledger.group_commit.max_queue >= 200
    write.gate.set()
    await asyncio.wait_for(asyncio.gather(*waits), 5)
    assert threading.get_ident() not in write.threads, "written on the writer thread"
    assert write.calls <= 3, "the queue was written in one call per batch"
    await ledger.close()


@pytest.mark.parametrize("step", ["write", "fsync"])
async def test_a_failed_write_or_fsync_on_the_thread_is_fail_stop(
    tmp_path: Path, monkeypatch, step: str
) -> None:
    ledger = await _open(tmp_path)
    failures: list[str] = []
    ledger.set_failure_listener(failures.append)
    acknowledged = [_op(ledger) for _ in range(5)]
    await ledger.wait_durable(acknowledged[-1])
    if step == "write":
        write = GatedWrite(fail_at=1)
        write.gate.clear()
        ledger.group_commit.write = write
    else:
        gate = threading.Event()

        def broken(fd: int) -> None:
            gate.wait(10)
            raise OSError(5, "I/O error")

        monkeypatch.setattr(ledger_module.os, "fsync", broken)
    lost = [_op(ledger) for _ in range(5)]
    waits = [asyncio.ensure_future(ledger.wait_durable(r)) for r in lost]
    await asyncio.sleep(0.05)
    assert not any(w.done() for w in waits)
    released = time.perf_counter()
    (write.gate if step == "write" else gate).set()
    results = await asyncio.wait_for(asyncio.gather(*waits, return_exceptions=True), 5)
    assert time.perf_counter() - released < 1.0, "the loop hears of the failure promptly"
    assert all(isinstance(r, LedgerWriteError) and f"{step} failed" in str(r) for r in results), results
    assert failures == [ledger.failed] and len(failures) == 1, "reported once"
    with pytest.raises(LedgerWriteError, match="earlier failure"):
        _op(ledger)
    monkeypatch.undo()
    await ledger.close()
    reopened = WriteLedger(tmp_path)
    hashes = [r.hash for r in reopened.open()]
    assert hashes[: len(acknowledged)] == [r.hash for r in acknowledged], "every acknowledged record"
    if step == "write":
        assert len(hashes) == len(acknowledged), "nothing at or after the failed write"
    await reopened.close()


async def test_compaction_never_deletes_a_segment_the_writer_has_not_fsynced(tmp_path: Path) -> None:
    """The writer rotates (creates the next file) before the fsync that covers the
    retired one: until that fsync returns and the file is closed, compaction keeps it."""
    ledger = await _open(tmp_path, "batch", segment_bytes=SMALL)
    write, entered, gate = GatedWrite(), threading.Event(), threading.Event()
    real = ledger.group_commit.fsync

    def gated(fd: int) -> None:
        entered.set()
        gate.wait(10)
        real(fd)

    ledger.group_commit.write, ledger.group_commit.fsync = write, gated
    write.gate.clear()
    _op(ledger)
    await _until(lambda: write.calls == 1)  # the writer is stuck in a write
    while len(ledger.segments) < 6:
        _op(ledger)  # queued behind it, rotations included
    write.gate.set()  # it writes and rotates all of them within its batch window, then fsyncs
    await _until(entered.is_set)
    assert len(list(tmp_path.glob("ledger*.jsonl"))) == 6, "the writer created every segment"
    everything = ledger.record_count + 1
    assert ledger.compact(everything) == 0, "retired segments wait for their fsync: none deleted"
    for _ in range(30):  # compaction and the writer interleave
        _op(ledger)
        assert ledger.compact(everything) == 0
        await asyncio.sleep(0)
    gate.set()
    await ledger.wait_written()
    deleted = ledger.compact(ledger.record_count + 1)
    assert deleted > 0 and len(ledger.segments) == 1, "once fsynced and closed they go"
    await ledger.settle()
    assert sorted(tmp_path.glob("ledger*.jsonl")) == [s.path for s in ledger.segments], "no file left behind"
    await ledger.close()


_KILLED_WRITER = r"""
import asyncio, sys
from miniredis.ledger import WriteLedger

async def main(directory, policy):
    ledger = WriteLedger(directory, policy, None if policy == "always" else 5, segment_bytes=4096)
    ledger.open()
    await ledger.start()
    seq = ledger.last_sequence
    while True:
        batch = []
        for _ in range(20):
            seq += 1
            batch.append(ledger.append_op(epoch=1, seq=seq, op="SET", key=b"k", value=b"v" * 60))
        for record in batch:
            await ledger.wait_durable(record)
            print(record.payload["seq"], flush=True)  # acknowledged

asyncio.run(main(sys.argv[1], sys.argv[2]))
"""


@pytest.mark.parametrize("policy", ["always", "batch", "interval"])
def test_a_process_killed_mid_stream_keeps_every_acknowledged_record(tmp_path: Path, policy: str) -> None:
    """interval acknowledges once written: it survives a process kill (not an OS crash)."""
    src = str(Path(ledger_module.__file__).resolve().parents[1])
    proc = subprocess.Popen(
        # the base interpreter: a Windows venv's python.exe is a launcher whose child
        # would outlive the kill and still hold the ledger's lock
        [getattr(sys, "_base_executable", sys.executable), "-c", _KILLED_WRITER, str(tmp_path), policy],
        stdout=subprocess.PIPE,
        text=True,
        env={**os.environ, "PYTHONPATH": src},
    )
    acknowledged = 0
    try:
        assert proc.stdout is not None
        for line in proc.stdout:
            acknowledged = int(line)
            if acknowledged >= 400:
                break
    finally:
        proc.kill()  # abrupt: no close, the writer thread mid-stream
        proc.wait(10)
    assert acknowledged >= 400, "the writer never got going"
    reopened = WriteLedger(tmp_path, segment_bytes=4096)
    records = reopened.open()
    seqs = [r.payload["seq"] for r in records]
    assert seqs == list(range(1, len(seqs) + 1)), "a contiguous chain"
    assert len(seqs) >= acknowledged, f"acknowledged {acknowledged}, found {len(seqs)}"
    assert reopened.verify().ok, "a torn tail, if any, was moved aside at open"
    asyncio.run(reopened.close())
