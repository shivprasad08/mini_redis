"""Ledger writes and fsyncs on one writer thread per ledger, off the event loop (P9 b).

The event loop builds each record (encode, hash chain, chain-state advance) and hands
its line to :meth:`GroupCommit.submit`, in append order, which is hash-chain order.
One writer thread takes everything queued, writes it with one ``write`` and one
``flush`` (group commit), then fsyncs as the policy says. It publishes the written
offset after the write and the durable offset after the fsync, each with one
``call_soon_threadsafe`` per batch. On the loop they release the waiters and call the
``ack_listeners``. Nothing else writes the file: one producer, one FIFO queue, one
consumer, so records reach the file in exact hash-chain order.

``always`` and ``batch`` acknowledge a record only once it is durable (:meth:`wait`).
``interval`` acknowledges it once it is written (it survives a process crash, not an
OS crash). ``always`` fsyncs after every batch. ``batch`` and ``interval`` first wait
their window, writing whatever arrives meanwhile. One thread does both, so a write
queued while an fsync runs waits for it: in ``interval`` mode an acknowledgement waits
behind a slow fsync too.

Segments (P7, ``ledger_segments``): offsets are logical, counted across every segment
written since the ledger opened. A rotation is queued like a record. The thread writes
everything before it, creates the new segment with its header, and appends there. The
next fsync covers the retired file to its end, then the directory (the new file's
entry), then the new file. Only then is the retired file closed and the loop told
(``on_closed``: from then on compaction may delete it). So an offset is durable only
once every byte before it, in any segment, is.

A failed write, fsync or rotation is final (fail-stop). The thread stops at once: it
never writes a later record and never publishes an offset past the failure. It posts
:meth:`fail` to the loop, which fails every waiter, refuses later appends and runs the
failure listener once (``miniredis.fail_stop`` halts the node). Records appended after
the failure and before the loop hears of it are never written and never acknowledged.

Without :meth:`start` (tools, synchronous tests) the same steps run inline, in the
caller: write and flush, then fsync when the policy waits for it. A failed inline write
raises at once.
"""

from __future__ import annotations

import asyncio
import logging
import os
import queue
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_STOP = object()  # queued by close(): write and fsync everything before it, then exit


def _fsync(fd: int) -> None:
    os.fsync(fd)  # looked up at call time, so a patched os.fsync is used


def _write(file: Any, data: bytes) -> None:
    file.write(data)
    file.flush()


@dataclass(frozen=True)
class Rotation:
    path: Path  # the new segment file, created by the writer ("xb")
    header: bytes  # its first line
    on_closed: Callable[[], None]  # on the loop, once the retired file is fsynced and closed
    dir_sync: Callable[[], None]  # makes the new file's directory entry durable


class GroupCommit:
    """The writer thread, and durability tracking, of one ledger."""

    def __init__(self, label: str, window_seconds: float, acks_wait: bool, error: type[Exception]) -> None:
        self.label = label
        self.window_seconds = window_seconds
        self.acks_wait = acks_wait
        self.fsync: Callable[[int], None] = _fsync  # tests replace them to slow down or fail
        self.write: Callable[[Any, bytes], None] = _write
        self.on_failure: Callable[[str], None] | None = None
        self.ack_listeners: list[Callable[[int], None]] = []  # on the loop, as ``acked`` advances
        self.written = 0  # end offset of the last record appended (handed to the writer)
        self.flushed = 0  # every byte before this offset is written and flushed
        self.durable = 0  # every byte before this offset has been fsynced
        self.failure: str | None = None
        self.max_queue = 0  # most records appended and not yet written (the stall tests report it)
        self._queued = 0
        self._error = error
        self.file: Any = None  # the segment appended to; the writer's once started
        self._retired: list[tuple[Any, Callable[[], None]]] = []  # (file, on_closed) awaiting their fsync
        self._dir_sync: Callable[[], None] | None = None
        self._waiters: list[tuple[int, bool, asyncio.Future[None]]] = []  # (end, durable?, future)
        self._queue: queue.SimpleQueue[Any] = queue.SimpleQueue()
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stopped: asyncio.Future[None] | None = None
        self._closing = False
        self._offset = 0  # the writer's: end offset of what it wrote
        self._synced = 0  # the durable offset when the writer started
        self._acked = 0  # the ``acked`` offset the listeners were last told

    @property
    def acked(self) -> int:
        """Records ending here or before meet the acknowledgement rule."""
        return self.durable if self.acks_wait else self.flushed

    def attach(self, file: Any, offset: int) -> None:
        """*file* is open for appending and everything up to *offset* is on disk."""
        self.file, self.written, self.flushed, self.durable, self._acked = (
            file,
            offset,
            offset,
            offset,
            offset,
        )

    # ── the loop's side ──────────────────────────────────────────────

    def submit(self, line: bytes) -> int:
        """Append *line* (one record); returns its end offset. Inline, a failed write
        raises at once; with the writer thread it fails the ledger later (fail-stop)."""
        end = self.written + len(line)
        if self._thread is None:
            self._inline(lambda: self.write(self.file, line), "write")
        self.written = end
        if self._thread is not None:
            self._queued += 1
            self.max_queue = max(self.max_queue, self._queued)
            self._queue.put(line)
        else:
            self._inline_done()
        return end

    def rotate(self, rotation: Rotation) -> None:
        """Continue in a new segment (queued behind every record appended before it)."""
        if self._thread is None:
            self._inline(lambda: self._rotate(rotation), "segment rotation")
        self.written += len(rotation.header)
        if self._thread is not None:
            self._queue.put(rotation)
        else:
            self._inline_done()

    def _inline(self, step: Callable[[], None], what: str) -> None:
        try:
            step()
        except OSError as exc:
            self.fail(f"{what} failed: {type(exc).__name__}: {exc}")
            raise self._error(self.failure) from exc

    def _inline_done(self) -> None:
        self.flushed = self.written
        if self.acks_wait:
            try:
                self._sync(lambda close: close())
            except Exception as exc:  # noqa: BLE001  # any failure leaves durability unknown
                self.fail(f"fsync failed: {type(exc).__name__}: {exc}")
                return
            self.durable = self.written
        self._release()

    def start(self) -> None:
        """Start the writer thread (on the event loop): appends from here go through it."""
        if self._thread is not None or self.file is None or self._closing or self.failure is not None:
            return
        self._loop = asyncio.get_running_loop()
        self._stopped = self._loop.create_future()
        self._offset, self._synced = self.written, self.durable
        self._thread = threading.Thread(target=self._run, name=f"ledger-writer-{self.label}", daemon=True)
        self._thread.start()

    def fail(self, reason: str) -> None:
        """The ledger can no longer make writes durable: fail every waiter, report once."""
        if self.failure is not None:
            return
        self.failure = reason
        logger.error("Ledger %s failed; refusing further writes: %s", self.label, reason)
        for _, _, future in self._waiters:
            if not future.done():
                future.set_exception(self._error(reason))
        self._waiters.clear()
        if self.on_failure is not None:
            self.on_failure(reason)

    async def wait(self, end_offset: int, durable: bool | None = None) -> None:
        """Return once the record ending at *end_offset* meets the acknowledgement rule
        (with *durable* False: once it is written, whatever the policy)."""
        durable = self.acks_wait if durable is None else durable
        if end_offset <= (self.durable if durable else self.flushed):
            return
        if self.failure is not None:
            raise self._error(self.failure)
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiters.append((end_offset, durable, future))
        await future

    def _published(self, flushed: int, durable: int, records: int) -> None:
        """On the loop: the writer wrote up to *flushed* and fsynced up to *durable*."""
        self._queued -= records
        self.flushed, self.durable = max(self.flushed, flushed), max(self.durable, durable)
        self._release()

    def _release(self) -> None:
        remaining = []
        for end, durable, future in self._waiters:
            if end <= (self.durable if durable else self.flushed):
                if not future.done():
                    future.set_result(None)
            else:
                remaining.append((end, durable, future))
        self._waiters = remaining
        acked = self.acked
        if acked > self._acked:  # once per advance (a written-only batch does not count under always/batch)
            self._acked = acked
            for listener in list(self.ack_listeners):
                listener(acked)

    async def close(self) -> None:
        """Write and fsync everything appended (a running fsync is never cut short),
        then stop the thread. The caller closes ``file`` only after this."""
        self._closing = True
        try:
            if self._thread is not None and self._stopped is not None:
                self._queue.put(_STOP)
                await asyncio.shield(self._stopped)
                await asyncio.get_running_loop().run_in_executor(None, self._thread.join)
            elif self.failure is None and self.file is not None and self.written > self.durable:
                try:  # inline interval mode: the last records' fsync
                    self._sync(lambda close: close())
                    self.durable = self.written
                except Exception as exc:  # noqa: BLE001
                    self.fail(f"fsync failed: {type(exc).__name__}: {exc}")
        finally:
            self._thread = None
            for file, on_closed in self._retired:  # after a failure: closed without their fsync
                file.close()
                on_closed()
            self._retired.clear()
            for _, _, future in self._waiters:
                if not future.done():
                    future.set_exception(self._error("ledger closed"))
            self._waiters.clear()

    # ── the writer's side (the thread, or inline) ────────────────────

    def _rotate(self, rotation: Rotation) -> None:
        new = open(rotation.path, "xb")  # noqa: SIM115  # handle intentionally outlives this scope
        try:
            self.write(new, rotation.header)
        except BaseException:
            new.close()
            raise
        self._retired.append((self.file, rotation.on_closed))
        self.file, self._dir_sync = new, rotation.dir_sync

    def _sync(self, post: Callable[[Callable[[], None]], object]) -> None:
        """fsync the retired files, the directory, then the current file; then close the
        retired files and *post* each one's ``on_closed`` (to the loop)."""
        retired, self._retired = self._retired, []
        try:
            for file, _ in retired:
                self.fsync(file.fileno())
            if self._dir_sync is not None:
                self._dir_sync()
                self._dir_sync = None
            self.fsync(self.file.fileno())
        except BaseException:
            self._retired = retired + self._retired  # close() closes them, unsynced
            raise
        for file, on_closed in retired:
            file.close()
            post(on_closed)

    def _run(self) -> None:
        loop = self._loop
        assert loop is not None and self._stopped is not None
        stopped, synced = self._stopped, self._synced
        # when the next fsync is due (the policy's window): now, if records written
        # inline before start() were not fsynced yet (interval)
        due = time.monotonic() + self.window_seconds if self._offset > synced else None
        while True:
            timeout = None if due is None else due - time.monotonic()
            items = []
            if timeout is None or timeout > 0:
                try:
                    items.append(self._queue.get(timeout=timeout))
                except queue.Empty:
                    pass
            while True:
                try:
                    items.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            stop, before, what = _STOP in items, self._offset, "write"
            try:
                records = self._write_batch(items)
                if self._offset > before:
                    loop.call_soon_threadsafe(self._published, self._offset, 0, records)
                    if due is None:
                        due = time.monotonic() + self.window_seconds
                if due is not None and (stop or time.monotonic() >= due):
                    what, target = "fsync", self._offset
                    self._sync(lambda callback: loop.call_soon_threadsafe(callback))
                    synced, due = target, None
                    loop.call_soon_threadsafe(self._published, target, target, 0)
            except Exception as exc:  # noqa: BLE001  # any failure leaves durability unknown
                reason = f"{what} failed: {type(exc).__name__}: {exc}"
                loop.call_soon_threadsafe(self.fail, reason)
                loop.call_soon_threadsafe(_resolve, stopped)
                return
            if stop:
                loop.call_soon_threadsafe(_resolve, stopped)
                return

    def _write_batch(self, items: list[Any]) -> int:
        """Write the queued records and rotations in order, one write per run of records."""
        lines: list[bytes] = []
        records = 0
        for item in items:
            if isinstance(item, bytes):
                lines.append(item)
                records += 1
            elif isinstance(item, Rotation):
                self._put(lines)
                lines = []
                self._rotate(item)
                self._offset += len(item.header)
        self._put(lines)
        return records

    def _put(self, lines: list[bytes]) -> None:
        if lines:
            data = b"".join(lines)
            self.write(self.file, data)
            self._offset += len(data)


def _resolve(future: asyncio.Future[None]) -> None:
    if not future.done():
        future.set_result(None)
