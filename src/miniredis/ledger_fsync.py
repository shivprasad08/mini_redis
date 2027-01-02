"""Ledger fsyncs on one dedicated thread, off the event loop (group commit).

The ledger writes and flushes each record on the event loop, in commit order, then
calls :meth:`GroupCommit.wrote`. A background task hands ``fsync`` to a single worker
thread. It notes the written offset before each fsync starts, so when the fsync
returns every record up to that offset is durable and the waiters for those records
are released. Records written while an fsync runs are covered by the next one, so
concurrent writes share fsyncs; one fsync per ledger runs at a time.

``always`` and ``batch`` acknowledge a record only once it is durable (:meth:`wait`);
``interval`` does not wait. ``always`` starts the next fsync at once; ``batch`` and
``interval`` first wait their window, so more records share it.

A failed write or fsync is final (fail-stop): every waiter fails, later waits fail,
and the failure listener runs once (``miniredis.fail_stop`` halts the node).

``durable_listeners`` run on the loop after each successful fsync with the new durable
offset (P9 a4: the Raft leader counts its own entries once per fsync, not per entry).

Segments (P7, ``ledger_segments``): offsets are logical, counted across every segment
written since the ledger opened. When the ledger rotates to a new segment file
(:meth:`GroupCommit.rotate`), the next fsync first fsyncs the retired file to its end,
then the directory (the new file's entry), then the new file; only then is the retired
file closed. So an offset is durable only once every byte before it, in any segment, is.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

logger = logging.getLogger(__name__)


def _fsync(fd: int) -> None:
    os.fsync(fd)  # looked up at call time, so a patched os.fsync is used


class GroupCommit:
    """Durability tracking and the fsync thread of one ledger file."""

    def __init__(self, label: str, window_seconds: float, acks_wait: bool, error: type[Exception]) -> None:
        self.label = label
        self.window_seconds = window_seconds
        self.acks_wait = acks_wait
        self.fsync: Callable[[int], None] = _fsync  # tests replace it to slow down or fail fsyncs
        self.on_failure: Callable[[str], None] | None = None
        self.durable_listeners: list[Callable[[int], None]] = []  # P9 a4: on the loop, after each fsync
        self.written = 0  # end offset of the last record written and flushed
        self.durable = 0  # every byte before this offset has been fsynced
        self.failure: str | None = None
        self._error = error
        self._fd: int | None = None
        self._retired: list[tuple[int, Callable[[], None]]] = []  # (fd, close) of rotated-out segments
        self._dir_sync: Callable[[], None] | None = None  # pending: make a new segment's entry durable
        self._dirty = asyncio.Event()
        self._closing = asyncio.Event()
        self._waiters: list[tuple[int, asyncio.Future[None]]] = []
        self._task: asyncio.Task[None] | None = None
        self._executor: ThreadPoolExecutor | None = None

    def attach(self, fd: int, offset: int) -> None:
        """The file is open and everything up to *offset* is on disk (verified at open)."""
        self._fd, self.written, self.durable = fd, offset, offset

    def rotate(self, fd: int, close_retired: Callable[[], None], dir_sync: Callable[[], None]) -> None:
        """The ledger now appends to the file *fd*; the previous one is fsynced to its end
        by the next fsync and then closed with *close_retired*, after *dir_sync*."""
        assert self._fd is not None
        self._retired.append((self._fd, close_retired))
        self._fd = fd
        self._dir_sync = dir_sync

    def _plan(self) -> tuple[list[int], Callable[[], None] | None, int]:
        """What one fsync covers, taken on the event loop: a rotation while it runs on
        the thread does not change it."""
        assert self._fd is not None
        return [fd for fd, _ in self._retired], self._dir_sync, self._fd

    def _sync_files(self, plan: tuple[list[int], Callable[[], None] | None, int]) -> None:
        """Runs on the worker thread (or inline without a loop): retired files, the
        directory, then the current file."""
        retired, dir_sync, fd = plan
        for old in retired:
            self.fsync(old)
        if dir_sync is not None:
            dir_sync()
        self.fsync(fd)

    def _close_retired(self, plan: tuple[list[int], Callable[[], None] | None, int]) -> None:
        """After a successful fsync: close the retired files it covered."""
        retired, dir_sync, _ = plan
        for fd, close in [item for item in self._retired if item[0] in retired]:
            self._retired.remove((fd, close))
            close()
        if self._dir_sync is dir_sync:
            self._dir_sync = None

    def start(self) -> None:
        if self._task is None and self._fd is not None and not self._closing.is_set():
            self._executor = ThreadPoolExecutor(1, thread_name_prefix=f"ledger-fsync-{self.label}")
            self._task = asyncio.get_running_loop().create_task(self._run())

    def wrote(self, end_offset: int) -> None:
        """A record ending at *end_offset* was written and flushed, on the event loop."""
        self.written = end_offset
        self._dirty.set()
        if self._task is not None:
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:  # no event loop (a tool, a synchronous test): fsync here
            if self.acks_wait and self.failure is None and self._fd is not None:
                try:
                    plan = self._plan()
                    self._sync_files(plan)
                    self._close_retired(plan)
                    self.durable = end_offset
                except Exception as exc:  # noqa: BLE001  # any failure leaves durability unknown
                    self.fail(f"fsync failed: {type(exc).__name__}: {exc}")
            return
        self.start()  # a ledger used without start(): its first write starts the thread

    def fail(self, reason: str) -> None:
        """The ledger can no longer make writes durable: fail every waiter, report once."""
        if self.failure is not None:
            return
        self.failure = reason
        logger.error("Ledger %s failed; refusing further writes: %s", self.label, reason)
        for _, future in self._waiters:
            if not future.done():
                future.set_exception(self._error(reason))
        self._waiters.clear()
        if self.on_failure is not None:
            self.on_failure(reason)

    async def wait(self, end_offset: int) -> None:
        """Return once the record ending at *end_offset* meets the acknowledgement rule."""
        if end_offset <= self.durable:
            return
        if self.failure is not None:
            raise self._error(self.failure)
        if not self.acks_wait:
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiters.append((end_offset, future))
        self._dirty.set()
        await future

    async def close(self) -> None:
        """Let a running fsync finish (never cancelled), fsync the rest, stop the thread."""
        self._closing.set()
        self._dirty.set()
        try:
            if self._task is not None:
                await self._task
            if self.failure is None and self._fd is not None and self.written > self.durable:
                await self._sync(self.written)
        finally:
            if self._executor is not None:
                self._executor.shutdown(wait=True)  # the caller closes the file only after this
                self._executor = None
            self._task = None
            for _, close in self._retired:  # after a failure: closed without their fsync
                close()
            self._retired.clear()
            for _, future in self._waiters:
                if not future.done():
                    future.set_exception(self._error("ledger closed"))
            self._waiters.clear()

    async def _run(self) -> None:
        while not self._closing.is_set():
            await self._dirty.wait()
            self._dirty.clear()
            if self.window_seconds and not self._closing.is_set():
                try:  # the group-commit window; closing ends it early
                    await asyncio.wait_for(self._closing.wait(), self.window_seconds)
                except TimeoutError:
                    pass
            if self.failure is None and self.written > self.durable:
                await self._sync(self.written)

    async def _sync(self, target: int) -> None:
        """fsync on the worker thread; then everything up to *target* is durable."""
        assert self._fd is not None
        plan = self._plan()
        try:
            if self._executor is None:
                self._sync_files(plan)  # closing a ledger that never started: no thread to use
            else:
                loop = asyncio.get_running_loop()
                await asyncio.shield(loop.run_in_executor(self._executor, self._sync_files, plan))
        except Exception as exc:  # noqa: BLE001  # any failure leaves durability unknown
            self.fail(f"fsync failed: {type(exc).__name__}: {exc}")
            return
        self._close_retired(plan)
        self.durable = max(self.durable, target)
        remaining = []
        for end, future in self._waiters:
            if end <= self.durable:
                if not future.done():
                    future.set_result(None)
            else:
                remaining.append((end, future))
        self._waiters = remaining
        for listener in list(self.durable_listeners):
            listener(self.durable)
