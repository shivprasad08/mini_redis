"""One timer for every commit wait of a leader (P9 a4).

``asyncio.wait_for(asyncio.shield(future), timeout)`` cost each write a timer, a
timeout context and a shielding future. ``Deadlines`` keeps the waits in a heap by
deadline with one timer armed for the earliest: when it fires, every wait whose
deadline has passed fails with ``OutcomeUnknown`` (the same text as before), in
deadline order, and the timer is armed for the next one.

The wait fails, the entry is not touched: it stays in the log and may still commit
and apply (``NodeLog`` sets a future's result only while it is not done). A waiter
that is cancelled cancels the entry's future, which nothing else reads.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
from typing import Any

from miniredis.replication.node_log import OutcomeUnknown


class Deadlines:
    def __init__(self) -> None:
        self._heap: list[tuple[float, int, asyncio.Future[Any], float]] = []
        self._order = itertools.count()  # ties keep their order; futures are never compared
        self._timer: asyncio.TimerHandle | None = None

    def __len__(self) -> int:
        return len(self._heap)

    async def wait(self, future: asyncio.Future[Any], timeout_s: float) -> Any:
        """*future*'s result; ``OutcomeUnknown`` if it is not done within *timeout_s*."""
        if not future.done():
            loop = asyncio.get_running_loop()
            due = loop.time() + timeout_s
            heapq.heappush(self._heap, (due, next(self._order), future, timeout_s))
            if self._timer is None or due < self._timer.when():
                if self._timer is not None:
                    self._timer.cancel()
                self._timer = loop.call_at(due, self._expire)
        return await future

    def _expire(self) -> None:
        assert self._timer is not None
        # The loop runs a timer up to its clock resolution early (as wait_for's): a
        # wait due by the time this timer was armed for has passed its deadline.
        loop = asyncio.get_running_loop()
        now = max(loop.time(), self._timer.when())
        self._timer = None
        heap = self._heap
        while heap and heap[0][0] <= now:
            _, _, future, timeout_s = heapq.heappop(heap)
            if not future.done():
                future.set_exception(OutcomeUnknown(f"not committed within {timeout_s:g}s"))
        if heap:
            self._timer = loop.call_at(heap[0][0], self._expire)

    def close(self) -> None:
        """Stop the timer; the waits still pending are failed by their owner (step-down)."""
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        self._heap.clear()


__all__ = ["Deadlines"]
