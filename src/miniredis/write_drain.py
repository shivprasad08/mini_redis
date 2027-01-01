"""The Raft writes a leader has appended and not answered yet (P9), so a planned stop
can wait for them before it steps down (``WritePath.drain``, ``shutdown`` step 1), and
so the leader refuses new writes once ``limit`` are in flight (admission control:
``max_writes_in_flight``, ``WritePath.refusal``)."""

from __future__ import annotations

import asyncio


class InFlight:
    def __init__(self) -> None:
        self.count = 0
        self.limit = 0  # refuse new writes at this many in flight (0: no bound)
        self._idle = asyncio.Event()
        self._idle.set()

    def full(self) -> bool:
        return 0 < self.limit <= self.count

    def add(self, change: int) -> None:
        """+1 when a write is appended, -1 once it is answered (whatever the reply)."""
        self.count += change
        if self.count:
            self._idle.clear()
        else:
            self._idle.set()

    async def wait(self, timeout_s: float) -> int:
        """Wait at most *timeout_s* for none to be in flight; returns how many still are."""
        if self.count and timeout_s > 0:
            try:
                await asyncio.wait_for(self._idle.wait(), timeout_s)
            except TimeoutError:
                pass
        return self.count
