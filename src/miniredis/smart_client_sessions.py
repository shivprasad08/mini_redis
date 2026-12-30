"""The smart client's session writes (P6): ``SESSION OPEN``, ``REQ`` and their retries.

Moved out of ``smart_client.py`` (module size); ``SmartClient`` mixes this in. See the
retry rules in ``smart_client``'s docstring. The error classes live here so both
modules share them; ``smart_client`` re-exports them.
"""

from __future__ import annotations

import asyncio
import functools
from typing import Any

from miniredis.sessions import EXPIRED, MAX_REPLIES


class SmartClientError(Exception):
    """Base class for smart-client failures."""


class ClusterUnavailableError(SmartClientError):
    """No reachable node currently accepts the request."""


class UncertainWriteError(SmartClientError):
    """A write was sent but its outcome is unknown; it was not retried."""


class CommandError(SmartClientError):
    """The server rejected the command (not a routing problem)."""


class _NotApplied(Exception):
    """Internal: definitely not applied, safe to retry elsewhere."""


class SessionWrites:
    """Session state and writes; the host class provides ``_send``, ``max_attempts``
    and ``backoff``, and calls ``_init_sessions``."""

    max_attempts: int
    backoff: float

    async def _send(self, raw: list[bytes], write: bool) -> Any:
        raise NotImplementedError

    def _init_sessions(self, sessions: bool) -> None:
        self.sessions = sessions  # False after a server refused SESSION OPEN (no Raft log)
        self.client_id: str | None = None
        self.sessions_opened = 0
        self.retried_unknown = 0  # unknown-outcome writes re-sent with their seq
        self._next_seq = 1
        # per session: seqs sent without a final reply yet (ack stays below them)
        self._inflight: dict[str, set[int]] = {}
        self._window = asyncio.Condition()  # a write waits here while the window is full
        self.peak_window = 0  # the widest window used: newest seq - oldest unanswered seq + 1
        self._opening = asyncio.Lock()

    async def _open_session(self) -> str | None:
        """The session's client id, opened if needed; None if the cluster has none."""
        async with self._opening:
            for _ in range(self.max_attempts):
                if self.client_id is not None or not self.sessions:
                    return self.client_id
                try:
                    reply = await self._send([b"SESSION", b"OPEN"], write=True)
                except UncertainWriteError:
                    continue  # an orphan session, if any, expires unused
                except CommandError:
                    self.sessions = False  # no Raft log here (or an older server): plain writes
                    return None
                self.client_id, self._next_seq = reply.decode(), 1
                self.sessions_opened += 1
            if self.client_id is None and self.sessions:
                raise ClusterUnavailableError("could not open a client session")
            return self.client_id

    async def _allocate(self) -> tuple[str, int] | None:
        """A new seq in the current session (None: the cluster has no sessions).

        The window: a seq is taken only if it is at most MAX_REPLIES (64) past the oldest
        seq of its session still waiting for a reply; otherwise the write queues until that
        one is answered or given up. Every REQ then carries seq - ack <= 64, so the server
        never holds more than 64 cached replies for this client and never evicts one: a
        retry is never answered "already applied, reply discarded" when it was not."""
        while True:
            client = await self._open_session()
            if client is None:
                return None
            async with self._window:
                await self._window.wait_for(functools.partial(self._may_take, client))
                if self.client_id != client:
                    continue  # the session was replaced meanwhile: take a seq in the new one
                seq, self._next_seq = self._next_seq, self._next_seq + 1
                waiting = self._inflight.setdefault(client, set())
                waiting.add(seq)
                self.peak_window = max(self.peak_window, seq - min(waiting) + 1)
                return client, seq

    def _may_take(self, client: str) -> bool:
        return self.client_id != client or self._fits(client)

    def _fits(self, client: str) -> bool:
        waiting = self._inflight.get(client)
        return not waiting or self._next_seq < min(waiting) + MAX_REPLIES

    async def _release(self, client: str | None, seq: int) -> None:
        if client is None or not seq:
            return
        async with self._window:
            waiting = self._inflight.get(client, set())
            waiting.discard(seq)
            if not waiting:
                self._inflight.pop(client, None)
            self._window.notify_all()

    async def _session_write(self, raw: list[bytes]) -> Any:
        """A write as REQ: an unknown outcome is re-sent with the same session and seq."""
        uncertain: UncertainWriteError | None = None
        client: str | None = None
        seq = 0
        try:
            for _ in range(self.max_attempts):
                if not seq:
                    allocated = await self._allocate()
                    if allocated is None:
                        return await self._send(raw, write=True)
                    client, seq = allocated
                assert client is not None
                ack = min(self._inflight[client]) - 1  # every reply below the oldest awaited arrived
                try:
                    return await self._send(
                        [b"REQ", client.encode(), b"%d" % seq, b"%d" % ack, *raw], write=True
                    )
                except UncertainWriteError as exc:
                    uncertain = exc
                    self.retried_unknown += 1
                    await asyncio.sleep(self.backoff)
                except CommandError as exc:
                    if exc.args[0] != EXPIRED:
                        raise
                    if uncertain is not None:
                        raise UncertainWriteError(f"{uncertain}; then {EXPIRED}: outcome unknown") from None
                    await self._release(client, seq)  # nothing was applied: a new session sends it again
                    seq = 0
                    if self.client_id == client:
                        self.client_id = None
                    async with self._window:
                        self._window.notify_all()  # writes waiting in the old session move on
            raise uncertain or ClusterUnavailableError(f"gave up after {self.max_attempts} attempts")
        finally:
            await self._release(client, seq)
