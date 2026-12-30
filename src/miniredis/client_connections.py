"""The client connections of one TCP server, each with its handler task.

``asyncio.Server`` does not track the tasks it starts for its connections: since
Python 3.12 ``Server.wait_closed()`` waits until every connection's transport has
gone, not until the handler tasks have ended. A handler blocked in ``drain()`` to a
client that does not read wakes only after its transport is aborted, and then still
has to run its ``finally``: without tracking it, it outlived ``Node.stop()`` (CI run
52739296777, windows py3.12: ``run_server.<locals>._client_connected`` left running).

:meth:`ClientConnections.close` stops admitting connections, closes each one (its
written replies are flushed), waits a bounded time for the handlers, then aborts the
transports of those still running and cancels them, so no handler outlives it.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterator

logger = logging.getLogger(__name__)

FLUSH_SECONDS = 1.0  # a client that reads gets its last replies within this
ABORT_SECONDS = 1.0  # an aborted, cancelled handler ends within this (its finally only)


class ClientConnections:
    """Writers of the open connections, each mapped to the task serving it."""

    def __init__(self) -> None:
        self._handlers: dict[asyncio.StreamWriter, asyncio.Task[object]] = {}
        self.closing = False

    def admit(self, writer: asyncio.StreamWriter) -> bool:
        """Called first in a connection's handler: False once closing (the caller drops
        the connection; it was accepted before the server stopped listening)."""
        if self.closing:
            return False
        task = asyncio.current_task()
        assert task is not None, "admit() runs in the connection's handler task"
        self._handlers[writer] = task
        return True

    def discard(self, writer: asyncio.StreamWriter) -> None:
        self._handlers.pop(writer, None)

    def __iter__(self) -> Iterator[asyncio.StreamWriter]:
        return iter(list(self._handlers))

    def __len__(self) -> int:
        return len(self._handlers)

    def tasks(self) -> list[asyncio.Task[object]]:
        return list(self._handlers.values())

    async def close(
        self,
        server: asyncio.AbstractServer,
        flush_seconds: float = FLUSH_SECONDS,
        abort_seconds: float = ABORT_SECONDS,
    ) -> None:
        """Stop listening and admitting, close every connection, and return only when
        every handler task has ended: at most *flush_seconds* + *abort_seconds* (plus
        the server's own close, bounded by *abort_seconds*)."""
        self.closing = True
        server.close()
        for writer in self:
            writer.close()  # flushes what is already written; the handler sees EOF
        pending = set(self.tasks())
        if pending:
            _, pending = await asyncio.wait(pending, timeout=flush_seconds)
        if pending:  # e.g. blocked in drain() to a client that does not read
            for writer, task in list(self._handlers.items()):
                if task in pending:
                    writer.transport.abort()
                    task.cancel()
            _, pending = await asyncio.wait(pending, timeout=abort_seconds)
            if pending:
                logger.error("%d client handler(s) did not end after cancel", len(pending))
        try:
            await asyncio.wait_for(server.wait_closed(), abort_seconds)
        except TimeoutError:
            logger.warning("the client server did not finish closing within %.1fs", abort_seconds)
