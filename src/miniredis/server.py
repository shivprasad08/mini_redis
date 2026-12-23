"""
Asyncio TCP server for mini-redis.

Listens on a configurable host/port (default 127.0.0.1:6380) and drives
each client connection through the streaming ``CommandParser`` from
:mod:`miniredis.protocol`.

Architecture
────────────
* One asyncio task per client connection — no threads.
* Each connection owns its own ``CommandParser`` instance so that
  TCP-fragmented input is reassembled independently per client.
* Pipelined commands (multiple complete commands buffered in one read)
  are drained in a tight loop before awaiting the next read.
* Command execution is delegated to a *command handler* callback
  (``CommandHandler``) that is injected into the connection handler.
  Swapping in the real dispatcher later is a one-line change at
  the call-site in ``run_server``.

Connection lifecycle
────────────────────
* ``ProtocolError`` → send an encoded error response, then close the
  connection (the stream is likely desynchronised).
* Client disconnect (empty read / ``ConnectionError``) → close the
  writer, log, and exit quietly.
* Unhandled exceptions in one connection never propagate to the
  server or other connections.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Awaitable, Callable

from miniredis.config import ConfigError, load_config
from miniredis.config import finite_float as finite_float  # re-exported: tests and scripts import it here
from miniredis.config import non_negative_finite_float as non_negative_finite_float  # re-exported
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.protocol import (
    Command,
    CommandParser,
    ProtocolError,
    encode_error,
)
from miniredis.pubsub import PubSub
from miniredis.storage import Store

logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────────────────────────────
# Type alias for the pluggable command handler
# ──────────────────────────────────────────────────────────────────────

CommandHandler = Callable[[Command, asyncio.StreamWriter], Awaitable[bytes]]
"""Signature for the function that executes a parsed command and returns
the wire-encoded response bytes.  This is the single integration point
that Module 3 (dispatcher) will replace."""

DisconnectHandler = Callable[[asyncio.StreamWriter], None]
"""Signature for the function called when a client connection closes."""


# ──────────────────────────────────────────────────────────────────────
# Default command handler factory
# ──────────────────────────────────────────────────────────────────────


def _make_default_handler() -> tuple[CommandHandler, DisconnectHandler]:
    """Create a :class:`Dispatcher` backed by a fresh :class:`Store`
    and :class:`PubSub`, returning its ``handle_command`` and
    ``handle_disconnect`` methods as a tuple."""
    store = Store()
    pubsub = PubSub(pubsub_message_framer)
    dispatcher = Dispatcher(store, pubsub)
    return dispatcher.handle_command, dispatcher.handle_disconnect


# ──────────────────────────────────────────────────────────────────────
# Per-connection handler
# ──────────────────────────────────────────────────────────────────────

# Maximum bytes to read per iteration.  Large enough for typical
# pipelined bursts, small enough to avoid hogging the event loop.
_READ_SIZE: int = 64 * 1024


async def handle_connection(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    handler: CommandHandler,
    on_disconnect: DisconnectHandler | None = None,
) -> None:
    """Drive a single client connection to completion.

    Parameters
    ----------
    reader, writer:
        The asyncio stream pair from ``asyncio.start_server``.
    handler:
        The command-execution callback (see :data:`CommandHandler`).
    """
    peer = writer.get_extra_info("peername")
    logger.info("Connection opened: %s", peer)

    parser = CommandParser()

    try:
        while True:
            # ── read ────────────────────────────────────────────────
            try:
                data = await reader.read(_READ_SIZE)
            except ConnectionError:
                logger.info("Connection reset by peer: %s", peer)
                break

            if not data:
                # Client closed the connection cleanly.
                logger.info("Client disconnected: %s", peer)
                break

            # ── parse & dispatch (drain all pipelined commands) ─────
            parser.feed(data)

            try:
                while True:
                    command = parser.try_parse()
                    if command is None:
                        break

                    response = await handler(command, writer)
                    writer.write(response)
                    await writer.drain()

            except ProtocolError as exc:
                logger.warning(
                    "Protocol error from %s: %s — closing connection",
                    peer,
                    exc,
                )
                writer.write(encode_error(f"ERR protocol error: {exc}"))
                try:
                    await writer.drain()
                except ConnectionError:
                    pass
                break

    except Exception:
        logger.exception("Unexpected error handling connection %s", peer)
    finally:
        if on_disconnect is not None:
            on_disconnect(writer)
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:  # the peer may already be gone (reset); nothing to clean up
            logger.debug("Closing connection %s failed", peer, exc_info=True)
        logger.info("Connection closed: %s", peer)


# ──────────────────────────────────────────────────────────────────────
# Server lifecycle
# ──────────────────────────────────────────────────────────────────────


async def run_server(
    host: str = "127.0.0.1",
    port: int = 6380,
    handler: CommandHandler | None = None,
    on_disconnect: DisconnectHandler | None = None,
    clients: set[asyncio.StreamWriter] | None = None,
) -> asyncio.Server:
    """Create, start, and return the ``asyncio.Server``.

    Parameters
    ----------
    host, port:
        Bind address.  Defaults to ``127.0.0.1:6380``.
    handler:
        Command execution callback.  Falls back to
        :func:`placeholder_handle_command` when ``None``.
    clients:
        Kept up to date with the open client connections, for
        :func:`close_clients`.

    Returns
    -------
    asyncio.Server
        The running server object (useful for tests that need to
        query the bound address or close the server).
    """
    if handler is None:
        handler, on_disconnect = _make_default_handler()

    # Capture *handler* in a closure so ``asyncio.start_server`` gets
    # the two-argument callback signature it expects.
    cmd_handler = handler  # local binding for the closure
    disconnect_handler = on_disconnect

    async def _client_connected(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        if clients is not None:
            clients.add(writer)
        try:
            await handle_connection(reader, writer, cmd_handler, disconnect_handler)
        finally:
            if clients is not None:
                clients.discard(writer)

    server = await asyncio.start_server(
        _client_connected,
        host=host,
        port=port,
    )

    addrs = ", ".join(str(s.getsockname()) for s in server.sockets)
    logger.info("mini-redis server listening on %s", addrs)

    return server


async def close_clients(
    server: asyncio.AbstractServer, clients: set[asyncio.StreamWriter], wait_seconds: float = 1.0
) -> None:
    """Close every client connection of a server that no longer listens, and wait for it.

    Since Python 3.12 ``Server.wait_closed()`` waits until every connection has ended, so
    calling it alone hangs for as long as one client stays connected. A connection whose
    client does not read its replies within *wait_seconds* is aborted.
    """
    for writer in clients:
        writer.close()  # flushes what is already written
    try:
        await asyncio.wait_for(server.wait_closed(), wait_seconds)
    except TimeoutError:
        for writer in clients:
            writer.transport.abort()
        await server.wait_closed()


# ──────────────────────────────────────────────────────────────────────
# CLI entry point
# ──────────────────────────────────────────────────────────────────────


def main() -> None:
    """Start the mini-redis server and block until Ctrl+C."""
    # CLI flag > MINIREDIS_<FIELD> environment variable > --config TOML > default.
    try:
        config = load_config()
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(2) from None

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    async def _run() -> None:
        # Local import: node.py imports run_server from this module.
        from miniredis.node import MiniRedisNode

        node = MiniRedisNode(config)
        await node.start()
        try:
            await node.serve_forever()
        finally:
            await node.stop()

    from miniredis.ledger import LedgerError

    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        logger.info("Shutting down.")
    except LedgerError as exc:
        # Fail closed: never start writable on top of a ledger we cannot trust.
        logger.critical("Refusing to start: ledger error: %s (file left untouched for investigation)", exc)
        raise SystemExit(2) from None


if __name__ == "__main__":
    main()
