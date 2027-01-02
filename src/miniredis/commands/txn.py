"""2PC transaction commands: MULTI, EXEC, DISCARD, WATCH, UNWATCH and TXSTATUS,
plus the per-connection MULTI/WATCH session state.
"""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING

from miniredis.commands.registry import command
from miniredis.protocol import (
    Command,
    encode_array,
    encode_bulk_string,
    encode_error,
    encode_integer,
    encode_simple_string,
)

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher


class TxnSession:
    """Per-connection MULTI/WATCH state."""

    def __init__(self) -> None:
        self.queue: list[tuple[str, bytes, bytes]] | None = None  # None: not inside MULTI
        self.watch: dict[bytes, object] = {}
        self.error = False


def session_for(d: Dispatcher, writer) -> TxnSession:
    session = d.sessions.get(writer)
    if session is None:
        session = d.sessions[writer] = TxnSession()
    return session


def queue_command(session: TxnSession, queue: list[tuple[str, bytes, bytes]], command: Command) -> bytes:
    """Queue a command inside MULTI; *queue* is ``session.queue`` (not None there)."""
    args = command.args
    if command.name == "SET" and len(args) == 2:
        queue.append(("SET", args[0], args[1]))
    elif command.name == "DEL" and len(args) == 1:
        queue.append(("DEL", args[0], b""))
    else:
        session.error = True
        return encode_error(
            f"ERR '{command.name}' cannot be queued: transactions support 'SET key value' and 'DEL key' only"
        )
    return encode_simple_string("QUEUED")


@command("MULTI", arity=1, flags=set())
def multi(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if command.args:
        return encode_error("ERR wrong number of arguments for 'MULTI' command")
    session = session_for(d, writer)
    if session.queue is not None:
        return encode_error("ERR MULTI calls can not be nested")
    session.queue, session.error = [], False
    return encode_simple_string("OK")


@command("DISCARD", arity=-1, flags=set())
def discard(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    session = d.sessions.get(writer)
    if session is None or session.queue is None:
        return encode_error("ERR DISCARD without MULTI")
    d.sessions.pop(writer, None)
    return encode_simple_string("OK")


@command("WATCH", arity=-2, flags=set())
def watch(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if not command.args:
        return encode_error("ERR wrong number of arguments for 'WATCH' command")
    session = session_for(d, writer)
    if session.queue is not None:
        return encode_error("ERR WATCH inside MULTI is not allowed")
    for key in command.args:
        session.watch.setdefault(key, d.store.version(key))
    return encode_simple_string("OK")


@command("UNWATCH", arity=-1, flags=set())
def unwatch(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    session = d.sessions.get(writer)
    if session is not None:
        session.watch.clear()
    return encode_simple_string("OK")


@command("EXEC", arity=-1, flags={"write"})
async def exec_(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    session = d.sessions.pop(writer, None)
    if session is None or session.queue is None:
        return encode_error("ERR EXEC without MULTI")
    if session.error:
        return encode_error("EXECABORT Transaction discarded because of previous errors.")
    if d.txn is None:
        return encode_error("ERR transactions are not enabled on this node")
    refusal = d.write_path.refusal()
    if refusal is not None:
        return refusal
    if not session.queue:
        return encode_array([])
    from miniredis.txn.manager import TxnUncertain

    try:
        outcome = await d.txn.execute(session.queue, session.watch)
    except TxnUncertain as exc:
        return encode_error(f"UNCERTAIN {exc}")
    if outcome["decision"] == "COMMIT":
        return encode_array(
            [
                encode_simple_string("OK") if op == "SET" else encode_integer(result)
                for (op, _, _), result in zip(session.queue, outcome["results"], strict=False)
            ]
        )
    if outcome["decision"] == "UNKNOWN":
        return encode_error(f"UNCERTAIN transaction {outcome['txid']}: {outcome['reason']}")
    if outcome.get("retry"):  # nothing was applied; the keys are about to be released
        return encode_error(f"TRYAGAIN transaction {outcome['txid']} not committed: {outcome['reason']}")
    return encode_error(f"ERR transaction {outcome['txid']} aborted: {outcome['reason']}")


@command("TXSTATUS", arity=-1, flags={"admin"})
async def txstatus(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) > 1:
        return encode_error("ERR wrong number of arguments for 'TXSTATUS' command")
    if d.txn is None:
        return encode_error("ERR transactions are not enabled on this node")
    if command.args:
        body = await d.txn.status(command.args[0].decode("utf-8", errors="replace"))
    else:
        body = d.txn.report()
    return encode_bulk_string(json.dumps(body).encode("utf-8"))
