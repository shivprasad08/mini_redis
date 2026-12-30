"""Client sessions (P6): SESSION OPEN and REQ. See :mod:`miniredis.sessions`.

``REQ <client-id> <seq> <ack> <command...>`` runs the wrapped SET, DEL or EXPIRE
through its own handler (its argument checks, key locks and redirects are
unchanged); ``WritePath.commit`` sees the request and proposes a REQ entry, which
the replicated session table applies at most once. FENCED_SET stays outside REQ
(a lab-mode lock write, retried by its lock holder with a new token), and so do
transactions (MULTI/EXEC).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from miniredis import sessions
from miniredis.commands.registry import command, lookup
from miniredis.protocol import Command, encode_error
from miniredis.write_path import Applied, WriteIntent

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher


@command("SESSION", arity=2, flags={"write"})
async def session(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if command.args[0].upper() != b"OPEN":
        return encode_error("ERR unknown SESSION subcommand (expected SESSION OPEN)")
    if d.write_path.leader_hint is None:
        return encode_error(sessions.NEEDS_LOG)

    def plan() -> bytes | WriteIntent:
        refusal = d.write_path.refusal()
        if refusal is not None:
            return refusal
        return WriteIntent(sessions.SESSION_OP, b"", sessions.session_value(d.write_path.now_ms()))

    def apply(intent: WriteIntent) -> Applied:  # never called: the session table replies
        raise AssertionError("a SESSION entry is applied by the session table")

    return await d.write_path.commit(plan, apply)


@command("REQ", arity=-5, flags={"write"})
async def req(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if d.write_path.leader_hint is None:
        return encode_error(sessions.NEEDS_LOG)
    try:
        client = command.args[0].decode("ascii")
        seq, ack = int(command.args[1]), int(command.args[2])
    except (UnicodeDecodeError, ValueError):
        return encode_error("ERR REQ <client-id> <seq> <ack>: seq and ack must be integers")
    if not 0 <= ack < seq:
        return encode_error("ERR REQ needs 0 <= ack < seq")
    inner = Command(command.args[3].decode("utf-8", errors="replace").upper(), list(command.args[4:]))
    spec = lookup(inner.name)
    if spec is None or inner.name not in sessions.WRAPPABLE:
        return encode_error(sessions.UNSUPPORTED)
    if not spec.accepts(len(inner.args)):
        return encode_error(f"ERR wrong number of arguments for '{inner.name}' command")
    token = sessions.CURRENT.set(sessions.Request(client, seq, ack))
    try:
        result = spec.handler(d, inner, writer)
        return result if isinstance(result, bytes) else await result
    finally:
        sessions.CURRENT.reset(token)
