"""Distributed lock commands: LOCK and UNLOCK (M16)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from miniredis.commands.registry import command
from miniredis.protocol import (
    Command,
    encode_bulk_string,
    encode_error,
    encode_simple_string,
)

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher


@command("LOCK", arity=2, flags={"mutex"})
async def lock(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """Acquire a distributed or centralized lock on a resource."""
    if len(command.args) != 1:
        return encode_error("ERR wrong number of arguments for 'LOCK' command")

    if d.lock_manager is None:
        return encode_error("ERR lock service not available")

    resource_id = command.args[0].decode("utf-8", errors="replace")
    peername = writer.get_extra_info("peername")
    client_id = f"{peername[0]}:{peername[1]}" if peername else ""

    try:
        token = await d.lock_manager.acquire(resource_id, client_id=client_id)
        return encode_bulk_string(str(token).encode("utf-8"))
    except Exception as exc:
        return encode_error(f"ERR lock acquisition failed: {exc}")


@command("UNLOCK", arity=-2, flags={"mutex"})
async def unlock(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """Release a held lock on a resource."""
    if len(command.args) not in (1, 2):
        return encode_error("ERR wrong number of arguments for 'UNLOCK' command")

    if d.lock_manager is None:
        return encode_error("ERR lock service not available")

    resource_id = command.args[0].decode("utf-8", errors="replace")
    token = command.args[1].decode("utf-8", errors="replace") if len(command.args) == 2 else None
    peername = writer.get_extra_info("peername")
    client_id = f"{peername[0]}:{peername[1]}" if peername else ""

    try:
        await d.lock_manager.release(resource_id, token=token, client_id=client_id)
        return encode_simple_string("OK")
    except Exception as exc:
        return encode_error(f"ERR unlock failed: {exc}")
