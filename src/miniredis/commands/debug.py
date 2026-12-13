"""DEBUG CORRUPT / DEBUG DROP: demo-only divergence of the local store
(only with ``--enable-debug-commands``).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from miniredis.commands.registry import command
from miniredis.protocol import (
    Command,
    encode_error,
    encode_integer,
    encode_simple_string,
)

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher


@command("DEBUG", arity=-1, flags={"admin"})
def debug(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """Demo only: diverge this node's store without replication or a ledger record."""
    if not d.debug_commands:
        return encode_error("ERR DEBUG commands are disabled (start the node with --enable-debug-commands)")
    sub = command.args[0].upper() if command.args else b""
    if sub == b"CORRUPT" and len(command.args) == 3:
        d.store.set(command.args[1], command.args[2])
        return encode_simple_string("OK")
    if sub == b"DROP" and len(command.args) == 2:
        return encode_integer(d.store.delete(command.args[1]))
    return encode_error("ERR syntax: DEBUG CORRUPT <key> <value> | DEBUG DROP <key>")
