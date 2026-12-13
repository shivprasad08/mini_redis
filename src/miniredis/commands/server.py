"""Connection-level commands: PING."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from miniredis.commands.registry import command
from miniredis.protocol import (
    Command,
    encode_simple_string,
)

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher


@command("PING", arity=-1, flags={"readonly"})
def ping(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    return encode_simple_string("PONG")
