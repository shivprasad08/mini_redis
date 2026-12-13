"""Publish/subscribe commands: SUBSCRIBE and PUBLISH."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from miniredis.commands.registry import command
from miniredis.protocol import (
    Command,
    encode_array,
    encode_bulk_string,
    encode_error,
    encode_integer,
)

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher


@command("SUBSCRIBE", arity=2, flags=set())
def subscribe(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) != 1:
        return encode_error("ERR wrong number of arguments for 'SUBSCRIBE' command")

    channel = command.args[0].decode("utf-8", errors="replace")
    d.pubsub.subscribe(channel, writer)

    count = d.pubsub.subscription_count(writer)

    return encode_array(
        [
            encode_bulk_string(b"subscribe"),
            encode_bulk_string(channel.encode("utf-8")),
            encode_integer(count),
        ]
    )


@command("PUBLISH", arity=3, flags=set())
async def publish(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) != 2:
        return encode_error("ERR wrong number of arguments for 'PUBLISH' command")

    channel = command.args[0].decode("utf-8", errors="replace")
    message = command.args[1]

    delivered = await d.pubsub.publish(channel, message)
    return encode_integer(delivered)
