"""Key/value commands: GET, SET, DEL, EXPIRE, EXISTS and FENCED_SET.

Every mutating command runs its critical section under the dispatcher's
commit lock (see the commit-path notes in :mod:`miniredis.dispatcher`).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from miniredis.commands.registry import command
from miniredis.protocol import (
    Command,
    encode_bulk_string,
    encode_error,
    encode_integer,
)
from miniredis.replication.state_machine import stale_token
from miniredis.write_path import WriteIntent

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher


@command("GET", arity=2, flags={"readonly"})
def get(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) != 1:
        return encode_error("ERR wrong number of arguments for 'GET' command")
    locked = d.locked(command.args[0])
    if locked is not None:
        return locked
    value = d.store.get(command.args[0])
    return encode_bulk_string(value)


@command("SET", arity=-3, flags={"write"})
async def set_(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) not in (2, 4):
        return encode_error("ERR wrong number of arguments for 'SET' command")

    key = command.args[0]
    value = command.args[1]
    ttl: int | None = None

    if len(command.args) == 4:
        option = command.args[2].upper()
        if option != b"EX":
            return encode_error(
                f"ERR unsupported SET option '{command.args[2].decode('utf-8', errors='replace')}'"
            )
        try:
            ttl = int(command.args[3])
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")
        if ttl <= 0:
            return encode_error("ERR invalid expire time in 'SET' command")

    def plan() -> bytes | WriteIntent:
        # Re-checked under the lock: the node may have stepped down while
        # this write waited for an earlier one.
        refusal = d.write_path.refusal() or d.locked(key)
        if refusal is not None:
            return refusal
        expiry_deadline_ms = (
            int(d.clock() * 1000) + (ttl * 1000) if ttl is not None and d.clock is not None else 0
        )
        return WriteIntent("SET", key, value, ttl or 0, expiry_deadline_ms)

    return await d.write_path.commit(plan)  # applied by replication/state_machine.py


@command("DEL", arity=2, flags={"write"})
async def del_(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) != 1:
        return encode_error("ERR wrong number of arguments for 'DEL' command")

    key = command.args[0]

    def plan() -> bytes | WriteIntent:
        refusal = d.write_path.refusal() or d.locked(key)
        if refusal is not None:
            return refusal
        if not d.write_path.decides_at_apply() and not d.store.exists(key):
            return encode_integer(0)  # lab modes: nothing to replicate, log or record
        return WriteIntent("DEL", key)  # Raft: apply answers, ":0" for a missing key

    return await d.write_path.commit(plan)


@command("EXPIRE", arity=3, flags={"write"})
async def expire(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) != 2:
        return encode_error("ERR wrong number of arguments for 'EXPIRE' command")

    try:
        seconds = int(command.args[1])
    except ValueError:
        return encode_error("ERR value is not an integer or out of range")
    if seconds <= 0:
        return encode_error("ERR invalid expire time in 'EXPIRE' command")

    key = command.args[0]

    def plan() -> bytes | WriteIntent:
        refusal = d.write_path.refusal() or d.locked(key)
        if refusal is not None:
            return refusal
        if not d.write_path.decides_at_apply() and not d.store.exists(key):
            return encode_integer(0)  # lab modes: nothing to replicate, log or record
        expiry_deadline_ms = int(d.clock() * 1000) + (seconds * 1000) if d.clock is not None else 0
        return WriteIntent("EXPIRE", key, b"", seconds, expiry_deadline_ms)

    return await d.write_path.commit(plan)


@command("EXISTS", arity=2, flags={"readonly"})
def exists(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) != 1:
        return encode_error("ERR wrong number of arguments for 'EXISTS' command")
    locked = d.locked(command.args[0])
    if locked is not None:
        return locked
    result = d.store.exists(command.args[0])
    return encode_integer(1 if result else 0)


@command("FENCED_SET", arity=-4, flags={"write", "mutex"})
async def fenced_set(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """Perform a protected write validated by a fencing token."""
    # FENCED_SET key value token [EX seconds]
    if len(command.args) not in (3, 5):
        return encode_error("ERR wrong number of arguments for 'FENCED_SET' command")

    key = command.args[0]
    value = command.args[1]
    token_str = command.args[2].decode("utf-8", errors="replace")

    ttl: int | None = None
    if len(command.args) == 5:
        opt = command.args[3].upper()
        if opt != b"EX":
            return encode_error(
                f"ERR syntax error: unexpected option '{command.args[3].decode(errors='replace')}'"
            )
        try:
            ttl = int(command.args[4])
            if ttl <= 0:
                return encode_error("ERR invalid expire time in 'FENCED_SET' command")
        except ValueError:
            return encode_error("ERR value is not an integer or out of range")

    from miniredis.mutex.protocol import FencingToken

    try:
        token = FencingToken.from_str(token_str)
    except ValueError:  # from_str on text fails only in int()
        return encode_error("ERR invalid fencing token format")

    def plan() -> bytes | WriteIntent:
        if d.write_path.leader_hint is not None and not (d.write_gate.can_serve_writes and d.writes_enabled):
            return d.write_path.not_primary()  # Raft log node: redirect to the leader (P6)
        if not d.write_gate.can_serve_writes:
            return encode_error(f"READONLY {d.write_gate.reason}")
        if not d.writes_enabled:  # item (h): an open gate alone does not make a primary
            return encode_error("READONLY node is not primary")
        locked = d.locked(key)
        if locked is not None:
            return locked

        # Lab modes refuse a stale token here; under Raft the watermark is checked when the
        # entry applies, in log order on every replica (replication/state_machine.py), and
        # the refusal (same text) is the entry's result.
        current_wm = None if d.write_path.decides_at_apply() else d.store.get_watermark(key)
        if current_wm is not None:
            try:
                current_parsed = FencingToken.from_str(current_wm)
                if token <= current_parsed:
                    return stale_token(token, current_parsed)
            except ValueError:  # stored watermarks are FencingTokens; from_str(text) fails only in int()
                pass

        expiry_deadline_ms = 0
        if ttl is not None and d.clock is not None:
            expiry_deadline_ms = int((d.clock() + ttl) * 1000)
        return WriteIntent("SET", key, value, ttl or 0, expiry_deadline_ms, str(token))

    return await d.write_path.commit(
        plan,
        quorum_failed=lambda: encode_error(f"READONLY quorum write failed: {d.write_gate.reason}"),
    )
