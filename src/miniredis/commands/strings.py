"""Key/value commands: GET, SET, DEL, EXPIRE, EXISTS and FENCED_SET.

Every mutating command runs its critical section under the dispatcher's
commit lock (see the commit-path notes in :mod:`miniredis.dispatcher`).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from miniredis.commands.registry import command
from miniredis.ledger import LedgerWriteError
from miniredis.protocol import (
    Command,
    encode_bulk_string,
    encode_error,
    encode_integer,
    encode_simple_string,
)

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

    async with d.commit_lock:
        # Re-checked under the lock: the node may have stepped down while
        # this write waited for an earlier one.
        refusal = d.write_refusal() or d.locked(key)
        if refusal is not None:
            return refusal

        expiry_deadline_ms = (
            int(d.clock() * 1000) + (ttl * 1000) if ttl is not None and d.clock is not None else 0
        )

        if d.replicator:
            # Quorum mode is decided before the primary mutates local state so
            # a failed quorum leaves the store unchanged and avoids rollback.
            if not await d.replicator.propagate_write(
                "SET",
                key,
                value,
                ttl or 0,
                expiry_deadline_ms=expiry_deadline_ms,
            ):
                return encode_error("ERR quorum not reached, write not applied")

        try:
            record = d.log_write("SET", key, value, ttl or 0, expiry_deadline_ms)
        except LedgerWriteError as exc:
            return encode_error(f"ERR write not persisted: {exc}")
        d.store.set(
            key,
            value,
            ttl_seconds=ttl,
            expires_at=(expiry_deadline_ms / 1000.0 if expiry_deadline_ms else None),
        )
        # Record the primary's local application in the progress tracker.
        d.record_progress(record, "SET", key, value, ttl or 0, expiry_deadline_ms)

    return await d.acknowledge(record, encode_simple_string("OK"))


@command("DEL", arity=2, flags={"write"})
async def del_(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) != 1:
        return encode_error("ERR wrong number of arguments for 'DEL' command")

    key = command.args[0]
    record = None
    async with d.commit_lock:
        refusal = d.write_refusal() or d.locked(key)
        if refusal is not None:
            return refusal

        existed = d.store.exists(key)
        if existed and d.replicator:
            # The write is only committed locally after quorum succeeds.
            if not await d.replicator.propagate_write("DEL", key):
                return encode_error("ERR quorum not reached, write not applied")

        if existed:
            try:
                record = d.log_write("DEL", key)
            except LedgerWriteError as exc:
                return encode_error(f"ERR write not persisted: {exc}")
        count = d.store.delete(key) if existed else 0
        if existed and count:
            d.record_progress(record, "DEL", key)

    return await d.acknowledge(record, encode_integer(count))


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
    record = None
    async with d.commit_lock:
        refusal = d.write_refusal() or d.locked(key)
        if refusal is not None:
            return refusal

        existed = d.store.exists(key)
        expiry_deadline_ms = int(d.clock() * 1000) + (seconds * 1000) if d.clock is not None else 0

        if existed and d.replicator:
            # Preserve the async-vs-quorum difference at the commit point.
            if not await d.replicator.propagate_write(
                "EXPIRE",
                key,
                ttl_seconds=seconds,
                expiry_deadline_ms=expiry_deadline_ms,
            ):
                return encode_error("ERR quorum not reached, write not applied")

        if existed:
            try:
                record = d.log_write("EXPIRE", key, b"", seconds, expiry_deadline_ms)
            except LedgerWriteError as exc:
                return encode_error(f"ERR write not persisted: {exc}")
        result = (
            d.store.expire_at(key, expiry_deadline_ms / 1000.0)
            if existed and expiry_deadline_ms
            else d.store.expire(key, seconds)
            if existed
            else 0
        )
        if existed and result:
            d.record_progress(record, "EXPIRE", key, b"", seconds, expiry_deadline_ms)

    return await d.acknowledge(record, encode_integer(result))


@command("EXISTS", arity=2, flags={"readonly"})
def exists(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if len(command.args) != 1:
        return encode_error("ERR wrong number of arguments for 'EXISTS' command")
    locked = d.locked(command.args[0])
    if locked is not None:
        return locked
    result = d.store.exists(command.args[0])
    return encode_integer(1 if result else 0)


@command("FENCED_SET", arity=-4, flags={"write"})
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

    from miniredis.mutex.protocol import FencingToken, FencingWatermarkError

    try:
        token = FencingToken.from_str(token_str)
    except Exception:
        return encode_error("ERR invalid fencing token format")

    async with d.commit_lock:
        if not d.write_gate.can_serve_writes:
            return encode_error(f"READONLY {d.write_gate.reason}")
        locked = d.locked(key)
        if locked is not None:
            return locked

        # Validate against existing watermark before applying mutation
        current_wm = d.store.get_watermark(key)
        if current_wm is not None:
            try:
                current_parsed = FencingToken.from_str(current_wm)
                if token <= current_parsed:
                    return encode_error(
                        f"ERR stale fencing token {token} (current high-water mark is {current_parsed})"
                    )
            except Exception:
                pass

        expiry_deadline_ms = 0
        if ttl is not None and d.clock is not None:
            expiry_deadline_ms = int((d.clock() + ttl) * 1000)

        if d.replicator is not None:
            quorum_ok = await d.replicator.propagate_write(
                "SET",
                key,
                value,
                ttl_seconds=ttl or 0,
                expiry_deadline_ms=expiry_deadline_ms,
                fencing_token=str(token),
            )
            if not quorum_ok:
                return encode_error(f"READONLY quorum write failed: {d.write_gate.reason}")

        try:
            record = d.log_write("SET", key, value, ttl or 0, expiry_deadline_ms, str(token))
        except LedgerWriteError as exc:
            return encode_error(f"ERR write not persisted: {exc}")
        try:
            d.store.fenced_set(
                key,
                value,
                token,
                ttl_seconds=ttl,
                expires_at=(expiry_deadline_ms / 1000.0 if expiry_deadline_ms else None),
            )
        except FencingWatermarkError as exc:
            # Logged and replicated: replay and replicas reach the same refusal.
            return encode_error(f"ERR {exc}")

        # Record primary applied write in progress tracker
        d.record_progress(record, "SET", key, value, ttl or 0, expiry_deadline_ms)

    return await d.acknowledge(record, encode_simple_string("OK"))
