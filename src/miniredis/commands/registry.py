"""Command registry: one table from command name to handler.

Handlers are functions ``(dispatcher, command, writer) -> bytes`` (or a
coroutine returning bytes), registered with :func:`command`::

    @command("SET", arity=-3, flags={"write"})
    async def set_(d: Dispatcher, command: Command, writer: StreamWriter) -> bytes: ...

``arity`` follows Redis: the number of words including the command name; a
negative value means "at least that many". The dispatcher rejects a call
outside the arity with ``-ERR wrong number of arguments for '<NAME>' command``
before the handler runs; handlers keep their own exact checks, so this coarse
check never changes a reply. Commands whose handler checks something else
first, or answers a bad argument count differently, use ``arity=-1``.

Flags (informational, and for lab_mode gating):
``write`` mutates the keyspace through the write path; ``readonly`` only reads;
``admin`` is cluster/operator tooling; ``lab`` is a teaching-only mechanism
(disabled by ``--no-lab-mode``); ``mutex`` belongs to the lock subsystem (disabled
by ``--no-lab-mode`` when the lock algorithm is Ricart–Agrawala).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import asyncio

    from miniredis.dispatcher import Dispatcher
    from miniredis.protocol import Command

Handler = Callable[["Dispatcher", "Command", "asyncio.StreamWriter"], "bytes | Awaitable[bytes]"]


@dataclass(frozen=True)
class CommandSpec:
    name: str
    handler: Handler
    arity: int
    flags: frozenset[str]

    def accepts(self, arg_count: int) -> bool:
        """*arg_count* excludes the command name."""
        words = arg_count + 1
        return words == self.arity if self.arity >= 0 else words >= -self.arity


_REGISTRY: dict[str, CommandSpec] = {}


def command(name: str, arity: int, flags: set[str] | frozenset[str] = frozenset()) -> Callable[[Any], Any]:
    """Register the decorated handler under *name* (upper case)."""

    def register(handler: Handler) -> Handler:
        if name in _REGISTRY:
            raise ValueError(f"command {name} registered twice")
        _REGISTRY[name] = CommandSpec(name, handler, arity, frozenset(flags))
        return handler

    return register


def lookup(name: str) -> CommandSpec | None:
    return _REGISTRY.get(name)


def all_commands() -> dict[str, CommandSpec]:
    return dict(_REGISTRY)
