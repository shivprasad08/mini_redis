"""Per-test leak check: fail the test that leaves something running.

Everything a test starts must be stopped by the end of its teardown: nodes, asyncio
tasks on the session loop, threads, grpc.aio servers and channels, sockets. All tests
share one event loop and one process, so a leftover keeps running into later tests
(competing for the loop, holding ports) and they fail instead of the test that leaked.

Tracking is direct and cheap: the constructors and Node.start/stop are wrapped once
(:func:`install`), and a test's *window* records what is created while it is open. No
heap walk. Objects created by session- or module-scoped fixtures exist before the
window opens (pytest sets up wider scopes first), so they are not the test's.

A test that shares state with later tests on purpose opts out with
``@pytest.mark.allow_leftovers(reason="...")``.
"""

from __future__ import annotations

import asyncio
import socket
import threading
import weakref
from dataclasses import dataclass, field
from typing import Any

import grpc

from miniredis.node import MiniRedisNode
from tests.grpc_objects import channel_origin, channel_target

_RUNNING: weakref.WeakSet[MiniRedisNode] = weakref.WeakSet()  # started, stop not finished


@dataclass
class Window:
    test: str
    tasks_before: set[asyncio.Task[Any]] = field(default_factory=set)
    threads_before: set[threading.Thread] = field(default_factory=set)
    nodes: list[weakref.ref[Any]] = field(default_factory=list)
    servers: list[weakref.ref[Any]] = field(default_factory=list)
    channels: list[weakref.ref[Any]] = field(default_factory=list)
    sockets: list[weakref.ref[Any]] = field(default_factory=list)


_window: Window | None = None


def _record(kind: str, obj: Any) -> None:
    if _window is not None:
        getattr(_window, kind).append(weakref.ref(obj))


def install() -> None:
    """Wrap the constructors and Node.start/stop (idempotent)."""
    if getattr(MiniRedisNode.start, "_leak_check", False):
        return
    start, stop = MiniRedisNode.start, MiniRedisNode.stop

    async def tracked_start(self: MiniRedisNode) -> None:
        _RUNNING.add(self)
        _record("nodes", self)
        await start(self)

    async def tracked_stop(self: MiniRedisNode) -> None:
        try:
            await stop(self)
        finally:
            _RUNNING.discard(self)

    tracked_start._leak_check = True  # type: ignore[attr-defined]
    MiniRedisNode.start, MiniRedisNode.stop = tracked_start, tracked_stop  # type: ignore[method-assign]

    server, channel = grpc.aio.server, grpc.aio.insecure_channel

    def tracked_server(*args: Any, **kwargs: Any) -> Any:
        made = server(*args, **kwargs)
        _record("servers", made)
        return made

    def tracked_channel(*args: Any, **kwargs: Any) -> Any:
        made = channel(*args, **kwargs)
        _record("channels", made)
        return made

    grpc.aio.server, grpc.aio.insecure_channel = tracked_server, tracked_channel

    socket_init = socket.socket.__init__

    def tracked_socket_init(self: socket.socket, *args: Any, **kwargs: Any) -> None:
        socket_init(self, *args, **kwargs)
        _record("sockets", self)

    socket.socket.__init__ = tracked_socket_init  # type: ignore[method-assign]


def open_window(test: str, loop: asyncio.AbstractEventLoop) -> Window:
    global _window
    _window = Window(test, set(asyncio.all_tasks(loop)), set(threading.enumerate()))
    return _window


def close_window() -> None:
    global _window
    _window = None


def _alive(refs: list[weakref.ref[Any]]) -> list[Any]:
    return [obj for ref in refs if (obj := ref()) is not None]


@dataclass
class Leftovers:
    nodes: list[MiniRedisNode]
    tasks: list[asyncio.Task[Any]]
    threads: list[threading.Thread]
    servers: list[Any]
    channels: list[Any]
    sockets: list[socket.socket]

    def __bool__(self) -> bool:
        return any((self.nodes, self.tasks, self.threads, self.servers, self.channels, self.sockets))

    def describe(self) -> str:
        parts = []
        if self.nodes:
            parts.append(f"{len(self.nodes)} node(s) not stopped: {sorted(n.node_id for n in self.nodes)}")
        if self.tasks:
            names = sorted(getattr(t.get_coro(), "__qualname__", repr(t.get_coro())) for t in self.tasks)
            parts.append(f"{len(self.tasks)} task(s): {names}")
        if self.threads:
            parts.append(f"{len(self.threads)} thread(s): {sorted(t.name for t in self.threads)}")
        if self.servers:
            parts.append(f"{len(self.servers)} running gRPC server(s)")
        if self.channels:
            opened = sorted(f"{channel_target(c)} opened at {channel_origin(c)}" for c in self.channels)
            parts.append(f"{len(self.channels)} open gRPC channel(s): {opened}")
        if self.sockets:
            parts.append(
                f"{len(self.sockets)} open socket(s): {sorted(_describe_socket(s) for s in self.sockets)}"
            )
        return "; ".join(parts)


def _describe_socket(sock: socket.socket) -> str:
    try:
        local = sock.getsockname()
    except OSError:
        local = "?"
    try:
        peer = sock.getpeername()
    except OSError:
        peer = None
    return f"{local}->{peer}" if peer else f"{local}"


def leftovers(window: Window, loop: asyncio.AbstractEventLoop) -> Leftovers:
    return Leftovers(
        nodes=[n for n in _alive(window.nodes) if n in _RUNNING],
        tasks=[
            t
            for t in asyncio.all_tasks(loop)
            if not t.done() and t not in window.tasks_before and t is not asyncio.current_task(loop)
        ],
        threads=[
            t
            for t in threading.enumerate()
            if t.is_alive() and t not in window.threads_before and not t.name.startswith("asyncio_")
        ],
        servers=[s for s in _alive(window.servers) if s._server.is_running()],
        channels=[c for c in _alive(window.channels) if not c._channel.closed()],
        sockets=[s for s in _alive(window.sockets) if s.fileno() != -1],
    )


async def settle(window: Window, seconds: float = 2.0) -> Leftovers:
    """What the test left running, after up to *seconds* for it to finish closing."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while (left := leftovers(window, loop)) and loop.time() < deadline:
        await asyncio.sleep(0.05)
    return left


async def clean_up(left: Leftovers) -> None:
    """Stop what a failed check found, so it does not run into later tests."""
    for node in left.nodes:
        try:
            await asyncio.wait_for(node.stop(), 10)
        except Exception:  # noqa: BLE001  # best effort; the test already fails
            pass
    for server in left.servers:
        await server.stop(grace=0)
    for channel in left.channels:
        await channel.close()
    for sock in left.sockets:
        sock.close()
    for task in left.tasks:  # last: stopping the above ends their own tasks
        if not task.done():
            task.cancel()
