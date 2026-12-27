"""What gRPC objects are still alive in this process (item (l)).

A pending call callback is a ``CallbackWrapper`` for a batch whose completion the
gRPC core has not delivered to the event loop yet. Two kinds of wrapper are not
pending calls: the one every ``AioServer`` keeps for its own shutdown (alive for
the server object's lifetime, and orphaned with no Python referrer once a server
that never started is freed, e.g. after its add_insecure_port failed; a started
and stopped server frees it), and a running server's request slots (reported as
the server itself). A pending call's callback is still referenced by the
coroutine that awaits its batch (execute_batch).
"""

from __future__ import annotations

import gc
import sys
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import grpc

ROOT = Path(__file__).resolve().parents[1]
_ORIGINS: weakref.WeakKeyDictionary[Any, str] = weakref.WeakKeyDictionary()


def track_channel_origins() -> None:
    """Record where each grpc.aio channel is opened: the first three frames in
    this repository outside peer_channel.py (file:line function, innermost first)."""
    if getattr(grpc.aio.insecure_channel, "_records_origin", False):
        return
    original = grpc.aio.insecure_channel

    def insecure_channel(*args: Any, **kwargs: Any) -> Any:
        channel = original(*args, **kwargs)
        frame = sys._getframe(1)
        where: list[str] = []
        while frame is not None and len(where) < 3:
            path = Path(frame.f_code.co_filename)
            if ROOT in path.parents and path.name != "peer_channel.py":
                where.append(f"{path.relative_to(ROOT).as_posix()}:{frame.f_lineno} {frame.f_code.co_name}")
            frame = frame.f_back
        _ORIGINS[channel] = " < ".join(where) or "outside this repository"
        return channel

    insecure_channel._records_origin = True  # type: ignore[attr-defined]
    grpc.aio.insecure_channel = insecure_channel


def channel_origin(channel: Any) -> str:
    return _ORIGINS.get(channel, "origin unknown")


@dataclass
class LiveGrpc:
    channels: list[Any] = field(default_factory=list)
    servers: list[Any] = field(default_factory=list)
    pending_callbacks: list[str] = field(default_factory=list)  # what holds each one

    def __bool__(self) -> bool:
        return bool(self.channels or self.servers or self.pending_callbacks)

    def describe(self) -> str:
        parts = []
        if self.channels:
            opened = sorted(f"{channel_target(c)} opened at {channel_origin(c)}" for c in self.channels)
            parts.append(f"{len(self.channels)} open channel(s): {opened}")
        if self.servers:
            parts.append(f"{len(self.servers)} running server(s)")
        if self.pending_callbacks:
            parts.append(
                f"{len(self.pending_callbacks)} pending call callback(s), held by {sorted(self.pending_callbacks)}"
            )
        return "; ".join(parts) or "nothing"


def channel_target(channel: Any) -> str:
    """The address a grpc.aio channel was opened to (``target`` is a method on
    some channel classes and a bytes attribute on others)."""
    target = getattr(getattr(channel, "_channel", None), "target", b"?")
    target = target() if callable(target) else target
    return target.decode() if isinstance(target, bytes) else str(target)


def _holders(wrappers: list[Any]) -> list[list[str]]:
    """The type names of what refers to each wrapper (lists aside), in one heap
    traversal for all of them: this runs on the tests' shared event loop, where a
    traversal per wrapper took seconds late in a single-process run."""
    index = {id(w): i for i, w in enumerate(wrappers)}
    holders: list[list[str]] = [[] for _ in wrappers]
    for referrer in gc.get_referrers(*wrappers):
        if isinstance(referrer, list) or _is_argument_tuple(referrer, wrappers):
            continue
        held = {index[id(r)] for r in gc.get_referents(referrer) if id(r) in index}
        for i in held:
            holders[i].append(type(referrer).__name__)
    return [sorted(h) for h in holders]


def _is_argument_tuple(referrer: Any, wrappers: list[Any]) -> bool:
    """Since Python 3.13, gc.get_referrers(*objs) with several objects lists its own
    argument tuple among their referrers; it holds nothing once the call returns."""
    return (
        isinstance(referrer, tuple)
        and len(referrer) == len(wrappers)
        and all(r is w for r, w in zip(referrer, wrappers, strict=True))
    )


def live_grpc() -> LiveGrpc:
    """Open aio channels, running aio servers and pending call callbacks.

    Two heap traversals (gc.get_objects, then gc.get_referrers of every wrapper at
    once), run synchronously on the event loop: poll it sparingly."""
    found = LiveGrpc()
    wrappers = []
    for obj in gc.get_objects():
        if isinstance(obj, grpc.aio.Channel):
            if not obj._channel.closed():
                found.channels.append(obj)
        elif isinstance(obj, grpc.aio.Server):
            if obj._server.is_running():
                found.servers.append(obj)
        elif type(obj).__name__ == "CallbackWrapper" and type(obj).__module__.startswith("grpc"):
            wrappers.append(obj)
    del obj  # not a holder of the last object seen
    for holders in _holders(wrappers) if wrappers else []:
        if not holders or "AioServer" in holders or any("request_call" in h for h in holders):
            continue
        found.pending_callbacks.append(",".join(holders))
    return found
