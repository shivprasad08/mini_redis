"""What gRPC objects are still alive in this process (item (l)).

A pending call callback is a ``CallbackWrapper`` for a batch whose completion the
gRPC core has not delivered to the event loop yet. Two kinds of wrapper are not
pending calls: the one every ``AioServer`` keeps for its own shutdown (alive for
the server object's lifetime), and a running server's request slots (reported as
the server itself).
"""

from __future__ import annotations

import gc
from dataclasses import dataclass, field
from typing import Any

import grpc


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
            parts.append(
                f"{len(self.channels)} open channel(s): {sorted(channel_target(c) for c in self.channels)}"
            )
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


def _holders(obj: Any) -> list[str]:
    return sorted(type(r).__name__ for r in gc.get_referrers(obj) if not isinstance(r, list))


def live_grpc() -> LiveGrpc:
    """Open aio channels, running aio servers and pending call callbacks."""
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
    for wrapper in wrappers:
        holders = _holders(wrapper)
        if "AioServer" in holders or any(
            "request_call" in h or "request_registered_call" in h for h in holders
        ):
            continue
        found.pending_callbacks.append(",".join(holders) or "the gRPC core")
    return found
