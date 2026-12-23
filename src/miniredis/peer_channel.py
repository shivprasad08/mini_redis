"""
Shared gRPC channel factory for node-to-node traffic.

Long-lived peer channels must notice a restarted peer quickly. gRPC's
default reconnect backoff grows to 120 s, so a container that was stopped
(and dropped out of Docker DNS) could stay UNREACHABLE for minutes after it
came back. Capping the backoff keeps reachability reports honest.

Closing goes through :func:`close_peer_channels` too (item (l),
docs/chaos/baseline_report.md). ``Channel.close()`` cancels in-flight calls
and returns before gRPC has delivered their cancelled batches to the event
loop; if the loop ends with such a completion undelivered, gRPC's shutdown at
interpreter exit hangs. The helper waits (bounded) for each delivery first.

Kept dependency-free so every networking module can import it without
creating import cycles.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from typing import Any

import grpc

PEER_CHANNEL_OPTIONS: tuple[tuple[str, int], ...] = (
    ("grpc.initial_reconnect_backoff_ms", 250),
    ("grpc.min_reconnect_backoff_ms", 250),
    ("grpc.max_reconnect_backoff_ms", 1000),
)


def open_peer_channel(address: str, *, isolated: bool = False) -> grpc.aio.Channel:
    """Open an insecure channel to a cluster peer with bounded reconnect backoff.

    gRPC shares subchannels (TCP connections and their reconnect backoff)
    process-wide between channels with identical options. ``isolated=True``
    gives the channel its own subchannel pool, so frequent probes of a down
    peer (gossip) never leave the data-plane connection to that peer in
    reconnect backoff when it comes back.
    """
    options = list(PEER_CHANNEL_OPTIONS)
    if isolated:
        options.append(("grpc.use_local_subchannel_pool", 1))
    return grpc.aio.insecure_channel(address, options=options)


#: Upper bound on how long closing waits for cancelled calls, however many
#: channels are closed together.
CLOSE_TIMEOUT_SECONDS = 1.0

_CLOSE_DETAILS = "Locally cancelled: channel closing."


def _in_flight(channel: grpc.aio.Channel) -> list[Any]:
    # grpc.aio keeps the calls it has not finished in Channel._active_calls (a
    # WeakSet it cancels from in close()); tests/test_peer_channel.py pins the
    # private names used here so a gRPC upgrade that changes them fails loudly.
    return [call for call in list(getattr(channel, "_active_calls", ())) if not call.done()]


def _cancel_keeping_invocation(call: Any) -> asyncio.Future[Any] | None:
    """Cancel *call* in the gRPC core only, and return the task that ends once the
    core has delivered the cancelled batch to this loop.

    ``call.cancel()`` would also cancel that task at once, leaving the delivery
    (and the batch's callback) pending with nothing to wait on.
    """
    cython_call = getattr(call, "_cython_call", None)
    invocation = getattr(call, "_invocation_task", None)
    if cython_call is None or not isinstance(invocation, asyncio.Future):
        call.cancel()
        return None
    if not cython_call.done():
        cython_call.cancel(_CLOSE_DETAILS)
    return invocation


async def cancel_in_flight(
    channels: Iterable[grpc.aio.Channel | None], wait_seconds: float = CLOSE_TIMEOUT_SECONDS
) -> None:
    """Cancel every in-flight call on *channels* and wait (all together, at most
    *wait_seconds*) until gRPC has delivered each cancellation to this loop. A caller
    awaiting one of the calls sees ``asyncio.CancelledError``, as for any locally
    cancelled gRPC call; its ``code()`` is ``StatusCode.CANCELLED``.
    """
    calls = [
        call for channel in dict.fromkeys(channels) if channel is not None for call in _in_flight(channel)
    ]
    deliveries = [task for task in map(_cancel_keeping_invocation, calls) if task is not None]
    if deliveries:
        await asyncio.wait(deliveries, timeout=wait_seconds)
        await asyncio.sleep(0)  # the completion handler releases the batch's callback
    for call in calls:
        call.cancel()  # no-op once delivered; a call that outlived the bound is cancelled outright


async def close_peer_channels(
    channels: Iterable[grpc.aio.Channel | None], wait_seconds: float = CLOSE_TIMEOUT_SECONDS
) -> None:
    """Close peer channels after :func:`cancel_in_flight`. Idempotent; ``None``
    entries are skipped. If the caller is cancelled meanwhile (it often closes in a
    ``finally`` while its owner stops), closing still finishes first."""

    async def close() -> None:
        open_channels = [channel for channel in dict.fromkeys(channels) if channel is not None]
        await cancel_in_flight(open_channels, wait_seconds)
        for channel in open_channels:
            await channel.close()  # returns at once if already closed

    closing = asyncio.ensure_future(close())
    try:
        await asyncio.shield(closing)
    except asyncio.CancelledError:
        await asyncio.wait({closing})  # bounded by wait_seconds
        raise


async def close_peer_channel(
    channel: grpc.aio.Channel | None, wait_seconds: float = CLOSE_TIMEOUT_SECONDS
) -> None:
    await close_peer_channels([channel], wait_seconds)


class BackgroundCloses:
    """Channels an owner drops while running (a peer left, a primary moved),
    closed in the background with :func:`close_peer_channel`; the owner's stop
    awaits :meth:`wait`, so none is still closing after it returns."""

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task[None]] = set()

    def close(self, channel: grpc.aio.Channel) -> None:
        task = asyncio.ensure_future(close_peer_channel(channel))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def wait(self) -> None:
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)


def dropped_closes(owner: object) -> BackgroundCloses:
    """*owner*'s :class:`BackgroundCloses`, created on first use."""
    closes = getattr(owner, "_dropped_channel_closes", None)
    if closes is None:
        closes = BackgroundCloses()
        owner._dropped_channel_closes = closes  # type: ignore[attr-defined]
    return closes
