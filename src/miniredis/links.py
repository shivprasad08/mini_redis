"""
FIFO node-to-node links for replication and snapshot markers (M17).

Concurrent unary gRPC calls give no ordering guarantee: two ``ReplicateWrite``
calls issued back to back can be handled by the receiver in either order.
Chandy–Lamport needs FIFO channels — a marker must reach the receiver after
every message the sender sent before it — so every node keeps one
``PeerLink`` per peer:

* **Sender side** — a single task per link drains a queue and sends one RPC
  at a time, waiting for its response before sending the next
  (stop-and-wait). Each request is stamped with ``sender_id``, a per-process
  ``link_incarnation`` and a strictly increasing ``link_seq``.
* **Receiver side** — ``LinkGuard`` accepts a stamped message only if its
  ``link_seq`` is greater than the last one accepted from that sender
  incarnation. A request whose sender gave up after a timeout but which is
  delivered late (after a newer one) is therefore rejected instead of being
  processed out of order.

Replication writes and snapshot markers share the link, so their relative
order on each directed channel is exactly the order in which they were
submitted.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from miniredis.peer_channel import cancel_in_flight, close_peer_channel, open_peer_channel
from miniredis.replication.proto import replication_pb2_grpc

logger = logging.getLogger(__name__)

RpcFilter = Callable[[str, str], bool]


class NotSent(ConnectionError):
    """A request refused before any byte of it was sent (link closed, backlog full, or
    partitioned by the test filter): its receiver cannot have it."""


# Bounded backlog per link; beyond it submissions fail immediately (a peer that
# is down for long recovers through snapshot re-sync, not through replay).
MAX_LINK_BACKLOG = 10_000


@dataclass
class _Outbound:
    rpc_name: str
    request: Any
    timeout_seconds: float
    delay_seconds: float
    future: asyncio.Future[Any]
    started: bool = False  # the send task took it: it may reach the peer, never withdrawable
    withdrawn: bool = False  # taken back before it started: it is never sent


class PeerLink:
    """Ordered (FIFO) outbound channel from this node to one peer."""

    def __init__(
        self,
        sender_id: str,
        peer_id: str,
        address: str,
        incarnation: str,
        rpc_filter: RpcFilter | None = None,
    ) -> None:
        self.sender_id = sender_id
        self.peer_id = peer_id
        self.address = address
        self._incarnation = incarnation
        self._rpc_filter = rpc_filter
        self._channel = open_peer_channel(address)
        self._stub = replication_pb2_grpc.ReplicationServiceStub(self._channel)
        self._queue: asyncio.Queue[_Outbound | None] = asyncio.Queue(maxsize=MAX_LINK_BACKLOG)
        self._task: asyncio.Task[None] | None = None
        self._next_seq = 0
        self._closed = False
        self._healthy = True  # outcome of the last send
        self._progress = asyncio.Event()  # set whenever a send completes
        self._waiting: dict[asyncio.Future[Any], _Outbound] = {}  # queued, not started yet

    async def wait_for_capacity(self, limit: int, timeout_seconds: float) -> None:
        """Flow control: wait (bounded) until at most *limit* messages are queued.

        A stop-and-wait link delivers one message per round trip, so a sender
        that is acknowledged locally (async replication) can otherwise queue
        writes without bound: replica lag, memory and the delay of anything
        queued behind them (e.g. snapshot markers) grow without limit. Never
        waits on a peer whose last send failed, so a dead replica cannot stall
        the sender; never waits longer than *timeout_seconds*.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_seconds
        while self._queue.qsize() > limit and self._healthy and not self._closed:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return
            self._progress.clear()
            try:
                await asyncio.wait_for(self._progress.wait(), remaining)
            except TimeoutError:
                return

    @property
    def backlog(self) -> int:
        return self._queue.qsize()

    def submit(
        self,
        rpc_name: str,
        request: Any,
        timeout_seconds: float = 2.0,
        delay_seconds: float = 0.0,
    ) -> asyncio.Future[Any]:
        """Queue *request* behind everything submitted earlier; returns its response future.

        Enqueueing is synchronous, so callers that submit while holding a lock
        fix the channel order at that point.
        """
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()
        if self._closed:
            future.set_exception(NotSent(f"link to {self.peer_id} is closed"))
            return future
        item = _Outbound(rpc_name, request, timeout_seconds, delay_seconds, future)
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            future.set_exception(NotSent(f"link to {self.peer_id} backlog is full"))
            return future
        self._waiting[future] = item
        if self._task is None:
            self._task = loop.create_task(self._run())
        return future

    def withdraw(self, future: asyncio.Future[Any]) -> bool:
        """Take back the request behind *future* if the send task has not started it:
        it will never be sent, and *future* fails with ``NotSent``. False once it has
        started (it may reach the peer) or finished. Synchronous, and the send task
        marks an item started in the same synchronous step in which it checks
        ``withdrawn``, so a request is either withdrawn or started, never both: a
        caller that decides "not started" and withdraws with no await in between
        knows the request is never sent."""
        item = self._waiting.get(future)
        if item is None or item.started or future.done():
            return False
        del self._waiting[future]
        item.withdrawn = True
        future.set_exception(NotSent(f"withdrawn before sending to {self.peer_id}"))
        return True

    def withdrawable(self, future: asyncio.Future[Any]) -> bool:
        """Whether ``withdraw(future)`` would succeed now (no side effect)."""
        item = self._waiting.get(future)
        return item is not None and not item.started and not future.done()

    async def _run(self) -> None:
        while not self._closed:
            item = await self._queue.get()
            if item is None or self._closed:
                if item is not None and not item.future.done():
                    item.future.set_exception(NotSent(f"link to {self.peer_id} closed"))
                return
            self._waiting.pop(item.future, None)
            # One synchronous step from the dequeue to here (no await): a withdrawn item
            # is skipped, any other is marked started before its send can begin, so
            # withdraw() and the start never both succeed (see withdraw).
            if item.withdrawn or item.future.cancelled():
                continue
            item.started = True
            try:
                response = await self._send(item)
            except asyncio.CancelledError:
                if not item.future.done():
                    item.future.cancel()
                raise
            except Exception as exc:  # delivered to the submitter, never raised here
                self._healthy = False
                if not item.future.done():
                    item.future.set_exception(exc)
            else:
                self._healthy = True
                if not item.future.done():
                    item.future.set_result(response)
            self._progress.set()

    async def _send(self, item: _Outbound) -> Any:
        if self._rpc_filter is not None and not self._rpc_filter(item.rpc_name, self.address):
            raise NotSent("partitioned")
        if item.delay_seconds > 0:
            await asyncio.sleep(item.delay_seconds)
        self._next_seq += 1
        item.request.sender_id = self.sender_id
        item.request.link_incarnation = self._incarnation
        item.request.link_seq = self._next_seq
        method = getattr(self._stub, item.rpc_name)
        return await asyncio.wait_for(method(item.request), timeout=item.timeout_seconds)

    async def close(self) -> None:
        """Stop the link; idempotent, and safe while a send is failing.

        The in-flight call is cancelled and its cancellation delivered first
        (bounded, peer_channel.cancel_in_flight), then the send task stops,
        queued items fail with ConnectionError and the channel closes. Closing
        the channel under a call whose cancellation is still undelivered is
        what left gRPC's exit hanging (item (l)).
        """
        self._closed = True
        await cancel_in_flight([self._channel])
        task = self._task
        if task is not None:
            # Python 3.11's wait_for can swallow a cancellation that races with
            # the RPC completing, so do not rely on a single cancel(): the loop
            # also checks _closed, and a sentinel wakes it from queue.get().
            while not task.done():
                task.cancel()
                try:
                    self._queue.put_nowait(None)
                except asyncio.QueueFull:
                    pass
                await asyncio.wait({task}, timeout=0.2)
            self._task = None
        self._waiting.clear()
        while not self._queue.empty():
            item = self._queue.get_nowait()
            if item is not None and not item.future.done():
                item.future.set_exception(NotSent(f"link to {self.peer_id} closed"))
        await close_peer_channel(self._channel)


class LinkManager:
    """All outbound links of one node, keyed by peer id and by gRPC address."""

    def __init__(
        self,
        node_id: str,
        peers: Mapping[str, Any],
        rpc_filter: RpcFilter | None = None,
    ) -> None:
        self.node_id = node_id
        # A fresh incarnation per process start resets receivers' ordering state.
        self.incarnation = uuid.uuid4().hex
        self._rpc_filter = rpc_filter
        self._by_peer = {
            peer_id: PeerLink(node_id, peer_id, peer.grpc_address, self.incarnation, rpc_filter)
            for peer_id, peer in peers.items()
            if peer_id != node_id
        }

    def ensure(self, peer_id: str, address: str, rpc_filter: RpcFilter | None = None) -> PeerLink:
        """Add a link for a member that joined (membership change)."""
        link = self._by_peer.get(peer_id)
        if link is None or link.address != address:
            link = PeerLink(self.node_id, peer_id, address, self.incarnation, rpc_filter or self._rpc_filter)
            self._by_peer[peer_id] = link
        return link

    def get(self, peer_id: str) -> PeerLink | None:
        return self._by_peer.get(peer_id)

    def for_address(self, address: str) -> PeerLink | None:
        for link in self._by_peer.values():
            if link.address == address:
                return link
        return None

    def peers(self) -> list[str]:
        return sorted(self._by_peer)

    async def close(self) -> None:
        await asyncio.gather(*(link.close() for link in self._by_peer.values()), return_exceptions=True)


class LinkGuard:
    """Receiver-side FIFO enforcement for stamped messages."""

    def __init__(self) -> None:
        self._last: dict[str, tuple[str, int]] = {}
        self.rejected = 0

    def accept(self, sender_id: str, incarnation: str, link_seq: int) -> bool:
        """True if this message is newer than everything accepted from the sender.

        Unstamped messages (``link_seq == 0``, e.g. from callers that do not use
        links) are always accepted; their ordering is not guaranteed.
        """
        if not link_seq or not sender_id:
            return True
        last = self._last.get(sender_id)
        if last is not None and last[0] == incarnation and link_seq <= last[1]:
            self.rejected += 1
            logger.warning(
                "Rejecting out-of-order link message from %s: link_seq %s <= %s",
                sender_id,
                link_seq,
                last[1],
            )
            return False
        self._last[sender_id] = (incarnation, link_seq)
        return True
