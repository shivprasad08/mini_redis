"""
SWIM-style gossip membership (failure detection + dissemination).

Every ``interval`` a node pings one random member. Without an ack it asks up
to ``indirect_k`` other members to ping that member (``PingReq``); if none
succeeds the member becomes SUSPECT, and DEAD once it stayed suspect for
``suspicion_timeout``. Membership updates ride on pings and acks
(piggybacking): each update is retransmitted about 3·log2(n) times, which
spreads it epidemically. A node that hears it is suspected (or declared dead)
refutes it by bumping its incarnation and gossiping ALIVE. Incarnations start
from the wall clock, so a restarted node always out-ranks its old record.

Merge rule for an update (node, status, incarnation): a higher incarnation
wins; for the same incarnation the stronger status wins (LEFT > DEAD >
SUSPECT > ALIVE). LEFT is final for that incarnation; a node that
left and is started again has a newer incarnation and is ALIVE again. Gossip status is informational: it never
changes the committed voter configuration or any majority (see config.py).
"""

from __future__ import annotations

import asyncio
import logging
import math
import random
import time
from collections.abc import Callable
from dataclasses import dataclass

import grpc

from miniredis.logical_clock import LamportClock
from miniredis.membership.proto import membership_pb2, membership_pb2_grpc
from miniredis.peer_channel import cancel_in_flight, close_peer_channels, open_peer_channel

logger = logging.getLogger(__name__)


async def cancel_and_wait(task: asyncio.Task) -> None:
    """Cancel *task* and wait until it has really finished.

    On Python 3.11 ``asyncio.wait_for`` can swallow a cancellation that arrives
    in the same loop iteration as the inner call completes (gh-86296), so a
    single ``cancel()`` may be lost; keep re-cancelling until the task is done.
    """
    while not task.done():
        task.cancel()
        await asyncio.wait({task}, timeout=0.1)
    if not task.cancelled() and task.exception() is not None:
        logger.debug("task %s ended with %r", task.get_name(), task.exception())


ALIVE, SUSPECT, DEAD, LEFT = "ALIVE", "SUSPECT", "DEAD", "LEFT"
_RANK = {ALIVE: 0, SUSPECT: 1, DEAD: 2, LEFT: 3}
MAX_PIGGYBACK = 8


@dataclass
class Member:
    node_id: str
    grpc_address: str
    tcp_address: str
    status: str = ALIVE
    incarnation: int = 0
    suspect_since: float = 0.0

    def to_proto(self) -> membership_pb2.MemberState:
        return membership_pb2.MemberState(
            node_id=self.node_id,
            grpc_address=self.grpc_address,
            tcp_address=self.tcp_address,
            status=self.status,
            incarnation=self.incarnation,
        )


class Gossip:
    def __init__(
        self,
        node_id: str,
        grpc_address: str,
        tcp_address: str,
        lamport_clock: LamportClock | None = None,
        interval_seconds: float = 1.0,
        suspicion_timeout_seconds: float = 5.0,
        ping_timeout_seconds: float = 0.5,
        indirect_k: int = 2,
        rpc_filter: Callable[[str, str], bool] | None = None,
        config_version: Callable[[], tuple[int, int]] = lambda: (0, 0),
        on_config_hint: Callable[[str, int], object] | None = None,
    ) -> None:
        self.node_id = node_id
        self._self = Member(node_id, grpc_address, tcp_address, ALIVE, int(time.time() * 1000))
        self._members: dict[str, Member] = {}
        self._lamport = lamport_clock or LamportClock()
        self._interval = interval_seconds
        self._suspicion_timeout = suspicion_timeout_seconds
        self._ping_timeout = ping_timeout_seconds
        self._k = indirect_k
        self._rpc_filter = rpc_filter
        self._config_version = config_version
        self._on_config_hint = on_config_hint
        self._updates: dict[str, int] = {}  # node_id -> remaining retransmissions
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._task: asyncio.Task[None] | None = None
        self._stopping = False
        self.events: list[tuple[float, str, str]] = []  # (time, node_id, status) for observers

    # ── view ─────────────────────────────────────────────────────────

    def members(self) -> list[Member]:
        return [self._self, *self._members.values()]

    def get(self, node_id: str) -> Member | None:
        return self._self if node_id == self.node_id else self._members.get(node_id)

    def add_seed_member(self, node_id: str, grpc_address: str, tcp_address: str) -> None:
        """Known from configuration: start pinging it (as ALIVE, incarnation 0)."""
        if node_id != self.node_id and node_id not in self._members:
            self._members[node_id] = Member(node_id, grpc_address, tcp_address, ALIVE, 0)

    # ── merge / dissemination ────────────────────────────────────────

    def _queue(self, node_id: str) -> None:
        self._updates[node_id] = 3 * math.ceil(math.log2(len(self._members) + 2)) + 1

    def _record(self, member: Member) -> None:
        self.events.append((time.time(), member.node_id, member.status))
        del self.events[:-200]
        logger.info("gossip: %s is %s (incarnation %s)", member.node_id, member.status, member.incarnation)

    def merge(self, update: membership_pb2.MemberState) -> bool:
        if update.node_id == self.node_id:
            if update.status in (SUSPECT, DEAD) and update.incarnation >= self._self.incarnation:
                self._self.incarnation = update.incarnation + 1  # refute
                self._queue(self.node_id)
                logger.info(
                    "gossip: refuting %s about myself, incarnation now %s",
                    update.status,
                    self._self.incarnation,
                )
                return True
            return False
        current = self._members.get(update.node_id)
        if current is None:
            if not update.grpc_address:
                return False
            current = Member(
                update.node_id, update.grpc_address, update.tcp_address, update.status, update.incarnation
            )
            current.suspect_since = time.monotonic() if update.status == SUSPECT else 0.0
            self._members[update.node_id] = current
            self._queue(update.node_id)
            self._record(current)
            return True
        if current.status == LEFT and update.incarnation <= current.incarnation:
            return False  # left for good, unless a newer process (incarnation) rejoins
        newer = update.incarnation > current.incarnation
        stronger = update.incarnation == current.incarnation and _RANK[update.status] > _RANK[current.status]
        if not (newer or stronger) or (
            update.status == current.status and update.incarnation == current.incarnation
        ):
            return False
        current.status, current.incarnation = update.status, update.incarnation
        if update.grpc_address:
            current.grpc_address, current.tcp_address = update.grpc_address, update.tcp_address
        current.suspect_since = time.monotonic() if update.status == SUSPECT else 0.0
        self._queue(update.node_id)
        self._record(current)
        return True

    def _piggyback(self) -> list[membership_pb2.MemberState]:
        out = []
        for node_id in sorted(self._updates, key=lambda n: -self._updates[n])[:MAX_PIGGYBACK]:
            member = self.get(node_id)
            if member is not None:
                out.append(member.to_proto())
            self._updates[node_id] -= 1
            if self._updates[node_id] <= 0:
                del self._updates[node_id]
        return out

    def _absorb(self, sender: membership_pb2.MemberState, updates, config_version: tuple[int, int]) -> None:
        if sender.node_id:
            self.merge(sender)
        for update in updates:
            self.merge(update)
        if (
            self._on_config_hint is not None
            and config_version > self._config_version()
            and sender.grpc_address
        ):
            result = self._on_config_hint(sender.grpc_address, config_version[1])
            if asyncio.iscoroutine(result):
                asyncio.ensure_future(result)

    def leave(self) -> None:
        self._self.status = LEFT
        self._self.incarnation += 1
        self._queue(self.node_id)

    # ── RPC handlers ─────────────────────────────────────────────────

    async def handle_ping(self, request: membership_pb2.GossipPing) -> membership_pb2.GossipAck:
        await self._lamport.receive(request.lamport_timestamp)
        self._absorb(request.sender, request.updates, (request.config_term, request.config_epoch))
        return membership_pb2.GossipAck(
            responder=self._self.to_proto(),
            updates=self._piggyback(),
            config_term=self._config_version()[0],
            config_epoch=self._config_version()[1],
            ok=True,
            lamport_timestamp=await self._lamport.tick(),
        )

    async def handle_ping_req(self, request: membership_pb2.PingRequest) -> membership_pb2.GossipAck:
        await self._lamport.receive(request.lamport_timestamp)
        self._absorb(request.sender, request.updates, (0, 0))  # PingReq carries no configuration version
        ok = await self._ping(request.target_id, request.target_address) is not None
        return membership_pb2.GossipAck(
            responder=self._self.to_proto(), ok=ok, lamport_timestamp=await self._lamport.tick()
        )

    # ── probing ──────────────────────────────────────────────────────

    def _stub(self, address: str) -> membership_pb2_grpc.MembershipServiceStub:
        if address not in self._channels:
            self._channels[address] = open_peer_channel(address, isolated=True)
        return membership_pb2_grpc.MembershipServiceStub(self._channels[address])

    async def _ping(self, node_id: str, address: str) -> membership_pb2.GossipAck | None:
        if self._stopping:  # a PingReq served after stop() would open a channel nobody closes
            return None
        if self._rpc_filter is not None and not self._rpc_filter("Ping", address):
            return None
        try:
            ack = await asyncio.wait_for(
                self._stub(address).Ping(
                    membership_pb2.GossipPing(
                        sender=self._self.to_proto(),
                        updates=self._piggyback(),
                        config_term=self._config_version()[0],
                        config_epoch=self._config_version()[1],
                        lamport_timestamp=await self._lamport.tick(),
                    )
                ),
                timeout=self._ping_timeout,
            )
        except (TimeoutError, grpc.aio.AioRpcError, OSError):
            return None
        await self._lamport.receive(ack.lamport_timestamp)
        self._absorb(ack.responder, ack.updates, (ack.config_term, ack.config_epoch))
        return ack

    async def _ping_indirect(self, target: Member) -> bool:
        helpers = [m for m in self._members.values() if m.node_id != target.node_id and m.status == ALIVE]
        random.shuffle(helpers)

        async def via(helper: Member) -> bool:
            if self._rpc_filter is not None and not self._rpc_filter("PingReq", helper.grpc_address):
                return False
            try:
                ack = await asyncio.wait_for(
                    self._stub(helper.grpc_address).PingReq(
                        membership_pb2.PingRequest(
                            sender=self._self.to_proto(),
                            target_id=target.node_id,
                            target_address=target.grpc_address,
                            lamport_timestamp=await self._lamport.tick(),
                        )
                    ),
                    timeout=self._ping_timeout * 2,
                )
                return bool(ack.ok)
            except (TimeoutError, grpc.aio.AioRpcError, OSError):
                return False

        results = await asyncio.gather(*(via(h) for h in helpers[: self._k]))
        return any(results)

    async def probe_once(self) -> None:
        candidates = [m for m in self._members.values() if m.status in (ALIVE, SUSPECT)]
        if candidates:
            target = random.choice(candidates)
            if await self._ping(
                target.node_id, target.grpc_address
            ) is None and not await self._ping_indirect(target):
                if target.status == ALIVE:
                    self.merge(
                        membership_pb2.MemberState(
                            node_id=target.node_id,
                            grpc_address=target.grpc_address,
                            tcp_address=target.tcp_address,
                            status=SUSPECT,
                            incarnation=target.incarnation,
                        )
                    )
        now = time.monotonic()
        for member in list(self._members.values()):
            if member.status == SUSPECT and now - member.suspect_since >= self._suspicion_timeout:
                self.merge(
                    membership_pb2.MemberState(
                        node_id=member.node_id,
                        grpc_address=member.grpc_address,
                        tcp_address=member.tcp_address,
                        status=DEAD,
                        incarnation=member.incarnation,
                    )
                )

    async def _run(self) -> None:
        while not self._stopping:
            try:
                await self.probe_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("gossip round failed on %s", self.node_id)
            await asyncio.sleep(self._interval)

    async def start(self) -> None:
        if self._task is None:
            self._stopping = False
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self._stopping = True
        await cancel_in_flight(self._channels.values())  # delivered before the task is cancelled
        if self._task is not None:
            await cancel_and_wait(self._task)
            self._task = None
        channels, self._channels = list(self._channels.values()), {}
        await close_peer_channels(channels)
