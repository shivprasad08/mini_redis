"""M19: Chandy–Misra–Haas edge-chasing deadlock detection for Ricart–Agrawala."""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections import OrderedDict
from collections.abc import Callable

import grpc

from miniredis.logical_clock import LamportClock
from miniredis.mutex.base import ResourceState
from miniredis.mutex.proto import mutex_pb2, mutex_pb2_grpc
from miniredis.mutex.protocol import LockState

logger = logging.getLogger("miniredis.mutex.manager")  # same logger name as before the split


class EdgeChasingMixin:
    """Probe sending, forwarding and victim selection (mixed into RicartAgrawalaManager)."""

    # Provided by RicartAgrawalaManager.__init__.
    _node_id: str
    _resources: dict[str, ResourceState]
    _lock: asyncio.Lock
    _peer_addresses: dict[str, str]
    _channels: dict[str, grpc.aio.Channel]
    _stubs: dict[str, mutex_pb2_grpc.MutexServiceStub]
    _rpc_filter: Callable[[str, str], bool] | None
    _rpc_timeout_seconds: float
    _lamport_clock: LamportClock
    _probe_interval: float
    _seen_probes: OrderedDict[tuple[str, str], None]
    deadlock_stats: dict[str, int]

    # -- M19: Chandy-Misra-Haas edge-chasing deadlock detection --------
    #
    # Process = node. Node P waits for Q while some resource is WANTED at P
    # and the reply from Q is still missing (Q holds the resource, or wants it
    # with higher priority, and deferred P). A blocked node periodically sends
    # probe(initiator=P) to every node it waits for; a blocked receiver
    # forwards it once (duplicates by (initiator, probe_id) are dropped) to
    # the nodes it waits for; a non-blocked receiver drops it. Probes only
    # travel along wait-for edges and each node forwards a probe id once, so
    # every probe terminates. If the initiator receives its own probe while
    # still blocked, the path is a cycle; the highest node id in the cycle is
    # the victim and aborts its pending acquisitions (DeadlockError), so one
    # node aborts per cycle. Lost probes (node/network failure) can only
    # delay detection, never fabricate a cycle.

    def waiting_for(self) -> set[str]:
        """Nodes this node currently waits on (outgoing wait-for edges)."""
        return {p for r in self._resources.values() if r.state == LockState.WANTED for p in r.replies_needed}

    async def _probe_loop(self, res: ResourceState) -> None:
        while (
            res.state == LockState.WANTED and res.waiter_event is not None and not res.waiter_event.is_set()
        ):
            await asyncio.sleep(self._probe_interval)
            if res.state != LockState.WANTED:
                return
            probe_id = uuid.uuid4().hex
            self._remember_probe(self._node_id, probe_id)
            for target in sorted(self.waiting_for()):
                asyncio.create_task(self._send_probe(target, self._node_id, probe_id, [self._node_id]))

    def _remember_probe(self, initiator: str, probe_id: str) -> bool:
        key = (initiator, probe_id)
        if key in self._seen_probes:
            return False
        self._seen_probes[key] = None
        while len(self._seen_probes) > 4096:  # bounded cleanup
            self._seen_probes.popitem(last=False)
        return True

    async def _send_probe(self, target: str, initiator: str, probe_id: str, path: list[str]) -> None:
        stub = self._stubs.get(target)
        if stub is None:
            return
        if self._rpc_filter is not None and not self._rpc_filter(
            "Probe", self._peer_addresses.get(target, "")
        ):
            return
        try:
            ts = await self._lamport_clock.tick()
            self.deadlock_stats["probes_sent"] += 1
            await asyncio.wait_for(
                stub.Probe(
                    mutex_pb2.ProbeMessage(
                        initiator_id=initiator,
                        probe_id=probe_id,
                        sender_id=self._node_id,
                        path=path,
                        lamport_timestamp=ts,
                    )
                ),
                timeout=self._rpc_timeout_seconds,
            )
        except Exception as exc:  # lost probe: detection is retried next interval
            logger.debug("[%s] probe to %s lost: %s", self._node_id, target, str(exc))

    async def handle_probe(self, initiator: str, probe_id: str, sender: str, path: list[str]) -> str:
        self.deadlock_stats["probes_received"] += 1
        waits = self.waiting_for()
        if initiator == self._node_id:
            if not waits:
                return "not_blocked"
            cycle = path + [self._node_id]
            self.deadlock_stats["detected"] += 1
            logger.warning("[%s] deadlock detected: %s", self._node_id, " -> ".join(cycle))
            if max(cycle) == self._node_id:
                await self._abort_as_victim(cycle)
            return "detected"
        if not waits:
            return "not_blocked"
        if len(path) > len(self._peer_addresses) + 1:
            return "dropped"
        if not self._remember_probe(initiator, probe_id):
            self.deadlock_stats["duplicates"] += 1
            return "duplicate"
        for target in sorted(waits):
            asyncio.create_task(self._send_probe(target, initiator, probe_id, path + [self._node_id]))
        return "forwarded"

    async def _abort_as_victim(self, cycle: list[str]) -> None:
        async with self._lock:
            for res in self._resources.values():
                if res.state == LockState.WANTED and res.replies_needed and res.waiter_event is not None:
                    res.deadlock_cycle = cycle
                    res.waiter_event.set()
                    self.deadlock_stats["aborted"] += 1
