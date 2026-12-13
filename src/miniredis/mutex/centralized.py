"""Centralized, primary-coordinated lock manager (the M16 baseline)."""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import grpc

from miniredis.cluster import WriteAdmissionGate
from miniredis.logical_clock import LamportClock
from miniredis.mutex.base import BaseLockManager
from miniredis.mutex.proto import mutex_pb2, mutex_pb2_grpc
from miniredis.mutex.protocol import FencingToken, LockState
from miniredis.peer_channel import open_peer_channel

logger = logging.getLogger("miniredis.mutex.manager")  # same logger name as before the split


@dataclass
class CentralizedHolder:
    resource_id: str
    owner_node_id: str
    client_id: str
    token: FencingToken
    request_id: str


class CentralizedLockManager(BaseLockManager):
    """Centralized primary-coordinated lock manager baseline."""

    def __init__(
        self,
        node_id: str,
        role: str,
        primary_address: str = "",
        write_gate: WriteAdmissionGate | None = None,
        lamport_clock: LamportClock | None = None,
        epoch_provider: Callable[[], int] | None = None,
        rpc_timeout_seconds: float = 2.0,
        rpc_filter: Callable[[str, str], bool] | None = None,
    ) -> None:
        self._node_id = node_id
        self._role = role  # "primary" or "replica"
        self._primary_address = primary_address
        self._write_gate = write_gate or WriteAdmissionGate(can_serve_writes=(role == "primary"))
        self._lamport_clock = lamport_clock or LamportClock()
        self._epoch_provider = epoch_provider or (lambda: 0)
        self._rpc_timeout_seconds = rpc_timeout_seconds
        self._rpc_filter = rpc_filter

        self._counter = 0
        self._held_locks: dict[str, CentralizedHolder] = {}
        self._lock_condition = asyncio.Condition()

        # Primary stub if replica
        self._primary_channel: grpc.aio.Channel | None = None
        self._primary_stub: mutex_pb2_grpc.MutexServiceStub | None = None
        if self._role != "primary" and self._primary_address:
            self._primary_channel = open_peer_channel(self._primary_address)
            self._primary_stub = mutex_pb2_grpc.MutexServiceStub(self._primary_channel)

        self._msg_sent = 0
        self._msg_recv = 0

    @property
    def role(self) -> str:
        return self._role

    def set_role(self, role: str, primary_address: str = "") -> None:
        self._role = role
        if primary_address:
            self._primary_address = primary_address
            if self._primary_channel:
                asyncio.create_task(self._primary_channel.close())
            self._primary_channel = open_peer_channel(primary_address)
            self._primary_stub = mutex_pb2_grpc.MutexServiceStub(self._primary_channel)

    @property
    def epoch(self) -> int:
        return self._epoch_provider()

    def get_metrics(self) -> dict[str, int]:
        return {
            "messages_sent": self._msg_sent,
            "messages_received": self._msg_recv,
        }

    async def stop(self) -> None:
        if self._primary_channel:
            await self._primary_channel.close()

    async def acquire(
        self,
        resource_id: str,
        client_id: str = "",
        timeout_seconds: float = 5.0,
    ) -> FencingToken:
        if self._role != "primary":
            # Forward to primary via gRPC
            if not self._primary_stub:
                raise RuntimeError("Replica has no primary configured for centralized lock")
            return await self._remote_acquire(resource_id, client_id, timeout_seconds)

        # Primary side:
        if not self._write_gate.can_serve_writes:
            raise PermissionError(f"Primary lost majority: {self._write_gate.reason}")

        req_id = uuid.uuid4().hex
        async with self._lock_condition:
            start_time = asyncio.get_event_loop().time()
            while resource_id in self._held_locks:
                elapsed = asyncio.get_event_loop().time() - start_time
                remaining = timeout_seconds - elapsed
                if remaining <= 0:
                    raise TimeoutError(f"Timed out waiting for centralized lock on {resource_id}")
                try:
                    await asyncio.wait_for(self._lock_condition.wait(), timeout=remaining)
                except TimeoutError:
                    raise TimeoutError(f"Timed out waiting for centralized lock on {resource_id}")  # noqa: B904  # TODO(P3): adding 'from' changes the exception's __cause__

            self._counter += 1
            ts = await self._lamport_clock.tick()
            token = FencingToken(
                epoch=self.epoch,
                lamport_ts=ts,
                counter=self._counter,
                node_id=self._node_id,
            )
            self._held_locks[resource_id] = CentralizedHolder(
                resource_id=resource_id,
                owner_node_id=self._node_id,
                client_id=client_id,
                token=token,
                request_id=req_id,
            )
            return token

    async def _remote_acquire(
        self,
        resource_id: str,
        client_id: str,
        timeout_seconds: float,
    ) -> FencingToken:
        req_ts = await self._lamport_clock.tick()
        self._msg_sent += 1
        req = mutex_pb2.LockRequest(
            requesting_node_id=self._node_id,
            resource_id=resource_id,
            request_id=uuid.uuid4().hex,
            election_epoch=self.epoch,
            lamport_timestamp=req_ts,
            client_id=client_id,
            centralized=True,
        )
        resp = await asyncio.wait_for(
            self._primary_stub.RequestLock(req),  # type: ignore[union-attr]  # TODO(P3): checked by the caller, but an await (clock tick) sits between; capturing the stub changes the error in that race
            timeout=timeout_seconds,
        )
        self._msg_recv += 1
        await self._lamport_clock.receive(resp.lamport_timestamp)
        if not resp.granted:
            raise RuntimeError(f"Centralized lock denied by primary: {resp.error_message}")
        return FencingToken.from_str(resp.fencing_token)

    async def release(
        self,
        resource_id: str,
        token: str | None = None,
        client_id: str = "",
    ) -> bool:
        if self._role != "primary":
            if not self._primary_stub:
                raise RuntimeError("Replica has no primary configured for centralized unlock")
            return await self._remote_release(resource_id, token, client_id)

        async with self._lock_condition:
            holder = self._held_locks.get(resource_id)
            if holder is None:
                raise RuntimeError(f"Lock for {resource_id} is not held")

            if token is not None:
                parsed_token = FencingToken.from_str(token)
                if parsed_token != holder.token:
                    raise PermissionError(
                        f"Cannot release lock: token {token} does not match holder token {holder.token}"
                    )

            if client_id and holder.client_id and client_id != holder.client_id:
                raise PermissionError(f"Cannot release lock: owned by client {holder.client_id}")

            del self._held_locks[resource_id]
            self._lock_condition.notify_all()
            return True

    async def _remote_release(
        self,
        resource_id: str,
        token: str | None,
        client_id: str,
    ) -> bool:
        req_ts = await self._lamport_clock.tick()
        self._msg_sent += 1
        req = mutex_pb2.ReleaseRequest(
            requesting_node_id=self._node_id,
            resource_id=resource_id,
            request_id="",
            fencing_token=token or "",
            client_id=client_id,
            election_epoch=self.epoch,
            lamport_timestamp=req_ts,
            centralized=True,
        )
        resp = await asyncio.wait_for(
            self._primary_stub.ReleaseLock(req),  # type: ignore[union-attr]  # TODO(P3): checked by the caller, but an await (clock tick) sits between; capturing the stub changes the error in that race
            timeout=self._rpc_timeout_seconds,
        )
        self._msg_recv += 1
        await self._lamport_clock.receive(resp.lamport_timestamp)
        if not resp.success:
            raise RuntimeError(f"Centralized release failed: {resp.error_message}")
        return True

    def get_status(self, resource_id: str) -> dict[str, Any]:
        holder = self._held_locks.get(resource_id)
        return {
            "resource_id": resource_id,
            "state": LockState.HELD.value if holder else LockState.RELEASED.value,
            "current_holder": holder.owner_node_id if holder else "",
            "fencing_token": str(holder.token) if holder else "",
        }
