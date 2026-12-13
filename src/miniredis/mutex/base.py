"""Interface shared by the lock managers, the M19 deadlock error, and the
Ricart–Agrawala per-resource state."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

from miniredis.mutex.protocol import FencingToken, LockState


@dataclass
class DeferredRequest:
    requesting_node_id: str
    request_id: str
    resource_id: str
    lamport_timestamp: int


@dataclass
class ResourceState:
    state: LockState = LockState.RELEASED
    our_ts: int = 0
    our_request_id: str = ""
    client_id: str = ""
    acquired_token: FencingToken | None = None
    replies_needed: set[str] = field(default_factory=set)
    deferred: list[DeferredRequest] = field(default_factory=list)
    waiter_event: asyncio.Event | None = None
    deadlock_cycle: list[str] | None = None  # set when chosen as M19 victim


class DeadlockError(RuntimeError):
    """M19: this acquisition was aborted to break a distributed wait-for cycle."""

    def __init__(self, cycle: list[str]) -> None:
        super().__init__("deadlock detected: wait-for cycle " + " -> ".join(cycle))
        self.cycle = cycle


class BaseLockManager:
    """Abstract interface for cluster lock management."""

    async def acquire(
        self,
        resource_id: str,
        client_id: str = "",
        timeout_seconds: float = 5.0,
    ) -> FencingToken:
        raise NotImplementedError

    async def release(
        self,
        resource_id: str,
        token: str | None = None,
        client_id: str = "",
    ) -> bool:
        raise NotImplementedError

    def get_status(self, resource_id: str) -> dict[str, Any]:
        raise NotImplementedError

    async def stop(self) -> None:
        pass
