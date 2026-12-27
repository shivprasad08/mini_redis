"""Broadcasts that return once the required quorum has answered (configuration changes).

A configuration change needs a majority of the OLD voter set AND a majority of the
NEW voter set (joint consensus, membership/manager.py); a reachability survey needs a
majority of the current voters. A broadcast waits for exactly that quorum and no
longer: it does not wait for slow or unreachable members (on Windows a call to a
stopped peer's port is not refused, it waits for its whole timeout). Their deliveries
go on in background tasks that the owner tracks and cancels on stop(); a member that
misses a COMMIT learns the configuration through gossip anti-entropy.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Collection, Mapping
from typing import Any, TypeVar

from miniredis.cluster import majority_count

R = TypeVar("R")


def majorities(*voter_sets: Collection[str]) -> Callable[[set[str]], bool]:
    """True once the node ids given hold a majority of every voter set."""
    sets = [frozenset(voters) for voters in voter_sets]
    return lambda ids: all(len(ids & voters) >= majority_count(len(voters)) for voters in sets)


class Deliveries:
    """One owner's background deliveries: tracked, and cancelled by stop()."""

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task[Any]] = set()
        self._stopping = False

    def keep(self, tasks: Collection[asyncio.Task[Any]]) -> None:
        for task in tasks:
            if not task.done():
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
                if self._stopping:  # a call served during shutdown starts nothing that outlives it
                    task.cancel()

    @property
    def stopping(self) -> bool:
        return self._stopping

    def start(self, calls: Collection[Awaitable[Any]]) -> None:
        """Deliver in the background only: nobody waits for these replies."""
        self.keep([asyncio.ensure_future(call) for call in calls])

    async def stop(self) -> None:
        self._stopping = True
        while self._tasks:
            tasks = list(self._tasks)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


async def until_quorum(
    calls: Mapping[str, Awaitable[R | None]],
    reached: Callable[[dict[str, R]], bool],
    deliveries: Deliveries | None = None,
) -> dict[str, R]:
    """Run every call (each returns None instead of raising when it gets no answer).

    Returns the answers so far once ``reached(answers)`` holds, or when every call has
    finished. Calls still running are handed to *deliveries*, or cancelled without one.
    """
    tasks = {asyncio.ensure_future(call): node_id for node_id, call in calls.items()}
    answers: dict[str, R] = {}
    pending = set(tasks)
    try:
        while pending and not reached(answers):
            finished, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for task in finished:
                answer = task.result()
                if answer is not None:
                    answers[tasks[task]] = answer
    except BaseException:
        for task in pending:
            task.cancel()
        raise
    finally:
        if pending and deliveries is not None:
            deliveries.keep(pending)
        elif pending:
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
    return answers


async def voter_majority_answers(reconciler: Any) -> bool:
    """Whether a majority of the committed voters answers a progress probe (this node
    counts if it is a voter); returns at the majority, the other probes are cancelled."""
    from miniredis.election.leadership import probe_peer_progress  # election imports this module

    voters: set[str] | None = getattr(reconciler, "_voter_ids", None)
    peers = {pid: p for pid, p in reconciler._peers.items() if voters is None or pid in voters}
    me = 1 if voters is None or reconciler._node_id in voters else 0
    need = majority_count(reconciler._total_cluster_size) - me
    probes = {
        pid: probe_peer_progress(
            pid,
            peer.grpc_address,
            reconciler._node_id,
            reconciler._lamport_clock,
            reconciler._probe_timeout_seconds,
            reconciler._rpc_filter,
        )
        for pid, peer in peers.items()
    }
    return len(await until_quorum(probes, lambda answers: len(answers) >= need)) >= need
