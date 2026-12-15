"""Node shutdown, in the order that leaves nothing pending in gRPC (item (l)).

1. The client TCP server closes: no new requests.
2. Background tasks stop, together; each owner first cancels its in-flight
   peer calls and waits (at most 1 s) for gRPC to deliver the cancellations
   (peer_channel.cancel_in_flight).
3. Outbound channel owners close, together: replicator, links, lock manager,
   election.
4. The gRPC server stops (grace 0) and is awaited until terminated, so its
   handlers' cancelled calls are settled too.
5. The ledger closes, once nothing can apply a write any more.

Every step runs even if an earlier one fails; the first failure is raised at
the end. Steps are guarded so a node whose start() failed part-way stops too.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from typing import TYPE_CHECKING

from miniredis.membership.gossip import cancel_and_wait

if TYPE_CHECKING:
    from miniredis.node import MiniRedisNode


async def shutdown(node: MiniRedisNode) -> None:
    errors: list[BaseException] = []

    async def run(*steps: Awaitable[object] | None) -> None:
        for result in await asyncio.gather(*(s for s in steps if s is not None), return_exceptions=True):
            if isinstance(result, BaseException):
                errors.append(result)

    # 1. No new client requests.
    if node._tcp_server is not None:
        node._tcp_server.close()
        await run(node._tcp_server.wait_closed())
    # 2. Background tasks and their peers' calls, together (each owner's
    #    in-flight cancellations are bounded at 1 s: peer_channel).
    election = node.election
    await run(
        cancel_and_wait(node._join_task) if node._join_task is not None else None,
        node.txn.stop(),
        node.gossip.stop(),
        node._reconciler.stop() if node._reconciler is not None else None,
        cancel_and_wait(node._lifecycle_task) if node._lifecycle_task is not None else None,
        node._majority_monitor.stop() if node._majority_monitor is not None else None,
        election.failure_detector.stop() if election and election.failure_detector else None,
        election.time_synchronizer.stop() if election and election.time_synchronizer else None,
    )
    # 3. Outbound channels: replication, links, locks, election.
    replicator = node.dispatcher.replicator
    await run(
        replicator.aclose() if replicator is not None else None,
        node.links.close(),
        node.lock_manager.stop() if node.lock_manager is not None else None,
        election.aclose() if election is not None else None,
    )
    # 4. The gRPC server last: its handlers' cancellations are delivered
    #    before stop() returns (wait_for_termination).
    if node._grpc_server is not None:
        await run(node._grpc_server.stop(grace=0))
        if node._grpc_started:
            await run(node._grpc_server.wait_for_termination())
    # 5. The ledger, once nothing can apply a write any more.
    if node.ledger is not None:
        await run(node.ledger.close())
    if errors:
        raise errors[0]
