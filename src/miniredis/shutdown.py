"""Node shutdown, in the order that leaves nothing pending in gRPC (item (l)).

1. The client TCP server stops listening: no new connections. Then a planned stop
   drains (P9): new writes are refused (``-TRYAGAIN node is shutting down``) and the
   writes in flight get at most ``shutdown_drain_ms`` to commit and be answered before
   the step-down in step 3; those still in flight then are answered "outcome unknown".
   A crash answers nothing: its clients' writes are outcome unknown (retry them in a
   client session).
2. Background tasks stop, together; each owner first cancels its in-flight
   peer calls and waits (at most 1 s) for gRPC to deliver the cancellations
   (peer_channel.cancel_in_flight).
3. Writes stop (the replicator is detached, as on a step-down), then outbound
   channel owners close, together: replicator, links, lock manager, election.
   Then the client connections close and their handler tasks end (bounded:
   client_connections.ClientConnections.close).
4. The gRPC server stops (grace 0) and is awaited until terminated, so its
   handlers' cancelled calls are settled too. Then the election's watchers
   are stopped again: a Coordinator served during steps 2-3 may have
   started a new failure detector or time synchronizer.
5. A snapshot being written finishes (P7, ``compaction``), then the ledger closes,
   once nothing can apply a write any more.

Every step runs even if an earlier one fails; the first failure is raised at
the end. Steps are guarded so a node whose start() failed part-way stops too.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable
from typing import TYPE_CHECKING

from miniredis.membership.gossip import cancel_and_wait

if TYPE_CHECKING:
    from miniredis.node import MiniRedisNode

logger = logging.getLogger(__name__)


async def shutdown(node: MiniRedisNode) -> None:
    errors: list[BaseException] = []

    async def run(*steps: Awaitable[object] | None) -> None:
        for result in await asyncio.gather(*(s for s in steps if s is not None), return_exceptions=True):
            if isinstance(result, BaseException):
                errors.append(result)

    # 1. No new client connections. Their end is awaited in step 3: a connected
    #    client may be waiting for a command that only step 2 or 3 ends.
    node._clients.closing = True  # a connection accepted before close() is dropped
    if node._tcp_server is not None:
        node._tcp_server.close()
    left = await node.dispatcher.write_path.drain(node._config.shutdown_drain_ms / 1000)
    if left:
        logger.warning("%s: %d write(s) still in flight after the drain", node._config.node_id, left)
    # 2. Background tasks and their peers' calls, together (each owner's
    #    in-flight cancellations are bounded at 1 s: peer_channel).
    election = node.election
    await run(
        cancel_and_wait(node._join_task) if node._join_task is not None else None,
        node.txn.stop(),
        node.gossip.stop(),
        node.membership.stop(),
        node._reconciler.stop() if node._reconciler is not None else None,
        cancel_and_wait(node._lifecycle_task) if node._lifecycle_task is not None else None,
        node._majority_monitor.stop() if node._majority_monitor is not None else None,
        election.failure_detector.stop() if election and election.failure_detector else None,
        election.time_synchronizer.stop() if election and election.time_synchronizer else None,
        election.stop_background() if election is not None and hasattr(election, "stop_background") else None,
    )
    # 3. Outbound channels: replication, links, locks, election. The write path is
    #    taken away first, as a step-down does (detach_replicator): a write queued on
    #    the commit lock is refused "not primary" instead of being appended to a closed
    #    replicator, and no later write reaches the ledger closed in step 5.
    replicator = node.dispatcher.detach_replicator()
    if node.dispatcher.write_path.leader_hint is not None:  # P6: "shutting down", not "not ready"
        node.dispatcher.write_path.leader_hint.stopping = True
    await run(
        replicator.aclose() if replicator is not None else None,
        node.links.close(),
        node.lock_manager.stop() if node.lock_manager is not None else None,
        election.aclose() if election is not None else None,
    )
    if node._tcp_server is not None:
        await run(node._clients.close(node._tcp_server))  # no handler task outlives it
    # 4. The gRPC server last: its handlers' cancellations are delivered
    #    before stop() returns (wait_for_termination).
    # A server whose start() never ran is only dropped: stopping it registers
    # a shutdown completion the gRPC core never delivers.
    if node._grpc_server is not None and node._grpc_started:
        await run(node._grpc_server.stop(grace=0))
        await run(node._grpc_server.wait_for_termination())
    # A Coordinator served during steps 2-3 may have given the election a new
    # failure detector or time synchronizer; no RPC can arrive any more.
    if election is not None:
        await run(
            election.failure_detector.stop() if election.failure_detector else None,
            election.time_synchronizer.stop() if election.time_synchronizer else None,
        )
    # 5. A snapshot being written, then the ledger, once nothing can apply a write any more.
    compactor = getattr(node, "compactor", None)
    if compactor is not None:
        await run(compactor.aclose())
    if node.ledger is not None:
        await run(node.ledger.close())
    if errors:
        raise errors[0]
