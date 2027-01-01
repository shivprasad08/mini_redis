"""Background expiry under Raft (P9): only the leader removes expired keys, through the log.

A key whose deadline has passed reads as absent (``Store`` reads: each node by its own
clock, never below the log clock), but it stays in memory until something removes it.
No replica removes a key on its own clock: that would be a change made outside the log,
at a different moment on each node. Instead the leader, while it leads and is ready,
looks for keys whose deadline is at or before its read time and proposes, for each, a
DEL entry with the value ``EXPIRED_ONLY``. Every node applies it at the entry's
timestamp (never below the leader's read time, so the key is expired then) and removes
the key only if it is still expired: a SET that reached the key between the leader's
choice and the entry keeps it (``state_machine.apply_write``).

Adaptive pace: every ``INTERVAL_S`` a tick proposes batches of up to ``BATCH`` keys. A
full batch means more may be waiting, so the next batch follows at once, until a batch
comes up short, the tick has used ``BUDGET_S`` of its own (synchronous) time, or
``MAX_PENDING`` entries are pending. Between batches the loop yields to the event loop,
so client commands run in between: a burst of expirations is cleared over a few ticks
at a bounded share of the leader's time, never ahead of the writes. A key is not
proposed again while its entry is pending. The scan walks the keys that have a deadline.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from miniredis.replication.node_log import Write
from miniredis.replication.state_machine import EXPIRED_ONLY

logger = logging.getLogger(__name__)

INTERVAL_S = 0.1
BATCH = 64
BUDGET_S = 0.01  # a tick's own time: at most ~10% of the leader's event loop
MAX_PENDING = 1024  # proposed and not applied yet


async def run(
    replicator: Any,
    interval_s: float = INTERVAL_S,
    batch: int = BATCH,
    budget_s: float = BUDGET_S,
    max_pending: int = MAX_PENDING,
) -> None:
    """Runs for the leader's term (the replicator cancels it when the term ends)."""
    store = replicator.node_log.store
    pending: set[bytes] = set()

    def done(key: bytes, future: asyncio.Future[Any]) -> None:
        pending.discard(key)
        if not future.cancelled():
            future.exception()  # retrieved: an abandoned entry's outcome needs no log line

    def propose_batch() -> bool:
        """Propose up to one batch; True if it was full (more may be waiting)."""
        room = min(batch, max_pending - len(pending))
        if room <= 0:
            return False
        found = store.expired_keys(store.read_time(), room + len(pending))
        keys = [k for k in found if k not in pending][:room]
        for key in keys:
            _, future, _ = replicator.propose(
                Write("DEL", key, EXPIRED_ONLY), speculative=replicator.speculative
            )
            pending.add(key)
            future.add_done_callback(lambda f, k=key: done(k, f))
        return len(keys) == room

    while True:
        await asyncio.sleep(interval_s)
        if not replicator.ready:
            continue
        used = 0.0
        while True:
            started = time.perf_counter()
            try:
                full = propose_batch()
            except Exception as exc:  # NotLeading, or a ledger failure (the node halts)
                logger.info("Background expiry stopped: %s", exc)
                return
            used += time.perf_counter() - started
            if not full or used >= budget_s:
                break
            await asyncio.sleep(0)  # client commands run between batches


__all__ = ["BATCH", "BUDGET_S", "INTERVAL_S", "MAX_PENDING", "run"]
