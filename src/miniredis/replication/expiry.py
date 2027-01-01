"""Background expiry under Raft (P9): only the leader removes expired keys, through the log.

A key whose deadline has passed reads as absent on every node at once (``Store``
reads), but it stays in memory until something removes it. No replica removes a key on
its own clock: that would be a change made outside the log, at a different moment on
each node. Instead the leader, while it leads and is ready, looks every ``INTERVAL_S``
for keys whose deadline is at or before its read time and proposes, for each, a DEL
entry with the value ``EXPIRED_ONLY``. Every node applies it at the entry's timestamp
(never below the leader's read time, so the key is expired then) and removes the key
only if it is still expired: a SET that reached the key between the leader's choice and
the entry keeps it (``state_machine.apply_write``).

At most ``BATCH`` keys are proposed per round, and a key is not proposed again while
its entry is pending. The scan walks the keys that have a deadline.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from miniredis.replication.node_log import Write
from miniredis.replication.state_machine import EXPIRED_ONLY

logger = logging.getLogger(__name__)

INTERVAL_S = 0.1
BATCH = 64


async def run(replicator: Any, interval_s: float = INTERVAL_S, batch: int = BATCH) -> None:
    """Runs for the leader's term (the replicator cancels it when the term ends)."""
    store = replicator.node_log.store
    pending: set[bytes] = set()

    def done(key: bytes, future: asyncio.Future[Any]) -> None:
        pending.discard(key)
        if not future.cancelled():
            future.exception()  # retrieved: an abandoned entry's outcome needs no log line

    while True:
        await asyncio.sleep(interval_s)
        if not replicator.ready:
            continue
        keys = [k for k in store.expired_keys(store.read_time(), batch + len(pending)) if k not in pending]
        for key in keys[:batch]:
            try:
                _, future, _ = replicator.propose(
                    Write("DEL", key, EXPIRED_ONLY), speculative=replicator.speculative
                )
            except Exception as exc:  # NotLeading, or a ledger failure (the node halts)
                logger.info("Background expiry stopped: %s", exc)
                return
            pending.add(key)
            future.add_done_callback(lambda f, k=key: done(k, f))


__all__ = ["BATCH", "INTERVAL_S", "run"]
