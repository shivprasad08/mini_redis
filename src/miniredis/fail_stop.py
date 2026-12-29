"""Fail-stop on a ledger failure (or a broken log safety invariant): the node halts until restarted.

Once the ledger cannot make a write durable (a failed fsync or write), what is on
disk is uncertain: the OS may have dropped the unsynced pages. So the node stops
serving at once instead of guessing:

* every later client command is refused with ``-ERR node halted: ...``, reads too
  (the node's state may include writes that will not survive), ROLE excepted;
* writes are disabled and the write path refuses before replicating anything;
* a leader steps down, and under Raft the node never campaigns again, so another
  node takes over. Until the restart it behaves as crashed for Raft: it refuses
  AppendEntries (before touching its log), votes, pre-votes and heartbeats, so it
  never counts toward a commit or an election on state it may not have made
  durable; the other nodes elect and commit without it. (Bully and Ring, the lab
  modes, step down but may elect the node again.)

Recovery is only by restart: the node replays its ledger (what is on disk) and
rejoins as a replica, catching up from the leader.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

logger = logging.getLogger(__name__)

HALTED = "ERR node halted: ledger failed ({reason}); restart required"


def install(node: Any) -> None:
    """Halt *node* when its ledger fails (nothing to do without a data directory)."""
    if node.ledger is not None:
        node.ledger.set_failure_listener(lambda reason: halt(node, reason))


def halt(node: Any, reason: str, cause: str = "ledger failed") -> None:
    """Synchronous: no command is served and nothing is replicated after this returns.
    *cause* is a ledger failure, or a broken log safety invariant (``NodeLog``)."""
    if node.dispatcher.halted is not None:
        return
    logger.error("Node %s halting until restart: %s: %s", node.node_id, cause, reason)
    node.dispatcher.halt(f"ERR node halted: {cause} ({reason}); restart required")
    node.dispatcher.set_writes_enabled(False)
    election = node.election
    node_log = getattr(election, "node_log", None)
    if node_log is not None:
        node_log.halted = f"{cause}: {reason}"  # Raft: AppendEntries is refused from now on
    core = getattr(election, "core", None)
    if core is not None and hasattr(core, "halt"):
        core.halt(time.monotonic(), f"{cause}: {reason}")  # Raft: never campaign again
    # The rest of stepping down (closing the replicator, following the new leader) awaits.
    node.fail_stop_task = asyncio.get_running_loop().create_task(election.step_down(f"{cause}: {reason}"))
