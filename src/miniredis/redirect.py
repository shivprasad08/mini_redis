"""Leader redirects (P6): what a Raft node that is not the ready leader answers to a
command only the leader serves (writes, STALENESS, and GET/EXISTS when follower reads
are off).

* ``-LEADER <node-id> <host:port>``: the leader this node follows and its client
  address; nothing was applied, the client sends the command there.
* ``-TRYAGAIN no leader elected yet``: this node knows no leader (an election is
  running, or it is cut off); nothing was applied, the client retries later.
* ``-TRYAGAIN leader not ready yet``: this node was just elected and its term's first
  entry (the NOOP) is not applied yet; nothing was applied, retry shortly.
* ``-TRYAGAIN node is shutting down``: this node leads but is stopping (its write path
  is already gone); nothing was applied, a new leader follows.
* ``-TRYAGAIN server busy, too many writes in flight``: this node leads but already has
  ``max_writes_in_flight`` writes appended and not answered (admission control, P9);
  nothing was applied, retry after a backoff. Reads are still served.
* ``-TRYAGAIN key 'k' is committed by transaction <txid> and not applied on <node> yet``
  (2PC, any node): a committed transaction keeps its keys locked on a node until that
  node applies its ``TXN`` entry, which can trail the client's reply by a replication
  round trip. Nothing was applied; retry (a follow-up EXEC on the same keys gets it as
  ``-TRYAGAIN transaction <txid> not committed: key ...``).

Not ``MOVED``, which in Redis Cluster means a slot redirect. Installed only on nodes
that replicate through the Raft log (``replication.log_wiring``); Bully and Ring nodes
answer ``-ERR node is not primary`` as before.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

NO_LEADER = "TRYAGAIN no leader elected yet"
NOT_READY = "TRYAGAIN leader not ready yet"
STOPPING = "TRYAGAIN node is shutting down"
BUSY = "TRYAGAIN server busy, too many writes in flight"
LEADER = "LEADER"
APPLYING = "and not applied on"  # the 2PC refusal below: the client keeps its leader


def not_applied_yet(key: bytes, txid: str, where: str) -> str:
    """The refusal for a key a COMMITTED transaction still locks until its TXN entry is
    applied *where* (error text without '-')."""
    name = key.decode("utf-8", errors="replace")
    return f"TRYAGAIN key '{name}' is committed by transaction {txid} {APPLYING} {where} yet"


@dataclass
class LeaderHint:
    node_id: str
    leader: Callable[[], tuple[str, str]]  # (leader id or "", its client address or "")
    stopping: bool = False  # set by shutdown when it takes the write path away

    def current(self) -> tuple[str | None, str | None]:
        """The leader this node knows (ROLE ``leader_id`` / ``leader_address``)."""
        leader, address = self.leader()
        return (leader or None, address or None)

    def reply(self) -> str:
        """The error (without '-') for a command only the leader serves."""
        leader, address = self.leader()
        if not leader:
            return NO_LEADER
        if leader == self.node_id:
            return STOPPING if self.stopping else NOT_READY
        if not address:
            return f"TRYAGAIN leader {leader} has no known client address"
        return f"{LEADER} {leader} {address}"


def parse_leader(message: str) -> tuple[str, str] | None:
    """``(node_id, address)`` from a ``LEADER <node-id> <host:port>`` error, else None."""
    parts = message.split()
    if len(parts) == 3 and parts[0] == LEADER and ":" in parts[2]:
        return parts[1], parts[2]
    return None
