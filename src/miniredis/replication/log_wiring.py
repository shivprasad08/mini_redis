"""Wiring a node's Raft log (P5): kept out of ``node.py``, which is at its size budget.

``attach_node_log`` gives a Raft node its ``NodeLog`` (the follower's AppendEntries
servicer and the leader's ``LogReplicator`` share it); ``recover`` replays the
ledger at startup: committed entries into the store, the uncommitted tail into
the log, and only committed records to the transaction manager.
"""

from __future__ import annotations

from typing import Any

from miniredis.election.raft import RaftElection
from miniredis.ledger import LedgerRecord
from miniredis.ledger_replay import replay_log
from miniredis.replication.node_log import NodeLog


def attach_node_log(node: Any) -> None:
    node.replica_servicer.attach_txn_manager(node.txn)
    if not isinstance(node.election, RaftElection):
        return  # Bully and Ring keep the P4 Replicator
    log = NodeLog(node.store, node.progress, node.ledger, node.node_id)
    log.txn_manager = node.txn
    node.replica_servicer.attach_node_log(log)
    node.election.node_log = log


def recover(node: Any, records: list[LedgerRecord]) -> tuple[int, int]:
    """Replay *records* (the opened ledger); returns the last applied position."""
    result = replay_log(records, node.store, node.progress)
    node.txn.restore(result.committed)  # prepared transactions keep their keys locked
    log = getattr(node.election, "node_log", None)
    if log is not None:
        log.load(result.position, result.uncommitted)
    return result.position
