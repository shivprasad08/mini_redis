"""Wiring a node's Raft log (P5): kept out of ``node.py``, which is at its size budget.

``attach_node_log`` gives a Raft node its ``NodeLog`` (the follower's AppendEntries
servicer and the leader's ``LogReplicator`` share it) and its linearizable reads
(``RaftReads``, P6); ``recover`` replays the
ledger at startup: committed entries into the store, the uncommitted tail into
the log, and only committed records to the transaction manager; ``guarded_repair``
is REPAIR under the log: a re-sync replaces the log, so only a pending one runs
(the leader asked for it, or this node's own early-applied entries were truncated);
any other would drop entries this node acknowledged and the leader may count.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from miniredis import fail_stop
from miniredis.election.raft import RaftElection
from miniredis.election.raft_reads import RaftReads
from miniredis.ledger import LedgerRecord
from miniredis.ledger_replay import replay_log
from miniredis.redirect import LeaderHint
from miniredis.replication.node_log import NodeLog


def attach_node_log(node: Any) -> None:
    node.replica_servicer.attach_txn_manager(node.txn)
    if not isinstance(node.election, RaftElection):
        return  # Bully and Ring keep the P4 Replicator
    log = NodeLog(node.store, node.progress, node.ledger, node.node_id)
    log.txn_manager = node.txn
    log.on_safety_violation = lambda reason: fail_stop.halt(node, reason, cause="log safety check failed")
    node.replica_servicer.attach_node_log(log)
    node.election.node_log = log
    election = node.election
    hint = LeaderHint(node.node_id, lambda: (election.current_primary_id, election.current_primary_address))
    node.dispatcher.write_path.leader_hint = hint  # P6: -LEADER / -TRYAGAIN instead of "not primary"
    reads = RaftReads(
        election,
        log,
        consistency=node._config.read_consistency,
        redirect=None if node._config.follower_reads else hint.reply,
    )
    election.reads = reads
    node.dispatcher.set_reads(reads)  # P6: linearizable GET and EXISTS


REPAIR_NOT_PENDING = (
    "the Raft log keeps this replica in sync; a re-sync runs only when the leader requests one "
    "(none is pending)"
)


def guarded_repair(node: Any) -> Callable[[], Awaitable[tuple[bool, dict[str, Any]]]]:
    async def repair() -> tuple[bool, dict[str, Any]]:
        log_node = getattr(node.election, "node_log", None) is not None
        if log_node and node.election.role != "primary" and not node.progress.snapshot().history_mismatch:
            return False, {"error": REPAIR_NOT_PENDING}
        return await node.repair_now()

    return repair


def recover(node: Any, records: list[LedgerRecord]) -> tuple[int, int]:
    """Replay *records* (the opened ledger); returns the last applied position."""
    result = replay_log(records, node.store, node.progress)
    node.txn.restore(result.committed)  # prepared transactions keep their keys locked
    log = getattr(node.election, "node_log", None)
    if log is not None:
        log.load(result.position, result.uncommitted)
    return result.position
