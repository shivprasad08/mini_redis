"""Wiring a node's Raft log (P5): kept out of ``node.py``, which is at its size budget.

``attach_node_log`` gives a Raft node its ``NodeLog`` (the follower's AppendEntries
servicer and the leader's ``LogReplicator`` share it), its linearizable reads
(``RaftReads``, P6) and its snapshots and log compaction (``compaction.Compactor``,
P7); ``open_ledger`` and ``recover`` rebuild the state at startup: the newest usable
snapshot, then the ledger after it: committed entries into the store, the uncommitted
tail into the log, and only committed records to the transaction manager; ``guarded_repair``
is REPAIR under the log: a re-sync replaces the log, so only a pending one runs
(the leader asked for it, or this node's own early-applied entries were truncated);
any other would drop entries this node acknowledged and the leader may count.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from miniredis import fail_stop
from miniredis.compaction import Compactor, Thresholds
from miniredis.election.raft import RaftElection
from miniredis.election.raft_reads import RaftReads
from miniredis.ledger import LedgerCorruptionError, LedgerRecord
from miniredis.ledger_replay import replay_log
from miniredis.membership.config import VoterConfig
from miniredis.redirect import LeaderHint
from miniredis.replication.node_log import NodeLog
from miniredis.state_snapshot import StateMachine
from miniredis.state_snapshot_files import SnapshotFiles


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
    node.compactor = _compactor(node, log)


def _compactor(node: Any, log: NodeLog) -> Compactor:
    config = node._config
    adopting: set[asyncio.Task[Any]] = set()

    def adopt(data: dict[str, Any]) -> None:
        """A snapshot's configuration, if newer than this node's (not on the log until P8)."""
        snapshot_config = VoterConfig.from_json(data)
        if snapshot_config.version > node.membership.config.version:
            task = asyncio.get_running_loop().create_task(node.membership.adopt(snapshot_config, "snapshot"))
            adopting.add(task)
            task.add_done_callback(adopting.discard)

    machine = StateMachine(
        node.store, node.progress, node.txn.participant, lambda: node.membership.config, adopt
    )
    compactor = Compactor(
        log,
        machine,
        SnapshotFiles(config.data_dir if node.ledger is not None else None),
        node.ledger,
        Thresholds(
            config.snapshot_log_bytes,
            config.snapshot_log_entries,
            config.snapshot_trailing_entries,
            config.snapshot_hold_ms / 1000,
        ),
        node.node_id,
    )
    log.on_applied_entries = compactor.on_applied
    if node.ledger is not None:
        node.ledger.anchor = compactor.anchor
    return compactor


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


def open_ledger(node: Any) -> list[LedgerRecord]:
    """Open the ledger (a Raft node: anchored on its snapshots, P7)."""
    compactor: Compactor | None = getattr(node, "compactor", None)
    return compactor.open_ledger() if compactor is not None else list(node.ledger.open())


def recover(node: Any, records: list[LedgerRecord]) -> tuple[int, int]:
    """Restore the newest usable snapshot, then replay *records* after it (the opened
    ledger); returns the last applied position."""
    compactor: Compactor | None = getattr(node, "compactor", None)
    restored = compactor.restore(records) if compactor is not None else None
    if restored is None:
        if node.ledger.opened is not None and node.ledger.opened.first_record > 0:
            raise LedgerCorruptionError(0, "the ledger starts after genesis but this node keeps no snapshots")
        result = replay_log(records, node.store, node.progress)
    else:
        snap = restored.snapshot
        result = replay_log(
            restored.after,
            node.store,
            node.progress,
            start=snap.position,
            pending=restored.pending,
            applied_txns={t.txid for t in snap.txns if t.applied},
        )
    node.txn.restore(result.committed)  # prepared transactions keep their keys locked
    log = getattr(node.election, "node_log", None)
    if log is not None:
        log.load(result.position, result.uncommitted)
    return result.position
