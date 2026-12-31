"""What a Raft leader replicates with (P5): moved out of ``raft.py``.

With a ``NodeLog`` attached (``RaftElection.node_log``, every Raft node), the
leader replicates through its log (``LogReplicator``), in quorum and in async
mode: two-phase leadership, the write gate opens once the term's NOOP is
applied. Without one (elections built without a node) it keeps the P4
``Replicator``, and the gate opens at once.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from miniredis.ledger import LedgerWriteError
from miniredis.replication.log_replicator import LogReplicator
from miniredis.replication.replicator import Replicator

if TYPE_CHECKING:
    from miniredis.election.raft import RaftElection

logger = logging.getLogger("miniredis.election.raft")


def uses_log(election: RaftElection) -> bool:
    return election.node_log is not None


def last_log_position(election: RaftElection) -> tuple[int, int]:
    """The voting rule's last log entry (§5.4.1)."""
    if uses_log(election):
        return election.node_log.last()
    progress = election._progress
    return progress.log_position() if progress is not None else (0, 0)


def start_replicating(election: RaftElection, term: int) -> None:
    """Install the new leader's replicator; open the write gate now, or (log) once
    the term's NOOP is applied."""
    progress = election._progress
    prev = progress.log_position() if progress is not None else (0, 0)
    targets, voters, to_node = election.replica_targets_for_promotion()
    targets += [t for t in election._extra_replica_targets if t not in targets]
    voters |= set(election._extra_replica_targets)
    common: dict[str, Any] = {
        "total_cluster_size": election._total_cluster_size,
        "write_mode": election._write_mode,
        "simulate_latency_ms": election._simulate_latency_ms,
        "write_gate": election._write_gate,
        "rpc_filter": election._rpc_filter,
        "epoch": term,
        "node_id": election._node_id,
        "lamport_clock": election._lamport_clock,
        "progress": progress,
        "target_to_node_id": to_node,
        "on_higher_epoch": election.observe_higher_epoch,
        "links": election._links,
        "voter_targets": voters,
    }
    if not uses_log(election):
        if progress is not None:
            progress.update_role_and_epoch("primary", term)
        election._dispatcher.set_replicator(
            Replicator(targets, prev_position=prev, **common) if targets else None
        )
        election._dispatcher.set_writes_enabled(True)  # the gate still checks the lease
        return

    def caught_up() -> None:
        if election.role == "primary" and election.core.term == term:
            if progress is not None:
                progress.update_role_and_epoch("primary", term)
            election._dispatcher.set_writes_enabled(True)

    snapshots = getattr(election, "compactor", None)  # P7: InstallSnapshot's source
    replicator = LogReplicator(election.node_log, targets, on_ready=caught_up, snapshots=snapshots, **common)
    election._dispatcher.set_replicator(replicator)
    try:
        replicator.start()
    except LedgerWriteError as exc:  # the ledger halts the node; it never serves writes
        logger.error("Node %s could not append its NOOP for term %s: %s", election._node_id, term, exc)
