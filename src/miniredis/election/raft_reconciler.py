"""Replica upkeep under Raft.

Raft decides who leads (heartbeats, votes, the lease), so unlike the Bully/Ring
``LeadershipReconciler`` this one never bootstraps, follows a surveyed leader or
starts an election. It only keeps a replica's state in line with the leader it
follows: on a new leader it points clock synchronization at it, then it compares
progress with that leader and re-synchronizes after a gap, a divergent history or
stalled lag (``LeadershipReconciler._repair_replica_state``).
"""

from __future__ import annotations

import logging

from miniredis.election.leadership import LeadershipReconciler, probe_peer_progress

logger = logging.getLogger(__name__)


class RaftReconciler(LeadershipReconciler):
    _synced_leader: str | None = None

    async def establish_initial_role(self, configured_role: str, poll_interval_seconds: float = 0.5) -> str:
        del configured_role, poll_interval_seconds
        return self._election.role

    async def reconcile_once(self) -> None:
        election = self._election
        if election.role == "primary":
            self._synced_leader = None
            self._reset_counters()
            return
        leader = election.current_primary_id
        peer = self._peers.get(leader) if leader and leader != self._node_id else None
        if peer is None:
            return
        if leader != self._synced_leader:
            self._reset_counters()
            if self._on_follow is not None:
                await self._on_follow(leader, peer)
            if not await self._state_syncer(peer.grpc_address):
                return  # retried on the next round
            self._synced_leader = leader
            return
        response = await probe_peer_progress(
            leader,
            peer.grpc_address,
            self._node_id,
            self._lamport_clock,
            self._probe_timeout_seconds,
            self._rpc_filter,
        )
        if response is None or response.role != "primary" or election.current_primary_id != leader:
            return
        if self._progress.snapshot().history_mismatch:
            logger.warning(
                "Node %s re-synchronizing from %s: its term does not continue our history",
                self._node_id,
                leader,
            )
            await self._state_syncer(peer.grpc_address)
            return
        await self._repair_replica_state(leader, response)
