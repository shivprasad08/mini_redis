"""Replica upkeep under Raft.

Raft decides who leads (heartbeats, votes, the lease), so unlike the Bully/Ring
``LeadershipReconciler`` this one never bootstraps, follows a surveyed leader or
starts an election. It only keeps a replica's state in line with the leader it
follows: on a new leader it points clock synchronization at it, then it compares
progress with that leader and re-synchronizes after a gap, a divergent history or
stalled lag (``LeadershipReconciler._repair_replica_state``).

With the Raft log (P5, ``raft_leader.uses_log``) the leader's AppendEntries repair a
follower's log, so a new leader needs no snapshot and lag needs no repair: a replica
re-synchronizes only when the leader asks for a snapshot (``install_snapshot`` sets
the history-mismatch flag). A snapshot taken any other way could drop entries this
follower acknowledged, which the leader may count towards a commit.
"""

from __future__ import annotations

import asyncio
import logging

from miniredis.election.leadership import LeadershipReconciler, probe_peer_progress
from miniredis.election.raft_leader import uses_log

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
            if not election.core.is_voter():
                await self._discover_leader()
            return
        if leader != self._synced_leader:
            self._reset_counters()
            if self._on_follow is not None:
                await self._on_follow(leader, peer)
            if not uses_log(election) and not await self._state_syncer(peer.grpc_address):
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
        if not uses_log(election):
            await self._repair_replica_state(leader, response)

    async def _discover_leader(self) -> None:
        """Follow the primary with the highest term among the peers that answer."""
        peers = dict(self._peers)
        replies = await asyncio.gather(
            *(
                probe_peer_progress(
                    pid,
                    peer.grpc_address,
                    self._node_id,
                    self._lamport_clock,
                    self._probe_timeout_seconds,
                    self._rpc_filter,
                )
                for pid, peer in peers.items()
            )
        )
        leaders = [(r.term, pid) for pid, r in zip(peers, replies, strict=True) if r and r.role == "primary"]
        if leaders:
            term, leader = max(leaders)
            await self._election.learn_leader(leader, term)
