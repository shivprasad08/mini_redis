"""Replica upkeep under Raft.

Raft decides who leads (heartbeats, votes, the lease), so unlike the Bully/Ring
``LeadershipReconciler`` this one never bootstraps, follows a surveyed leader or
starts an election. On a new leader it points clock synchronization at it; a
non-voter that knows no leader looks for one.

It never re-synchronizes state: the leader's AppendEntries repair a follower's log,
and a follower that needs entries the leader compacted (or whose store holds entries
its log lost) gets the leader's snapshot through InstallSnapshot (P7). A snapshot
pulled any other way could drop entries this follower acknowledged, which the
leader may count towards a commit.
"""

from __future__ import annotations

import asyncio

from miniredis.election.leadership import LeadershipReconciler, probe_peer_progress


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
            self._synced_leader = leader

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
