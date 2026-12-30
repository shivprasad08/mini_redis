"""Builds the configured election for a node: Raft (default from P4), or the
Bully and Ring comparison modes (M18)."""

from __future__ import annotations

import random
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from miniredis.election.raft_core import RaftTimings

if TYPE_CHECKING:
    from miniredis.config import NodeConfig
    from miniredis.election.election import BullyElection
    from miniredis.election.raft import RaftElection
    from miniredis.election.ring import RingElection

    Election = BullyElection | RingElection | RaftElection

# The --role primary node's first election timeout: a bias towards node-a leading
# a new cluster, never a guarantee (tests wait for an elected leader).
PRIMARY_FIRST_TIMEOUT_FRACTION = (0.2, 0.4)


def raft_timings(config: NodeConfig) -> RaftTimings:
    t_min = config.raft_election_timeout_ms / 1000.0
    low, high = PRIMARY_FIRST_TIMEOUT_FRACTION
    if config.raft_first_election_timeout_ms is not None:  # set explicitly: [x, 2x]
        first = config.raft_first_election_timeout_ms / 1000.0
        low, high = first / t_min, 2 * first / t_min
    timings = RaftTimings(
        heartbeat_s=config.raft_heartbeat_ms / 1000.0,
        election_timeout_s=t_min,
        drift_margin_s=config.raft_drift_margin_ms / 1000.0,
        first_timeout_s=(t_min * low, t_min * high) if config.role == "primary" else None,
    )
    timings.check()
    return timings


def build_election(
    config: NodeConfig,
    *,
    node_id: str,
    tcp_address: str,
    grpc_address: str,
    peers: Mapping[str, Any],
    dispatcher: Any,
    total_cluster_size: int,
    write_gate: Any,
    lamport_clock: Any,
    progress: Any,
    lock_manager: Any,
    extra_replica_targets: Sequence[str],
    rng: Callable[[], random.Random] = random.Random,
) -> Election:
    common: dict[str, Any] = dict(
        node_id=node_id,
        tcp_address=tcp_address,
        grpc_address=grpc_address,
        peers=peers,
        dispatcher=dispatcher,
        total_cluster_size=total_cluster_size,
        failure_detector=None,
        write_gate=write_gate,
        role="replica",  # joining; never the configured role (see miniredis.node)
        write_mode=config.write_mode,
        rpc_filter=config.rpc_filter,
        simulate_latency_ms=config.simulate_latency_ms,
        lamport_clock=lamport_clock,
        progress=progress,
        lock_manager=lock_manager,
        extra_replica_targets=extra_replica_targets,
    )
    if config.election_algo == "raft":
        from miniredis.election.raft import RaftElection
        from miniredis.election.raft_state import RaftStateStore

        return RaftElection(
            **common,
            timings=raft_timings(config),
            state_store=RaftStateStore(config.data_dir),
            rng=rng(),
        )
    if config.election_algo == "ring":
        from miniredis.election.ring import RingElection

        return RingElection(**common)
    from miniredis.election.election import BullyElection

    return BullyElection(**common)
