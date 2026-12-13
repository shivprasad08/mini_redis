"""Typed node configuration.

``NodeConfig`` holds everything needed to run one node and mirrors the CLI
flags of ``python -m miniredis.server``. Enumerated settings are ``Literal``
types, so a value outside the documented choices is a type error.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from miniredis.election.election import PeerEndpoint

BootstrapRole = Literal["primary", "replica"]
WriteMode = Literal["async", "quorum"]
ElectionAlgo = Literal["bully", "ring"]
MutexAlgo = Literal["ricart-agrawala", "centralized"]
FsyncPolicy = Literal["always", "batch", "interval"]


@dataclass
class NodeConfig:
    """Everything needed to run one node (mirrors the CLI flags)."""

    node_id: str | None = None
    host: str = "127.0.0.1"
    port: int = 6380
    grpc_port: int = 6381
    role: BootstrapRole = "primary"  # bootstrap hint only — see miniredis.node
    replica_of: list[str] = field(default_factory=list)
    primary_address: str | None = None
    primary_node_id: str | None = None
    peers: dict[str, PeerEndpoint] = field(default_factory=dict)
    write_mode: WriteMode = "async"
    simulate_latency_ms: float = 0.0
    clock_skew_ms: float = 0.0
    mutex_algo: MutexAlgo = "ricart-agrawala"
    election_algo: ElectionAlgo = "bully"
    reconcile_interval_seconds: float = 1.0
    # Test hook for simulating network faults: (rpc_name, target_address) -> allowed.
    rpc_filter: Callable[[str, str], bool] | None = None
    # M20 persistence: None disables the ledger (in-memory only, as before).
    data_dir: str | None = None
    fsync_policy: FsyncPolicy = "always"
    fsync_interval_ms: int | None = None
    # M17 global snapshots
    snapshot_timeout_ms: int = 5000
    # Gossip membership. With seeds and no peers the node joins a running
    # cluster as a learner and asks the primary to promote it to voter.
    seeds: list[str] = field(default_factory=list)
    gossip_interval_ms: int = 1000
    suspicion_timeout_ms: int = 5000
    advertise_host: str | None = None  # address peers/clients use for this node
    txn_timeout_ms: int = 2000  # 2PC: votes must arrive within this time, else ABORT
    merkle_repair: bool = True  # anti-entropy: diff Merkle trees before falling back to a full snapshot
    enable_debug_commands: bool = False  # demo only: DEBUG CORRUPT/DROP change the local store
