"""The table of externally settable node options (CLI flag, TOML key, environment
variable), used by :mod:`miniredis.config`."""

from __future__ import annotations

import argparse
import math
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


def non_negative_finite_float(value: str) -> float:
    """Parse CLI float options that represent milliseconds."""
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("value must be a number") from exc
    if not math.isfinite(parsed) or parsed < 0:
        raise argparse.ArgumentTypeError("value must be finite and non-negative")
    return parsed


def finite_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("value must be a number") from exc
    if not math.isfinite(parsed):
        raise argparse.ArgumentTypeError("value must be finite")
    return parsed


@dataclass(frozen=True)
class Setting:
    """One externally settable option: its TOML/env key, CLI flag and value kind.

    kind: str | int | float | list | flag (store_true) | negated-flag (store_false
    under a "--no-..." flag) | bool (``--x`` / ``--no-x``). ``parse`` validates a
    scalar given as text.
    """

    key: str
    flag: str
    kind: str
    default: Any
    help: str
    choices: tuple[str, ...] | None = None
    parse: Callable[[str], Any] | None = None
    optional: bool = False  # None is a valid value (unset)


SETTINGS: tuple[Setting, ...] = (
    Setting("host", "--host", "str", "127.0.0.1", "TCP bind address"),
    Setting("port", "--port", "int", 6380, "TCP bind port"),
    Setting("grpc_port", "--grpc-port", "int", 6381, "gRPC bind port"),
    Setting(
        "role",
        "--role",
        "str",
        "primary",
        "Bootstrap hint: 'primary' may initialize a brand-new cluster. On restart the node "
        "discovers and follows the current leader instead of trusting this flag.",
        choices=("primary", "replica"),
    ),
    Setting("replica_of", "--replica-of", "list", [], "Replica gRPC targets (host:port)"),
    Setting(
        "node_id",
        "--node-id",
        "str",
        None,
        "Stable node identifier (defaults to host:grpc-port)",
        optional=True,
    ),
    Setting(
        "primary_address",
        "--primary-address",
        "str",
        None,
        "Primary gRPC address monitored by replicas",
        optional=True,
    ),
    Setting(
        "primary_node_id",
        "--primary-node-id",
        "str",
        None,
        "Stable id of the primary node monitored by replicas",
        optional=True,
    ),
    Setting(
        "peers", "--peer", "list", [], "Known peer in the form node_id,grpc_host:grpc_port,tcp_host:tcp_port"
    ),
    Setting(
        "write_mode",
        "--write-mode",
        "str",
        "quorum",
        "Primary write mode: fire-and-forget or quorum",
        choices=("async", "quorum"),
    ),
    Setting(
        "simulate_latency_ms",
        "--simulate-latency-ms",
        "float",
        0.0,
        "Per-replication-RPC artificial one-way latency in milliseconds",
        parse=non_negative_finite_float,
    ),
    Setting(
        "clock_skew_ms",
        "--clock-skew-ms",
        "float",
        0.0,
        "Simulated physical wall-clock skew for this node in milliseconds",
        parse=finite_float,
    ),
    Setting(
        "mutex_algo",
        "--mutex-algo",
        "str",
        "ricart-agrawala",
        "Distributed mutual exclusion algorithm: ricart-agrawala or centralized",
        choices=("ricart-agrawala", "centralized"),
    ),
    Setting(
        "election_algo",
        "--election-algo",
        "str",
        "raft",
        "Leader election: raft, or bully / ring (comparison modes, need lab_mode)",
        choices=("raft", "bully", "ring"),
    ),
    Setting("raft_heartbeat_ms", "--raft-heartbeat-ms", "int", 150, "Raft leader heartbeat interval H"),
    Setting(
        "raft_election_timeout_ms",
        "--raft-election-timeout-ms",
        "int",
        1500,
        "Raft minimum election timeout T_min (each timeout is drawn from [T_min, 2 T_min])",
    ),
    Setting(
        "raft_drift_margin_ms",
        "--raft-drift-margin-ms",
        "int",
        500,
        "Raft lease = T_min minus this margin (clock drift and scheduling delay); H must be at most lease/5",
    ),
    Setting(
        "raft_first_election_timeout_ms",
        "--raft-first-election-timeout-ms",
        "int",
        None,
        "The --role primary node's first Raft election timeout, drawn from [x, 2x] "
        "(default: 0.2-0.4 x T_min); a bias towards it leading a new cluster",
        optional=True,
    ),
    Setting(
        "read_consistency",
        "--read-consistency",
        "str",
        "lease",
        "P6 linearizable reads: lease (a leader serves under its lease, else ReadIndex) or "
        "readindex (always confirm leadership with a heartbeat round first)",
        choices=("lease", "readindex"),
    ),
    Setting(
        "follower_reads",
        "--follower-reads",
        "bool",
        True,
        "P6: a follower serves linearizable GET/EXISTS through a read index from the leader; "
        "--no-follower-reads redirects them to the leader (-LEADER) instead",
    ),
    Setting(
        "data_dir",
        "--data-dir",
        "str",
        None,
        "M20 ledger directory for this node (default: ./data/<node-id>); must not be shared between nodes",
        optional=True,
    ),
    Setting(
        "persistence",
        "--no-persistence",
        "negated-flag",
        True,
        "Disable the M20 ledger and keep data in memory only (pre-M20 behaviour)",
    ),
    Setting(
        "fsync_policy",
        "--fsync",
        "str",
        "always",
        "M20 durability policy: always (fsync before ack), batch (group fsync before ack), "
        "interval (ack after OS write, background fsync)",
        choices=("always", "batch", "interval"),
    ),
    Setting(
        "fsync_interval_ms",
        "--fsync-interval-ms",
        "int",
        None,
        "Group-commit window for 'batch' (default 2) or fsync period for 'interval' (default 1000)",
        optional=True,
    ),
    Setting(
        "ledger_segment_bytes",
        "--ledger-segment-bytes",
        "int",
        16 * 1024 * 1024,
        "P7: start a new ledger segment file at this size (compaction deletes whole old segments)",
    ),
    Setting(
        "snapshot_log_bytes",
        "--snapshot-log-bytes",
        "int",
        64 * 1024 * 1024,
        "P7: take a state snapshot once the ledger grew by this many bytes since the last one",
    ),
    Setting(
        "snapshot_log_entries",
        "--snapshot-log-entries",
        "int",
        100_000,
        "P7: take a state snapshot once this many entries were applied since the last one",
    ),
    Setting(
        "snapshot_trailing_entries",
        "--snapshot-trailing-entries",
        "int",
        1_000,
        "P7: applied entries kept in memory after a snapshot, so a slightly lagging follower "
        "gets AppendEntries instead of a whole snapshot",
    ),
    Setting(
        "snapshot_hold_ms",
        "--snapshot-hold-ms",
        "int",
        500,
        "P7: async mode: the longest a leader applies new writes at commit (not at append) so a "
        "snapshot captures committed state; then they are applied and the snapshot retried later",
    ),
    Setting(
        "seeds",
        "--seed",
        "list",
        [],
        "gRPC address (host:port) of a running member; with no --peer the node joins as a learner and is "
        "then promoted to voter",
    ),
    Setting("gossip_interval_ms", "--gossip-interval-ms", "int", 1000, "SWIM gossip probe interval"),
    Setting("suspicion_timeout_ms", "--suspicion-timeout-ms", "int", 5000, "SUSPECT -> DEAD after this long"),
    Setting(
        "enable_debug_commands",
        "--enable-debug-commands",
        "flag",
        False,
        "demo only: allow DEBUG CORRUPT/DROP, which change this node's store without replication or a "
        "ledger record",
    ),
    Setting(
        "txn_timeout_ms",
        "--txn-timeout-ms",
        "int",
        2000,
        "2PC: every participant must vote within this time, otherwise the transaction aborts",
    ),
    Setting(
        "shutdown_drain_ms",
        "--shutdown-drain-ms",
        "int",
        1500,
        "planned stop: refuse new writes and give the writes in flight up to this long to commit and be "
        "answered before the leader steps down (0: step down at once)",
    ),
    Setting(
        "max_writes_in_flight",
        "--max-writes-in-flight",
        "int",
        512,
        "admission control (Raft): the leader refuses new writes with -TRYAGAIN server busy while this "
        "many are appended and not yet answered (0: no bound); reads are not limited. Size it as the "
        "write ceiling x the queueing delay to allow (README, Admission control)",
    ),
    Setting(
        "advertise_host",
        "--advertise-host",
        "str",
        None,
        "host other members use to reach this node (default: --host, or the hostname when binding 0.0.0.0)",
        optional=True,
    ),
    Setting("snapshot_timeout_ms", "--snapshot-timeout-ms", "int", 5000, "M17 SNAPSHOT completion deadline"),
    Setting(
        "lab_mode",
        "--lab-mode",
        "bool",
        True,
        "Teaching mechanisms: Ricart-Agrawala LOCK/UNLOCK/FENCED_SET, SNAPSHOT, Cristian time sync, ring "
        "election, clock skew, simulated latency and Lamport event logs. --no-lab-mode turns them off "
        "(see miniredis.lab_mode)",
    ),
    Setting(
        "gc_freeze",
        "--gc-freeze",
        "bool",
        True,
        "P9: after loading its state (startup recovery, a snapshot install) the server process moves "
        "every object alive to the GC's permanent generation, so full collections skip it (1M keys: "
        "gen-2 pauses 59-124 ms to 6-7 ms). --no-gc-freeze turns it off",
    ),
)
