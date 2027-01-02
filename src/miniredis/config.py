"""Typed node configuration.

``NodeConfig`` holds everything needed to run one node and mirrors the CLI
flags of ``python -m miniredis.server``. Enumerated settings are ``Literal``
types, so a value outside the documented choices is a type error.

``load_config()`` builds it for the server with this precedence, per setting:
CLI flag > environment variable ``MINIREDIS_<FIELD>`` > ``--config`` TOML file >
default. List settings (peers, seeds, replica_of) are replaced, not merged, by a
higher source; in the environment their items are separated by ``;``.
"""

from __future__ import annotations

import argparse
import os
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from miniredis.config_settings import SETTINGS, Setting, finite_float, non_negative_finite_float

if TYPE_CHECKING:
    from miniredis.election.election import PeerEndpoint

__all__ = [
    "SETTINGS",
    "ConfigError",
    "NodeConfig",
    "Setting",
    "finite_float",
    "load_config",
    "non_negative_finite_float",
]

BootstrapRole = Literal["primary", "replica"]
WriteMode = Literal["async", "quorum"]
ElectionAlgo = Literal["raft", "bully", "ring"]
MutexAlgo = Literal["ricart-agrawala", "centralized"]
FsyncPolicy = Literal["always", "batch", "interval"]
ReadConsistency = Literal["lease", "readindex"]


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
    write_mode: WriteMode = "quorum"
    simulate_latency_ms: float = 0.0
    clock_skew_ms: float = 0.0
    mutex_algo: MutexAlgo = "ricart-agrawala"
    election_algo: ElectionAlgo = "raft"
    # Raft (P4): heartbeat H, minimum election timeout T_min, lease = T_min - margin.
    raft_heartbeat_ms: int = 150
    raft_election_timeout_ms: int = 1500
    raft_drift_margin_ms: int = 500
    # The --role primary node's first timeout, drawn from [x, 2x]; None: 20-40% of T_min.
    raft_first_election_timeout_ms: int | None = None
    # P6: linearizable reads; "lease" serves a leader's reads under its lease, else
    # ReadIndex; "readindex" always confirms leadership with a heartbeat round.
    read_consistency: ReadConsistency = "lease"
    follower_reads: bool = True  # P6: False redirects a follower's GET/EXISTS to the leader
    reconcile_interval_seconds: float = 1.0
    # Test hook for simulating network faults: (rpc_name, target_address) -> allowed.
    rpc_filter: Callable[[str, str], bool] | None = None
    # M20 persistence: None disables the ledger (in-memory only, as before).
    data_dir: str | None = None
    fsync_policy: FsyncPolicy = "always"
    fsync_interval_ms: int | None = None
    # P7: the ledger rotates segment files at this size; a Raft node snapshots its state
    # once the log grew by snapshot_log_bytes or snapshot_log_entries since the last one
    # and keeps snapshot_trailing_entries applied entries in memory for lagging followers.
    # An async leader holds early applies at most snapshot_hold_ms to snapshot committed state.
    ledger_segment_bytes: int = 16 * 1024 * 1024
    snapshot_log_bytes: int = 64 * 1024 * 1024
    snapshot_log_entries: int = 100_000
    snapshot_trailing_entries: int = 1_000
    snapshot_hold_ms: int = 500
    # M17 global snapshots
    snapshot_timeout_ms: int = 5000
    # Gossip membership. With seeds and no peers the node joins a running
    # cluster as a learner and asks the primary to promote it to voter.
    seeds: list[str] = field(default_factory=list)
    gossip_interval_ms: int = 1000
    suspicion_timeout_ms: int = 5000
    advertise_host: str | None = None  # address peers/clients use for this node
    txn_timeout_ms: int = 2000  # 2PC: votes must arrive within this time, else ABORT
    shutdown_drain_ms: int = 1500  # planned stop: writes in flight get this long to commit (P9)
    max_writes_in_flight: int = 512  # Raft admission control: refuse writes past this many (0: off)
    merkle_repair: bool = True  # anti-entropy: diff Merkle trees before falling back to a full snapshot
    enable_debug_commands: bool = False  # demo only: DEBUG CORRUPT/DROP change the local store
    lab_mode: bool = True  # teaching mechanisms on; see miniredis.lab_mode
    gc_freeze: bool = True  # P9 M2f: a server process freezes its loaded state (miniredis.gc_freeze)


# ──────────────────────────────────────────────────────────────────────
# Loading: CLI flag > MINIREDIS_<FIELD> environment variable > --config TOML > default
# ──────────────────────────────────────────────────────────────────────

ENV_PREFIX = "MINIREDIS_"
ENV_LIST_SEPARATOR = ";"  # --peer descriptors already contain commas


class ConfigError(ValueError):
    """A configuration value is invalid; the message names its source."""


_BY_KEY = {s.key: s for s in SETTINGS}


def build_parser() -> argparse.ArgumentParser:
    """The ``miniredis.server`` CLI. Every default is SUPPRESS, so only flags actually
    given appear in the result and lower-precedence sources can fill the rest."""
    parser = argparse.ArgumentParser(description="mini-redis node", argument_default=argparse.SUPPRESS)
    parser.add_argument(
        "--config", metavar="PATH", help="TOML file with node settings (keys as in examples/miniredis.toml)"
    )
    for s in SETTINGS:
        kwargs: dict[str, Any] = {"dest": s.key, "help": s.help}
        if s.kind == "flag":
            kwargs["action"] = "store_true"
        elif s.kind == "negated-flag":
            kwargs["action"] = "store_false"
        elif s.kind == "bool":
            kwargs["action"] = argparse.BooleanOptionalAction
        elif s.kind == "list":
            kwargs["action"] = "append"
            kwargs["metavar"] = s.flag.lstrip("-").replace("-", "_").upper()  # --peer PEER, as before
        else:
            kwargs["type"] = s.parse or {"int": int, "float": float, "str": str}[s.kind]
            if s.choices:
                kwargs["choices"] = list(s.choices)
        parser.add_argument(s.flag, **kwargs)
    return parser


def _from_text(s: Setting, text: str, source: str) -> Any:
    """Convert one environment-variable value."""
    if s.kind in ("flag", "negated-flag", "bool"):
        lowered = text.strip().lower()
        if lowered in ("1", "true", "yes", "on"):
            return True
        if lowered in ("0", "false", "no", "off"):
            return False
        raise ConfigError(f"{source}: expected true/false, got {text!r}")
    if s.kind == "list":
        return [item.strip() for item in text.split(ENV_LIST_SEPARATOR) if item.strip()]
    if s.optional and text == "":
        return None
    return _scalar(s, text, source)


def _scalar(s: Setting, value: Any, source: str) -> Any:
    if s.kind == "int":
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        if isinstance(value, str):
            try:
                return int(value)
            except ValueError:
                pass
        raise ConfigError(f"{source}: expected an integer, got {value!r}")
    if s.kind == "float":
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            raise ConfigError(f"{source}: expected a number, got {value!r}")
        assert s.parse is not None
        try:
            return s.parse(str(value))
        except argparse.ArgumentTypeError as exc:
            raise ConfigError(f"{source}: {exc}") from None
    if not isinstance(value, str):
        raise ConfigError(f"{source}: expected a string, got {value!r}")
    if s.choices and value not in s.choices:
        raise ConfigError(f"{source}: {value!r} is not one of {', '.join(s.choices)}")
    return value


def _from_toml_value(s: Setting, value: Any, source: str) -> Any:
    if s.kind in ("flag", "negated-flag", "bool"):
        if not isinstance(value, bool):
            raise ConfigError(f"{source}: expected true or false, got {value!r}")
        return value
    if s.kind == "list":
        if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
            raise ConfigError(f"{source}: expected a list of strings, got {value!r}")
        return list(value)
    return _scalar(s, value, source)


def read_toml(path: str) -> dict[str, Any]:
    """Settings from a TOML file; unknown keys are rejected."""
    try:
        with open(path, "rb") as fh:
            data = tomllib.load(fh)
    except OSError as exc:
        raise ConfigError(f"cannot read config file {path}: {exc.strerror or exc}") from None
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"{path}: invalid TOML: {exc}") from None
    unknown = sorted(set(data) - set(_BY_KEY))
    if unknown:
        raise ConfigError(f"{path}: unknown key(s): {', '.join(unknown)}")
    return {key: _from_toml_value(_BY_KEY[key], value, f"{path}: {key}") for key, value in data.items()}


def read_env(environ: Mapping[str, str]) -> dict[str, Any]:
    """Settings from MINIREDIS_<FIELD> variables. Other MINIREDIS_* names are ignored:
    the prefix is shared with test and tooling switches such as MINIREDIS_DOCKER_TESTS."""
    values: dict[str, Any] = {}
    for s in SETTINGS:
        name = ENV_PREFIX + s.key.upper()
        if name in environ:
            values[s.key] = _from_text(s, environ[name], name)
    return values


def parse_peer(descriptor: str) -> PeerEndpoint:
    from miniredis.election.election import PeerEndpoint

    try:
        node_id, grpc_address, tcp_address = descriptor.split(",", 2)
    except ValueError as exc:
        raise ValueError("--peer must use node_id,grpc_host:grpc_port,tcp_host:tcp_port") from exc
    return PeerEndpoint(node_id=node_id, grpc_address=grpc_address, tcp_address=tcp_address)


def resolve_settings(
    argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """Every setting after precedence: CLI > environment > TOML file > default."""
    cli = vars(build_parser().parse_args(argv))
    config_path = cli.pop("config", None)
    values: dict[str, Any] = {s.key: s.default for s in SETTINGS}
    if config_path:
        values.update(read_toml(config_path))
    values.update(read_env(os.environ if environ is None else environ))
    values.update(cli)
    return values


def node_config_from_settings(values: Mapping[str, Any]) -> NodeConfig:
    """Build NodeConfig as ``python -m miniredis.server`` always has: with persistence on
    and no data_dir, the ledger lives in ./data/<node-id or host_grpc-port>."""
    node_id, host, grpc_port = values["node_id"], values["host"], values["grpc_port"]
    data_dir = (
        None
        if not values["persistence"]
        else (values["data_dir"] or os.path.join("data", node_id or f"{host}_{grpc_port}".replace(":", "_")))
    )
    return NodeConfig(
        node_id=node_id,
        host=host,
        port=values["port"],
        grpc_port=grpc_port,
        role=values["role"],
        replica_of=list(values["replica_of"]),
        primary_address=values["primary_address"],
        primary_node_id=values["primary_node_id"],
        peers={peer.node_id: peer for peer in (parse_peer(d) for d in values["peers"])},
        write_mode=values["write_mode"],
        simulate_latency_ms=values["simulate_latency_ms"],
        clock_skew_ms=values["clock_skew_ms"],
        mutex_algo=values["mutex_algo"],
        election_algo=values["election_algo"],
        raft_heartbeat_ms=values["raft_heartbeat_ms"],
        raft_election_timeout_ms=values["raft_election_timeout_ms"],
        raft_drift_margin_ms=values["raft_drift_margin_ms"],
        raft_first_election_timeout_ms=values["raft_first_election_timeout_ms"],
        read_consistency=values["read_consistency"],
        follower_reads=values["follower_reads"],
        data_dir=data_dir,
        fsync_policy=values["fsync_policy"],
        fsync_interval_ms=values["fsync_interval_ms"],
        ledger_segment_bytes=values["ledger_segment_bytes"],
        snapshot_log_bytes=values["snapshot_log_bytes"],
        snapshot_log_entries=values["snapshot_log_entries"],
        snapshot_trailing_entries=values["snapshot_trailing_entries"],
        snapshot_hold_ms=values["snapshot_hold_ms"],
        snapshot_timeout_ms=values["snapshot_timeout_ms"],
        seeds=list(values["seeds"]),
        gossip_interval_ms=values["gossip_interval_ms"],
        suspicion_timeout_ms=values["suspicion_timeout_ms"],
        advertise_host=values["advertise_host"],
        txn_timeout_ms=values["txn_timeout_ms"],
        shutdown_drain_ms=values["shutdown_drain_ms"],
        max_writes_in_flight=values["max_writes_in_flight"],
        enable_debug_commands=values["enable_debug_commands"],
        lab_mode=values["lab_mode"],
        gc_freeze=values["gc_freeze"],
    )


def load_config(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> NodeConfig:
    """NodeConfig for ``python -m miniredis.server`` (argv defaults to sys.argv[1:])."""
    from miniredis.lab_mode import check_config

    config = node_config_from_settings(resolve_settings(argv, environ))
    check_config(config)
    check_raft_timings(config)
    return config


def check_raft_timings(config: NodeConfig) -> None:
    """The lease is safe only with H <= L/5 and 0 < margin < T_min (see raft_core); a
    first election timeout, when set, is positive."""
    from miniredis.election.factory import raft_timings

    for name in ("ledger_segment_bytes", "snapshot_log_bytes", "snapshot_log_entries"):
        if getattr(config, name) <= 0:
            raise ConfigError(f"{name} must be positive")
    if config.snapshot_trailing_entries < 0:
        raise ConfigError("snapshot_trailing_entries must not be negative")
    from miniredis.replication.replicator import WRITE_TIMEOUT_SECONDS

    if not 0 < config.snapshot_hold_ms < WRITE_TIMEOUT_SECONDS * 1000:
        raise ConfigError(
            f"snapshot_hold_ms must be positive and below the write timeout ({WRITE_TIMEOUT_SECONDS * 1000:g} ms):"
            " held async writes are answered when the hold ends"
        )
    first = config.raft_first_election_timeout_ms
    if first is not None and first <= 0:
        raise ConfigError("raft timings: the first election timeout must be positive")
    try:
        raft_timings(config)
    except ValueError as exc:
        raise ConfigError(f"raft timings: {exc}") from None
