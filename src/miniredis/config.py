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
import math
import os
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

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


# ──────────────────────────────────────────────────────────────────────
# Loading: CLI flag > MINIREDIS_<FIELD> environment variable > --config TOML > default
# ──────────────────────────────────────────────────────────────────────

ENV_PREFIX = "MINIREDIS_"
ENV_LIST_SEPARATOR = ";"  # --peer descriptors already contain commas


class ConfigError(ValueError):
    """A configuration value is invalid; the message names its source."""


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
    under a "--no-..." flag). ``parse`` validates a scalar given as text.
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
        "async",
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
        "bully",
        "Distributed leader election algorithm: bully or ring (M18)",
        choices=("bully", "ring"),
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
        "advertise_host",
        "--advertise-host",
        "str",
        None,
        "host other members use to reach this node (default: --host, or the hostname when binding 0.0.0.0)",
        optional=True,
    ),
    Setting("snapshot_timeout_ms", "--snapshot-timeout-ms", "int", 5000, "M17 SNAPSHOT completion deadline"),
)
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
    if s.kind in ("flag", "negated-flag"):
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
    if s.kind in ("flag", "negated-flag"):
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
        data_dir=data_dir,
        fsync_policy=values["fsync_policy"],
        fsync_interval_ms=values["fsync_interval_ms"],
        snapshot_timeout_ms=values["snapshot_timeout_ms"],
        seeds=list(values["seeds"]),
        gossip_interval_ms=values["gossip_interval_ms"],
        suspicion_timeout_ms=values["suspicion_timeout_ms"],
        advertise_host=values["advertise_host"],
        txn_timeout_ms=values["txn_timeout_ms"],
        enable_debug_commands=values["enable_debug_commands"],
    )


def load_config(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> NodeConfig:
    """NodeConfig for ``python -m miniredis.server`` (argv defaults to sys.argv[1:])."""
    return node_config_from_settings(resolve_settings(argv, environ))
