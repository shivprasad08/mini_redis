"""Configuration loading: precedence, validation and the shipped examples."""

from __future__ import annotations

import dataclasses
import os
from pathlib import Path

import pytest

from miniredis.config import SETTINGS, ConfigError, NodeConfig, load_config

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


def toml(tmp_path: Path, text: str) -> str:
    path = tmp_path / "node.toml"
    path.write_text(text, encoding="utf-8")
    return str(path)


def load(argv: list[str] | None = None, env: dict[str, str] | None = None) -> NodeConfig:
    return load_config(argv or [], environ=env or {})


# ── defaults and precedence ─────────────────────────────────────────────────


def test_defaults_match_the_cli_defaults() -> None:
    config = load()
    assert (config.host, config.port, config.grpc_port, config.role) == ("127.0.0.1", 6380, 6381, "primary")
    assert (config.write_mode, config.election_algo, config.mutex_algo) == (
        "async",
        "bully",
        "ricart-agrawala",
    )
    assert config.data_dir == os.path.join("data", "127.0.0.1_6381")
    assert config.peers == {} and config.seeds == [] and config.replica_of == []


def test_scalar_precedence_cli_over_env_over_toml_over_default(tmp_path: Path) -> None:
    path = toml(tmp_path, "port = 7000\n")
    env = {"MINIREDIS_PORT": "8000"}
    assert load(["--config", path, "--port", "9000"], env).port == 9000
    assert load(["--config", path], env).port == 8000
    assert load(["--config", path]).port == 7000
    assert load().port == 6380


def test_each_source_only_overrides_the_keys_it_sets(tmp_path: Path) -> None:
    path = toml(tmp_path, 'write_mode = "quorum"\nport = 7000\n')
    config = load(["--config", path, "--grpc-port", "7001"], {"MINIREDIS_ELECTION_ALGO": "ring"})
    assert (config.write_mode, config.port, config.grpc_port, config.election_algo) == (
        "quorum",
        7000,
        7001,
        "ring",
    )


def test_lists_are_replaced_not_merged(tmp_path: Path) -> None:
    path = toml(tmp_path, 'peers = ["a,h:1,h:2"]\nseeds = ["s1:1"]\n')
    env = {"MINIREDIS_PEERS": "b,h:3,h:4;c,h:5,h:6"}
    assert list(load(["--config", path]).peers) == ["a"]
    assert list(load(["--config", path], env).peers) == ["b", "c"]
    assert list(load(["--config", path, "--peer", "d,h:7,h:8"], env).peers) == ["d"]
    assert load(["--config", path]).seeds == ["s1:1"]


def test_env_lists_use_semicolons_and_ignore_blanks() -> None:
    config = load(env={"MINIREDIS_PEERS": " b,h:3,h:4 ; ;c,h:5,h:6; ", "MINIREDIS_SEEDS": "x:1;y:2"})
    assert config.peers["b"].grpc_address == "h:3" and config.peers["c"].tcp_address == "h:6"
    assert config.seeds == ["x:1", "y:2"]


@pytest.mark.parametrize(
    "text,expected", [("1", True), ("TRUE", True), ("yes", True), ("off", False), ("0", False)]
)
def test_env_booleans(text: str, expected: bool) -> None:
    assert load(env={"MINIREDIS_ENABLE_DEBUG_COMMANDS": text}).enable_debug_commands is expected


def test_persistence_can_be_disabled_from_each_source(tmp_path: Path) -> None:
    assert load(["--no-persistence"]).data_dir is None
    assert load(env={"MINIREDIS_PERSISTENCE": "false"}).data_dir is None
    assert load(["--config", toml(tmp_path, "persistence = false\n")]).data_dir is None
    # A higher source turns it back on.
    path = toml(tmp_path, "persistence = false\n")
    assert load(["--config", path], {"MINIREDIS_PERSISTENCE": "true"}).data_dir is not None


def test_data_dir_default_follows_node_id_and_explicit_value_wins() -> None:
    assert load(["--node-id", "node-a"]).data_dir == os.path.join("data", "node-a")
    assert load(env={"MINIREDIS_DATA_DIR": "/var/lib/n1"}).data_dir == "/var/lib/n1"


def test_optional_int_can_be_unset_from_env() -> None:
    assert load(env={"MINIREDIS_FSYNC_INTERVAL_MS": ""}).fsync_interval_ms is None
    assert load(env={"MINIREDIS_FSYNC_INTERVAL_MS": "250"}).fsync_interval_ms == 250


# ── validation ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "body,message",
    [
        ('write_mode = "fast"\n', "write_mode: 'fast' is not one of async, quorum"),
        ('port = "x"\n', "port: expected an integer"),
        ("port = 1.5\n", "port: expected an integer"),
        ("port = true\n", "port: expected an integer"),
        ("simulate_latency_ms = -1\n", "simulate_latency_ms: value must be finite and non-negative"),
        ('clock_skew_ms = "fast"\n', "clock_skew_ms: value must be a number"),
        ('peers = "a,h:1,h:2"\n', "peers: expected a list of strings"),
        ("peers = [1]\n", "peers: expected a list of strings"),
        ('persistence = "no"\n', "persistence: expected true or false"),
        ("host = 5\n", "host: expected a string"),
        ("port = \n", "invalid TOML"),
    ],
)
def test_invalid_toml_values_name_the_file_and_key(tmp_path: Path, body: str, message: str) -> None:
    path = toml(tmp_path, body)
    with pytest.raises(ConfigError) as info:
        load(["--config", path])
    assert path in str(info.value) and message in str(info.value)


@pytest.mark.parametrize(
    "name,value,message",
    [
        (
            "MINIREDIS_ELECTION_ALGO",
            "paxos",
            "MINIREDIS_ELECTION_ALGO: 'paxos' is not one of raft, bully, ring",
        ),
        ("MINIREDIS_PORT", "abc", "MINIREDIS_PORT: expected an integer"),
        ("MINIREDIS_SIMULATE_LATENCY_MS", "nan", "MINIREDIS_SIMULATE_LATENCY_MS: value must be finite"),
        ("MINIREDIS_PERSISTENCE", "maybe", "MINIREDIS_PERSISTENCE: expected true/false"),
    ],
)
def test_invalid_env_values_name_the_variable(name: str, value: str, message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        load(env={name: value})


def test_unknown_toml_keys_are_rejected(tmp_path: Path) -> None:
    path = toml(tmp_path, 'prot = 7000\nwrite_mod = "quorum"\nport = 7000\n')
    with pytest.raises(ConfigError, match="unknown key\\(s\\): prot, write_mod"):
        load(["--config", path])


def test_internal_fields_are_not_settable_from_toml(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="unknown key"):
        load(["--config", toml(tmp_path, "reconcile_interval_seconds = 0.1\n")])


def test_unrelated_miniredis_env_vars_are_ignored() -> None:
    assert load(env={"MINIREDIS_DOCKER_TESTS": "1", "MINIREDIS_UPDATE_GOLDEN": "1"}).port == 6380


def test_missing_config_file_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="cannot read config file"):
        load(["--config", str(tmp_path / "absent.toml")])


def test_cli_choices_are_still_enforced_by_argparse() -> None:
    with pytest.raises(SystemExit) as info:
        load(["--write-mode", "fast"])
    assert info.value.code == 2


def test_malformed_peer_descriptor_keeps_the_cli_message() -> None:
    with pytest.raises(ValueError, match="--peer must use node_id,grpc_host:grpc_port,tcp_host:tcp_port"):
        load(["--peer", "only-an-id"])


# ── coverage of the settings table and the shipped examples ──────────────────


def test_every_cli_setting_maps_to_node_config() -> None:
    fields = {f.name for f in dataclasses.fields(NodeConfig)}
    keys = {s.key for s in SETTINGS}
    assert keys - fields == {"persistence"}  # becomes data_dir=None
    internal = {"rpc_filter", "reconcile_interval_seconds", "merkle_repair"}  # no CLI flag
    assert fields - keys == internal


def test_example_file_documents_every_key_and_matches_the_defaults() -> None:
    text = (EXAMPLES / "miniredis.toml").read_text(encoding="utf-8")
    for s in SETTINGS:
        assert f"{s.key} =" in text, f"examples/miniredis.toml does not document {s.key}"
    assert load(["--config", str(EXAMPLES / "miniredis.toml")]) == load()


def test_cluster_examples_form_one_three_node_cluster() -> None:
    configs = {
        n: load(["--config", str(EXAMPLES / "cluster" / f"{n}.toml")]) for n in ("node-a", "node-b", "node-c")
    }
    assert [c.role for c in configs.values()] == ["primary", "replica", "replica"]
    for name, config in configs.items():
        assert config.node_id == name and config.data_dir == f"data/{name}"
        assert set(config.peers) == set(configs) - {name}
        for peer_id, peer in config.peers.items():
            other = configs[peer_id]
            assert peer.grpc_address == f"127.0.0.1:{other.grpc_port}"
            assert peer.tcp_address == f"127.0.0.1:{other.port}"
    assert configs["node-a"].replica_of == ["127.0.0.1:8381", "127.0.0.1:9381"]
    assert {c.primary_address for n, c in configs.items() if n != "node-a"} == {"127.0.0.1:7381"}
