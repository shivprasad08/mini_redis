"""lab_mode: the switch, its startup checks, and a node running with --no-lab-mode."""

from __future__ import annotations

import logging
from pathlib import Path

import grpc
import pytest

from miniredis.config import ConfigError, NodeConfig, load_config
from miniredis.lab_mode import DISABLED_RPC_DETAILS, disabled_commands, disabled_rpc_methods
from miniredis.logical_clock import log_lamport_event
from miniredis.mutex.proto import mutex_pb2, mutex_pb2_grpc
from miniredis.node import MiniRedisNode
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc
from miniredis.time_sync.proto import time_pb2, time_pb2_grpc
from tests.test_leader_recovery import _free_ports
from tests.test_persistence import _cmd

DISABLED = b"-ERR command disabled (enable lab_mode)"


# ── the setting ─────────────────────────────────────────────────────────────


def test_lab_mode_is_on_by_default_and_settable_from_every_source(tmp_path: Path) -> None:
    assert load_config([], environ={}).lab_mode is True
    assert load_config(["--no-lab-mode"], environ={}).lab_mode is False
    assert load_config([], environ={"MINIREDIS_LAB_MODE": "off"}).lab_mode is False
    toml = tmp_path / "node.toml"
    toml.write_text("lab_mode = false\n", encoding="utf-8")
    assert load_config(["--config", str(toml)], environ={}).lab_mode is False
    assert load_config(["--config", str(toml), "--lab-mode"], environ={}).lab_mode is True


@pytest.mark.parametrize(
    ("flags", "setting", "message"),
    [
        (["--election-algo", "ring"], {"election_algo": "ring"}, "election_algo 'ring' needs lab_mode"),
        (["--election-algo", "bully"], {"election_algo": "bully"}, "election_algo 'bully' needs lab_mode"),
        (["--clock-skew-ms", "-5"], {"clock_skew_ms": -5.0}, "clock_skew_ms -5 needs lab_mode"),
        (
            ["--simulate-latency-ms", "1"],
            {"simulate_latency_ms": 1.0},
            "simulate_latency_ms 1 needs lab_mode",
        ),
    ],
)
def test_no_lab_mode_rejects_lab_only_settings_at_startup(
    flags: list[str], setting: dict[str, object], message: str
) -> None:
    assert load_config(flags, environ={}).lab_mode is True  # fine with lab_mode
    with pytest.raises(ConfigError, match=message):
        load_config(["--no-lab-mode", *flags], environ={})
    with pytest.raises(ConfigError, match=message):  # also when the node is built in code
        MiniRedisNode(NodeConfig(lab_mode=False, **setting))  # type: ignore[arg-type]


def test_disabled_commands_and_rpcs_follow_the_lock_algorithm() -> None:
    assert disabled_commands(NodeConfig()) == frozenset()
    assert disabled_rpc_methods(NodeConfig()) == frozenset()
    ra = NodeConfig(lab_mode=False)
    assert disabled_commands(ra) == {"SNAPSHOT", "LOCK", "UNLOCK", "FENCED_SET"}
    centralized = NodeConfig(lab_mode=False, mutex_algo="centralized")
    assert disabled_commands(centralized) == {"SNAPSHOT"}
    assert not any("MutexService" in m for m in disabled_rpc_methods(centralized))
    assert any("MutexService" in m for m in disabled_rpc_methods(ra))


def test_every_disabled_rpc_names_a_real_grpc_method() -> None:
    known = {
        f"/{service.full_name}/{method.name}"
        for module in (mutex_pb2, replication_pb2, time_pb2)
        for service in module.DESCRIPTOR.services_by_name.values()
        for method in service.methods
    }
    assert disabled_rpc_methods(NodeConfig(lab_mode=False)) <= known


# ── a node with --no-lab-mode ───────────────────────────────────────────────


async def test_node_without_lab_mode_disables_the_teaching_mechanisms(
    caplog: pytest.LogCaptureFixture,
) -> None:
    port, grpc_port = _free_ports(2)
    node = MiniRedisNode(
        NodeConfig(
            node_id="nolab", port=port, grpc_port=grpc_port, lab_mode=False, reconcile_interval_seconds=0.2
        )
    )
    await node.start()
    try:
        await node.wait_established(10)
        assert node.lock_manager is None and node.snapshots is None
        assert node.election is not None and node.election.time_synchronizer is None

        for command in (
            ["SNAPSHOT"],
            ["LOCK", "r"],
            ["UNLOCK", "r", "t"],
            ["FENCED_SET", "k", "v", "1:1:1:n"],
        ):
            assert await _cmd(port, *command) == DISABLED, command
        assert await _cmd(port, "SET", "k", "v") == b"+OK"
        assert await _cmd(port, "GET", "k") == b"v"

        async with grpc.aio.insecure_channel(f"127.0.0.1:{grpc_port}") as channel:
            calls = [
                time_pb2_grpc.TimeServiceStub(channel).GetTime(time_pb2.TimeRequest(requester_id="t")),
                replication_pb2_grpc.ReplicationServiceStub(channel).SnapshotMarker(
                    replication_pb2.SnapshotMarkerRequest(snapshot_id="s")
                ),
                mutex_pb2_grpc.MutexServiceStub(channel).RequestLock(mutex_pb2.LockRequest(resource_id="r")),
            ]
            for call in calls:
                with pytest.raises(grpc.aio.AioRpcError) as info:
                    await call
                assert info.value.code() == grpc.StatusCode.FAILED_PRECONDITION
                assert info.value.details() == DISABLED_RPC_DETAILS

        with caplog.at_level(logging.INFO, logger="miniredis.lamport"):
            log_lamport_event(timestamp=1, node_id="nolab", event_type="e", message_id="m", description="d")
            log_lamport_event(timestamp=1, node_id="other", event_type="e", message_id="m", description="d")
        lines = [r.getMessage() for r in caplog.records if "lamport_event" in r.getMessage()]
        assert len(lines) == 1 and "node=other" in lines[0]
    finally:
        await node.stop()
