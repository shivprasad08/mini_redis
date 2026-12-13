"""Items (b), (d), (k): elections, epochs and the majority gate."""

from __future__ import annotations

import asyncio
import re
import time
import types
from collections.abc import Callable
from pathlib import Path

import pytest

from miniredis.cluster import ClusterMajorityMonitor, WriteAdmissionGate
from miniredis.config import load_config
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.election import ring
from miniredis.election.election import PeerEndpoint
from miniredis.node import MiniRedisNode
from miniredis.pubsub import PubSub
from miniredis.storage import Store
from tests.test_leader_recovery import _free_ports, _wait_until

README = Path(__file__).resolve().parents[2] / "README.md"


@pytest.mark.xfail(
    strict=True,
    reason="item (b): a ring election proposes int(time.time_ns()) as its epoch (ring.py:222), "
    "not max(current + 1, time_ns()) like Bully (leadership.py:79), so a node whose clock is "
    "behind proposes an epoch every node ignores as obsolete (ring.py:327), and the epochs a "
    "node sees depend on wall-clock skew (P4)",
)
async def test_b_ring_election_epoch_is_newer_than_the_current_one(monkeypatch) -> None:
    current = time.time_ns()
    proposed = await _ring_proposal(monkeypatch, current, clock_behind_s=5)
    assert proposed > current


async def test_b_characterize_ring_epoch_follows_the_wall_clock(monkeypatch) -> None:
    current = time.time_ns()
    assert await _ring_proposal(monkeypatch, current, clock_behind_s=5) == current - 5_000_000_000


async def _ring_proposal(monkeypatch, current_epoch: int, clock_behind_s: int) -> int:
    election = ring.RingElection(
        node_id="node-b",
        tcp_address="127.0.0.1:1",
        grpc_address="127.0.0.1:2",
        peers={"node-c": PeerEndpoint("node-c", "127.0.0.1:3", "127.0.0.1:4")},
        dispatcher=Dispatcher(Store(), PubSub(pubsub_message_framer)),
        total_cluster_size=3,
    )
    election._election_epoch = current_epoch  # learned from the current primary
    skewed = current_epoch - clock_behind_s * 1_000_000_000
    monkeypatch.setattr(ring, "time", types.SimpleNamespace(time=time.time, time_ns=lambda: skewed))
    proposals: list[int] = []

    async def forward(**kwargs) -> bool:
        proposals.append(kwargs["election_epoch"])
        return True

    monkeypatch.setattr(election, "_forward_election_message", forward)
    try:
        await election.start_election()
    finally:
        await election.aclose()
    return proposals[0]


def _readme_commands(start: str, end: str) -> list[list[str]]:
    text = README.read_text(encoding="utf-8")
    section = text[text.index(start) : text.index(end)]
    prefix = "python -m miniredis.server "
    return [line.split(prefix, 1)[1].split() for line in section.splitlines() if line.startswith(prefix)]


@pytest.mark.xfail(
    strict=True,
    reason="item (d): in the README's Three-Node Demonstration node-b and node-c know each "
    "other, form a majority before node-a starts and elect node-c (Bully: highest id), so the "
    "README's next step (cli_client --port 6380, SET) reaches a replica (P4 or README)",
)
async def test_d_readme_three_node_demonstration_makes_node_a_primary() -> None:
    assert await _start_like_the_readme() == "node-a"


async def _start_like_the_readme() -> str:
    commands = _readme_commands("### Three-Node Demonstration", "#### 2. Perform Writes")
    assert [argv[argv.index("--node-id") + 1] for argv in commands] == ["node-b", "node-c", "node-a"]
    ports = dict(zip(["6380", "6381", "6382", "7380", "7381", "7382"], map(str, _free_ports(6)), strict=True))
    nodes: list[MiniRedisNode] = []
    try:
        for argv in commands:
            argv = [re.sub(r"\b(638[0-2]|738[0-2])\b", lambda m: ports[m.group(1)], a) for a in argv]
            node = MiniRedisNode(load_config(argv, environ={}))
            await node.start()
            nodes.append(node)
            await asyncio.sleep(3 if len(nodes) == 2 else 0.2)  # a person opening terminal 3

        def primaries() -> list[str]:
            return [n._config.node_id for n in nodes if n.election.role == "primary"]

        await _wait_until(lambda: len(primaries()) == 1, 15, "one primary")
        return primaries()[0]
    finally:
        await asyncio.gather(*(n.stop() for n in nodes), return_exceptions=True)


async def test_k_characterize_one_missed_probe_round_closes_the_write_gate() -> None:
    """Items (k) and (m)-6: a single probe round in which no peer answers within
    heartbeat_timeout_seconds (0.5 s) closes the gate; there is no grace round. In-process
    tests run every node on one event loop, so one loop stall longer than the timeout
    makes every node miss its round at once: all report "minority partition"."""
    answering = [False]
    gate = WriteAdmissionGate(can_serve_writes=True)
    monitor = ClusterMajorityMonitor(
        "node-a",
        {"node-b": "127.0.0.1:1", "node-c": "127.0.0.1:2"},
        total_cluster_size=3,
        gate=gate,
        rpc_filter=_only_when(answering),
    )
    try:
        assert await monitor.probe_majority() is False
        assert not gate.can_serve_writes
        assert gate.reason == "minority partition, refusing writes"
    finally:
        await monitor.stop()


def _only_when(flag: list[bool]) -> Callable[[str, str], bool]:
    return lambda _rpc, _target: flag[0]


async def test_k_characterize_a_slow_fsync_stalls_every_node_on_the_loop(tmp_path, monkeypatch) -> None:
    """The ledger fsyncs synchronously on the event loop (fsync_policy "always", the
    default; ledger.py:637). One fsync slower than the probe timeout delays every
    coroutine on the loop, including the other in-process nodes' heartbeat probes."""
    from miniredis import ledger as ledger_module

    real_fsync = ledger_module.os.fsync

    def slow_fsync(fd: int) -> None:
        time.sleep(0.6)
        real_fsync(fd)

    ledger = ledger_module.WriteLedger(tmp_path, fsync_policy="always")
    ledger.open()
    monkeypatch.setattr(ledger_module.os, "fsync", slow_fsync)
    loop = asyncio.get_running_loop()

    async def probe() -> float:
        started = loop.time()
        await asyncio.sleep(0.01)
        return loop.time() - started

    task = asyncio.create_task(probe())
    await asyncio.sleep(0)  # the probe is waiting on its timer
    ledger.append_op(epoch=1, seq=1, op="SET", key=b"k", value=b"v")
    assert await task >= 0.5, "the probe's 10 ms wait lasted as long as the fsync"
    monkeypatch.setattr(ledger_module.os, "fsync", real_fsync)
    await ledger.close()
