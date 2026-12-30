"""Items (b), (d), (k), (p): elections, epochs and the majority gate."""

from __future__ import annotations

import asyncio
import re
import time
import types
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest

from miniredis import cli_client
from miniredis.cluster import ClusterMajorityMonitor, WriteAdmissionGate
from miniredis.config import load_config
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.election import ring
from miniredis.election.election import PeerEndpoint
from miniredis.node import MiniRedisNode
from miniredis.pubsub import PubSub
from miniredis.storage import Store
from tests.known_items._setup import KnownItemSetupError, confirm_replication, known_item_setup, require
from tests.test_leader_recovery import (
    NODE_IDS,
    _bootstrap,
    _free_ports,
    _wait_until,
    assert_one_primary_observed,
    leader_write,
    steer_election,
)

README = Path(__file__).resolve().parents[2] / "README.md"


async def test_b_ring_election_epoch_is_newer_than_the_current_one(monkeypatch) -> None:
    """Item (b), fixed in P4: Ring proposes lab_epochs.next_epoch, like Bully."""
    current = time.time_ns()
    proposed = await _ring_proposal(monkeypatch, current, clock_behind_s=5)
    assert proposed > current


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


def _readme_commands(start: str, end: str, prefix: str = "python -m miniredis.server ") -> list[list[str]]:
    text = README.read_text(encoding="utf-8")
    section = text[text.index(start) : text.index(end)]
    return [line.split(prefix, 1)[1].split() for line in section.splitlines() if line.startswith(prefix)]


async def test_d_readme_three_node_demonstration_reaches_the_leader(monkeypatch, capsys) -> None:
    """Item (d), fixed in P6. node-b and node-c know each other and elect one of themselves
    before node-a starts (Raft: whichever times out first), so node-a, which the README's
    CLI step talks to, is a follower. It redirects (-LEADER) and the CLI follows: the
    README's SETs, STALENESS and GET reach the leader."""
    cli = _readme_commands("#### 2. Perform Writes", "#### 3. Simulate", "python -m miniredis.cli_client ")
    require(cli == [["--port", "6380"]], f"the README's CLI step changed: {cli}")
    lines = ["SET k1 v1", "SET k2 v2", "SET k3 v3", "STALENESS", "GET k1"]

    async def typed(prompt: str) -> str:
        if not lines:
            raise EOFError
        await asyncio.sleep(0)
        return lines.pop(0)

    monkeypatch.setattr(cli_client, "async_input", typed)

    async def run_cli(nodes: dict[str, MiniRedisNode], ports: dict[str, str]) -> None:
        await cli_client.run_client("127.0.0.1", int(ports["6380"]))
        await asyncio.sleep(0.1)  # the read loop prints the last reply

    with known_item_setup("item (d): start the nodes like the README"):
        primary = await _start_like_the_readme(then=run_cli)
    out = capsys.readouterr().out
    assert primary in ("node-b", "node-c")
    assert f"-> redirected to leader {primary} at 127.0.0.1:" in out, out
    printed = out.splitlines()
    assert printed.count("OK") == 3 and printed[-1] == "v1", out
    assert f'"primary_node_id": "{primary}"' in out, out


async def _start_like_the_readme(
    then: Callable[[dict[str, MiniRedisNode], dict[str, str]], Awaitable[None]] | None = None,
) -> str:
    """Start the nodes in the README's order. node-a starts only once node-b and node-c
    have elected one of themselves, the state a person reaches before opening terminal 3; without
    that wait a slow start could let node-a join first (XPASS(strict), CI run 49337982349)."""
    commands = _readme_commands("### Three-Node Demonstration", "#### 2. Perform Writes")
    require(
        [argv[argv.index("--node-id") + 1] for argv in commands] == ["node-b", "node-c", "node-a"],
        "the README no longer starts node-b, node-c, node-a",
    )
    ports = dict(zip(["6380", "6381", "6382", "7380", "7381", "7382"], map(str, _free_ports(6)), strict=True))
    nodes: dict[str, MiniRedisNode] = {}

    def primaries() -> list[str]:
        return [nid for nid, n in nodes.items() if n.election.role == "primary"]

    def agreed() -> bool:
        found = primaries()
        return len(found) == 1 and all(
            n.election.current_primary_id == found[0] for nid, n in nodes.items() if nid != found[0]
        )

    try:
        for argv in commands:
            argv = [re.sub(r"\b(638[0-2]|738[0-2])\b", lambda m: ports[m.group(1)], a) for a in argv]
            config = load_config(argv, environ={})
            if config.node_id == "node-a":
                try:
                    await _wait_until(
                        lambda: primaries() in (["node-b"], ["node-c"]) and agreed(), 15, "b or c"
                    )
                except AssertionError:
                    raise KnownItemSetupError(
                        f"node-b and node-c did not elect a leader within 15 s (primaries: {primaries()})"
                    ) from None
            node = nodes[config.node_id] = MiniRedisNode(config)  # stopped below even if start fails
            await node.start()
        # A person types the README's commands later: the leader's term's first entry (its
        # NOOP) is applied by then, so it serves writes (else "-TRYAGAIN leader not ready yet").
        await _wait_until(
            lambda: agreed() and nodes[primaries()[0]].dispatcher.writes_enabled,
            15,
            "all three nodes agree on one primary, which serves writes",
        )
        if then is not None:
            await then(nodes, ports)  # the README's next steps, with the nodes running
        return primaries()[0]
    finally:
        await asyncio.gather(*(n.stop() for n in nodes.values()), return_exceptions=True)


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


async def test_k_a_slow_fsync_no_longer_stalls_the_loop(tmp_path, monkeypatch) -> None:
    """Item (k), fsync part, fixed: the ledger fsyncs on its own thread (``ledger_fsync``),
    so a slow fsync delays only the acknowledgement of the records it covers, not the
    other in-process nodes' heartbeats. (It used to run inline in the append.)"""
    from miniredis import ledger as ledger_module

    real_fsync = ledger_module.os.fsync

    def slow_fsync(fd: int) -> None:
        time.sleep(0.6)
        real_fsync(fd)

    ledger = ledger_module.WriteLedger(tmp_path, fsync_policy="always")
    ledger.open()
    await ledger.start()
    monkeypatch.setattr(ledger_module.os, "fsync", slow_fsync)
    loop = asyncio.get_running_loop()

    async def probe() -> float:
        started = loop.time()
        await asyncio.sleep(0.01)
        return loop.time() - started

    task = asyncio.create_task(probe())
    await asyncio.sleep(0)  # the probe is waiting on its timer
    started = loop.time()
    record = ledger.append_op(epoch=1, seq=1, op="SET", key=b"k", value=b"v")
    assert await task < 0.3, "the probe's 10 ms wait does not last as long as the fsync"
    await ledger.wait_durable(record)
    assert loop.time() - started >= 0.5, "the acknowledgement still waits for the fsync"
    monkeypatch.setattr(ledger_module.os, "fsync", real_fsync)
    await ledger.close()


async def _stale_node_b_starts_an_election(cluster) -> None:
    """node-c (highest Bully priority) leads; node-b misses ``SET k new``, which node-c
    and node-a acknowledge as a quorum; then node-b starts an election while its
    Election and GetProgress RPCs time out (nightly run 49141811033: a 400 ms latency
    fault)."""
    with known_item_setup("item (p) setup"):
        await _bootstrap(cluster)
        await cluster.stop("node-a")
        await _wait_until(lambda: cluster.primaries() == ["node-c"], 15, "node-c takes over")
        await cluster.start("node-a")
        await _wait_until(
            lambda: cluster.follows("node-a", "node-c") and cluster.follows("node-b", "node-c"),
            15,
            "node-a and node-b follow node-c",
        )
        require(await cluster.command("node-c", "SET", "k", "old") == b"+OK", "SET k old refused")
        # Caught up is not enough: node-a re-syncs by pulling from node-c while node-c's
        # channel to the restarted node-a can still refuse (CI runs 49201420693 and
        # 49205997083), and node-c alone is not a quorum for SET k new.
        await confirm_replication(cluster, "node-c", ("node-a", "node-b"), timeout=10)
        cluster.faults.block("node-c", "node-b", {"ReplicateWrite"})
        reply = await cluster.command("node-c", "SET", "k", "new")
        require(reply == b"+OK", f"SET k new (quorum: node-c + node-a) got {reply!r}")
        for peer in ("node-a", "node-c"):
            cluster.faults.block("node-b", peer, {"Election", "GetProgress"})
        await cluster.nodes["node-b"].election.start_election()
        await asyncio.sleep(3)
        cluster.faults.heal()
        await asyncio.sleep(3)


async def _stale_node_b_campaigns_under_raft(cluster, stop_leader: bool) -> None:
    """The Raft form of the (p) setup: node-c leads, node-b misses ``SET k new`` that
    node-c and node-a acknowledge as a quorum, then node-b campaigns (with node-c
    still up, or after it stops)."""
    with known_item_setup("item (p) setup (Raft)"):
        await cluster.start(*NODE_IDS)
        await steer_election(cluster, "node-c")
        require(await leader_write(cluster, "node-c", "SET", "k", "old") == b"+OK", "SET k old refused")
        await confirm_replication(cluster, "node-c", ("node-a", "node-b"), timeout=10)
        cluster.faults.block("node-c", "node-b", {"ReplicateWrite", "AppendEntries"})
        reply = await leader_write(cluster, "node-c", "SET", "k", "new")
        require(reply == b"+OK", f"SET k new (quorum: node-c + node-a) got {reply!r}")
    if stop_leader:
        await cluster.stop("node-c")
    await cluster.nodes["node-b"].election.start_election()
    cluster.faults.heal()


@pytest.mark.parametrize("stop_leader", [False, True], ids=["leader-up", "leader-down"])
async def test_p_a_quorum_acknowledged_write_survives_an_election(cluster_factory, stop_leader: bool) -> None:
    """Item (p), fixed in P4 by Raft's voting rule: node-b, which missed the write, gets no
    vote from node-a (whose log is newer) nor from a leader, so it cannot win."""
    cluster = cluster_factory(election_algo="raft", write_mode="quorum")
    await _stale_node_b_campaigns_under_raft(cluster, stop_leader)
    running = [n for n in NODE_IDS if n in cluster.nodes]
    await _wait_until(
        lambda: (
            len(cluster.primaries()) == 1
            and all(
                cluster.follows(n, cluster.primaries()[0]) for n in running if n != cluster.primaries()[0]
            )
        ),
        15,
        "one leader that every running node follows",
    )
    assert cluster.primaries() == (["node-a"] if stop_leader else ["node-c"])
    values: list[bytes] = []

    async def all_new() -> bool:
        values[:] = [await cluster.command(n, "GET", "k") for n in running]
        return values == [b"new"] * len(running)

    for _ in range(100):
        if await all_new():
            break
        await asyncio.sleep(0.1)
    assert values == [b"new"] * len(running)
    await assert_one_primary_observed(cluster)


async def test_p_characterize_a_stale_node_wins_and_rolls_back_the_write(cluster_factory) -> None:
    cluster = cluster_factory(election_algo="bully", write_mode="quorum")
    await _stale_node_b_starts_an_election(cluster)
    assert cluster.primaries() == ["node-b"]
    values = [await cluster.command(n, "GET", "k") for n in ("node-a", "node-b", "node-c")]
    assert values == [b"old"] * 3
