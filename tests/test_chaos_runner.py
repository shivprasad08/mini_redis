"""The chaos runner's parts that need no Docker: schedule, topology, CLI, workload."""

from __future__ import annotations

import asyncio
import random
from pathlib import Path

import pytest

from miniredis.server import run_server
from miniredis.testing.chaos.__main__ import parse
from miniredis.testing.chaos.compose import Topology, node_names, render
from miniredis.testing.chaos.nemesis import COOLDOWN_S, NEMESES, schedule
from miniredis.testing.chaos.workload import Endpoint, PrimaryTracker, Workload
from miniredis.testing.history import HistoryRecorder
from miniredis.testing.linearizability import check, load_jsonl


def topology(count: int = 3) -> Topology:
    names = node_names(count)
    return Topology(names, {n: 16000 + i for i, n in enumerate(names)}, api_port=18474)


def test_schedule_is_a_function_of_the_seed() -> None:
    nodes = node_names(3)
    first = schedule(42, nodes, 120, list(NEMESES))
    assert first == schedule(42, nodes, 120, list(NEMESES))
    assert first != schedule(43, nodes, 120, list(NEMESES))
    assert first and all(f.kind in NEMESES for f in first)
    for before, after in zip(first, first[1:], strict=False):
        assert before.end_s < after.start_s, "faults never overlap"
    assert first[-1].end_s <= 120 - COOLDOWN_S
    assert schedule(42, nodes, 120, []) == []


def test_partitions_leave_a_majority() -> None:
    for seed in range(30):
        for fault in schedule(seed, node_names(5), 300, ["partition"]):
            assert len(fault.params["minority"]) < len(fault.params["majority"])


def test_every_directed_link_has_its_own_proxy() -> None:
    topo = topology(3)
    proxies = topo.proxies()
    assert len(proxies) == 6
    assert len({p["listen"] for p in proxies}) == 6
    a_to_b = next(p for p in proxies if p["name"] == "node-a->node-b")
    assert a_to_b["listen"] == f"{topo.proxy_ip('node-a')}:{topo.grpc_port('node-b')}"
    assert a_to_b["upstream"] == f"{topo.node_ip('node-b')}:{topo.grpc_port('node-b')}"


def test_compose_isolates_nodes_and_routes_peers_through_the_proxy() -> None:
    topo = topology(3)
    doc = topo.compose()
    node_a = doc["services"]["node-a"]
    assert list(node_a["networks"]) == ["net-1"], "a node shares no network with another node"
    assert node_a["extra_hosts"] == [f"node-b:{topo.proxy_ip('node-a')}", f"node-c:{topo.proxy_ip('node-a')}"]
    assert len(doc["services"]["toxiproxy"]["networks"]) == 3
    assert "--replica-of" in node_a["command"] and "--primary-address" in doc["services"]["node-b"]["command"]
    text = render(topo)
    assert text.startswith("# Generated") and '"node-a:10.231.2.2"' in text


def test_cli_defaults_and_nemesis_selection() -> None:
    config = parse(["--seed", "7", "--nemesis", "kill,latency"])
    assert (config.nodes, config.duration_s, config.write_mode, config.clients, config.keys) == (
        3, 120.0, "quorum", 10, 5,
    )  # fmt: skip
    assert config.nemeses == ["kill", "latency"]
    assert parse([]).nemeses == list(NEMESES)
    assert parse(["--nemesis", "none"]).nemeses == []
    with pytest.raises(SystemExit):
        parse(["--nemesis", "meteor"])
    assert (config.repo / "Dockerfile").exists()


async def test_workload_against_a_single_node_is_linearizable(tmp_path: Path) -> None:
    server = await run_server(host="127.0.0.1", port=0)
    endpoint = Endpoint("node-a", "127.0.0.1", server.sockets[0].getsockname()[1])
    path = tmp_path / "history.jsonl"
    stop = asyncio.Event()
    tracker = PrimaryTracker([endpoint])
    try:
        await tracker.poll_once()
        assert tracker.primary == "node-a"
        with HistoryRecorder(path) as recorder:
            workload = Workload([endpoint], recorder, tracker, random.Random(1), clients=4, keys=2)
            task = asyncio.create_task(workload.run(stop))
            await asyncio.sleep(1.0)
            stop.set()
            await task
    finally:
        server.close()
        await server.wait_closed()
    ops = load_jsonl(str(path))
    assert len(ops) > 50 and {o.op for o in ops} == {"get", "set", "del"}
    assert len({o.value for o in ops if o.op == "set"}) == sum(o.op == "set" for o in ops), "unique values"
    assert check(ops).status == "linearizable"


def test_summary_is_a_short_table_and_a_capped_window() -> None:
    from miniredis.testing.chaos.summary import summarize

    def op(i: int) -> dict:
        return {
            "client_id": f"c{i % 10}",
            "op": "set",
            "key": "k0",
            "value": f"v{i}",
            "invoke_ts": i * 1000,
            "complete_ts": None if i % 7 == 0 else i * 1000 + 500,
            "result": "ok",
            "output": None,
            "error": "",
            "index": i,
        }

    big = [op(i) for i in range(30_000)]
    small = [op(i) for i in range(3)]
    verdict = {
        "status": "violation",
        "quorum_error_as": "fail",
        "keys": [
            {
                "key": "k0",
                "status": "violation",
                "operations": 60_000,
                "seconds": 54.7,
                "window": big,
                "window_initial_state": "absent",
            },
            {
                "key": "k1",
                "status": "violation",
                "operations": 60_000,
                "seconds": 12.6,
                "window": small,
                "window_initial_state": "any",
            },
            {
                "key": "k2",
                "status": "linearizable",
                "operations": 60_000,
                "seconds": 1.0,
                "window": [],
                "window_initial_state": "absent",
            },
        ],
    }
    text = summarize(verdict, "3 nodes, async, seed 1: exit 1")
    assert "| k0 | violation | 60000 | 54.7 | 30000 ops |" in text
    assert "key `k1`, 3 ops" in text and len(text.splitlines()) < 20
    verdict["keys"] = verdict["keys"][:1]
    capped = summarize(verdict, max_lines=50)
    assert "29950 more ops" in capped and len(capped.encode()) < 10_000
