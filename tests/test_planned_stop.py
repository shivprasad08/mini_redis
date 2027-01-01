"""P9, after M2b: a planned stop drains the writes in flight; a client session retries the
ones whose outcome is unknown.

Since M2b writes behind an uncommitted one are appended (in flight), so a step-down
answers them "outcome unknown". A planned stop first drains (``shutdown``, step 1): new
writes are refused ``-TRYAGAIN node is shutting down`` and the writes in flight get up to
``shutdown_drain_ms`` to commit and be answered, then the leader steps down. With
``shutdown_drain_ms = 0`` it steps down at once, which is what a crash does to its
clients' writes (outcome unknown; ``test_node_stop`` checks that path). The smart client
retries an unknown outcome in its session with the same seq, so each write applies once.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from miniredis.smart_client import SmartClient
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    LocalCluster,
    _bootstrap,
    _wait_until,
    cluster_factory,
    steer_election,
)
from tests.test_node_stop import clusters  # noqa: F401

FOLLOWERS = ("node-b", "node-c")


def hold(cluster: LocalCluster) -> None:
    for follower in FOLLOWERS:
        cluster.faults.block("node-a", follower, {"AppendEntries"})


def release(cluster: LocalCluster) -> None:
    for follower in FOLLOWERS:
        cluster.faults.unblock("node-a", follower, {"AppendEntries"})


async def test_a_planned_stop_answers_the_writes_in_flight(clusters) -> None:  # noqa: F811
    """Writes are in flight (their AppendEntries held) when stop() begins; they reach the
    followers 0.3 s into the drain, commit, and are answered +OK before the step-down.
    A write sent during the drain is refused "shutting down" (nothing appended)."""
    cluster: LocalCluster = clusters(write_mode="quorum")
    await _bootstrap(cluster)
    leader = cluster.nodes["node-a"]
    reader, writer = await asyncio.open_connection("127.0.0.1", cluster.tcp["node-a"])  # before stop()
    hold(cluster)
    writes = [asyncio.create_task(cluster.command("node-a", "SET", f"k{i}", "v")) for i in range(6)]
    await _wait_until(lambda: leader.dispatcher.write_path.in_flight.count == 6, 5, "six writes in flight")
    stop = asyncio.create_task(cluster.stop("node-a"))
    await _wait_until(lambda: leader.dispatcher.write_path.draining, 5, "the drain began")
    last = leader.election.node_log.last()
    writer.write(b"*3\r\n$3\r\nSET\r\n$4\r\nlate\r\n$1\r\nv\r\n")
    assert await asyncio.wait_for(reader.readline(), 5) == b"-TRYAGAIN node is shutting down\r\n"
    writer.close()
    assert leader.election.node_log.last() == last, "the refused write was not appended"
    await asyncio.sleep(0.3)
    release(cluster)
    assert await asyncio.wait_for(asyncio.gather(*writes), 5) == [b"+OK"] * 6
    await asyncio.wait_for(stop, 10)

    def has(f: str) -> bool:
        return all(cluster.nodes[f].store.get(f"k{i}".encode()) == b"v" for i in range(6))

    # Committed on a majority before the step-down; a follower the commit did not reach
    # applies them once the next leader is elected.
    await _wait_until(lambda: any(has(f) for f in FOLLOWERS), 5, "a follower applied the drained writes")
    await _wait_until(lambda: all(has(f) for f in FOLLOWERS), 20, "both followers applied them")


async def test_the_drain_is_bounded(clusters, caplog) -> None:  # noqa: F811
    """Writes that cannot commit (no follower reachable) hold the drain for
    shutdown_drain_ms only; then the step-down answers them "outcome unknown"."""
    cluster: LocalCluster = clusters(write_mode="quorum")
    await _bootstrap(cluster)
    leader = cluster.nodes["node-a"]
    leader._config.shutdown_drain_ms = 400
    hold(cluster)
    writes = [asyncio.create_task(cluster.command("node-a", "SET", f"k{i}", "v")) for i in range(3)]
    await _wait_until(lambda: leader.dispatcher.write_path.in_flight.count == 3, 5, "three writes in flight")
    caplog.set_level(logging.WARNING)
    loop = asyncio.get_running_loop()
    started = loop.time()
    await cluster.stop("node-a")
    replies = await asyncio.wait_for(asyncio.gather(*writes), 5)
    elapsed = loop.time() - started
    assert replies == [b"-ERR write outcome unknown (the leader stepped down)"] * 3
    assert 0.35 < elapsed < 1.4, f"answered {elapsed:.2f} s after stop() began (drain 0.4 s)"
    assert any("3 write(s) still in flight after the drain" in r.getMessage() for r in caplog.records)


async def test_a_session_retries_writes_whose_leader_stopped_and_applies_each_once(
    cluster_factory,  # noqa: F811
    tmp_path,
    monkeypatch,
) -> None:
    """Five writes of one smart-client session are in flight when node-a stops without a
    drain (as a crash would leave them): each is answered "outcome unknown", retried with
    its seq, and applied by the next leader, once on every node."""
    cluster = cluster_factory(election_algo="raft", write_mode="quorum", data_dir=tmp_path)
    await cluster.start(*NODE_IDS)
    await steer_election(cluster, "node-a")
    addresses = [f"127.0.0.1:{cluster.tcp[n]}" for n in NODE_IDS]
    client = SmartClient(addresses, timeout=8, max_attempts=20, backoff=0.3)
    await client.set("warm", "1")  # opens the session
    applied: list[tuple[str, bytes]] = []
    for node_id in NODE_IDS:
        store = cluster.nodes[node_id].store
        original = store.set

        def counting(k: bytes, v: bytes, *args: Any, _original=original, _n=node_id, **kwargs: Any) -> None:
            if k.startswith(b"s"):
                applied.append((_n, k))
            _original(k, v, *args, **kwargs)

        monkeypatch.setattr(store, "set", counting)
    leader = cluster.nodes["node-a"]
    leader._config.shutdown_drain_ms = 0
    hold(cluster)
    writes = [asyncio.create_task(client.set(f"s{i}", "v")) for i in range(5)]
    await _wait_until(lambda: leader.dispatcher.write_path.in_flight.count == 5, 10, "five writes in flight")
    await cluster.stop("node-a")
    await _wait_until(lambda: client.retried_unknown >= 5, 10, "the client saw five unknown outcomes")
    await steer_election(cluster, "node-b", followers=["node-c"], timeout=20)
    await asyncio.wait_for(asyncio.gather(*writes), 60)
    keys = [f"s{i}".encode() for i in range(5)]
    await _wait_until(
        lambda: all(cluster.nodes[n].store.get(k) == b"v" for n in FOLLOWERS for k in keys), 5, "applied"
    )
    assert sorted(applied) == sorted((n, k) for n in FOLLOWERS for k in keys), applied
