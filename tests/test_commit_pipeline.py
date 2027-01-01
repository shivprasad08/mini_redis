"""P9 M2b: under Raft the commit lock covers only the plan and the append, so writes
overlap their quorum round trips and share AppendEntries; a commit update rides on the
next entries, or goes alone after ``COMMIT_DELAY_S`` when the leader is idle.

Checked on a real three-node Raft cluster (quorum mode): concurrent writes are all
answered, carried several per AppendEntries; an idle leader's followers learn a commit
within milliseconds (not a heartbeat later); of many writes in flight, none answered
"not applied" is ever applied.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

from miniredis.replication import log_replicator
from tests.test_leader_recovery import (  # noqa: F401
    NODE_IDS,
    STEADY_LEADER_TIMEOUT_MS,
    _wait_until,
    cluster_factory,
)
from tests.test_raft import raft_cluster, wait_for_leader  # noqa: F401


def count_sends(replicator: Any) -> list[int]:
    """Record the number of entries in every AppendEntries the leader hands to a link."""
    sizes: list[int] = []
    call = replicator._call

    def counted(target: str, request: Any) -> Any:
        sizes.append(len(request.entries))
        return call(target, request)

    replicator._call = counted
    return sizes


async def test_concurrent_writes_are_in_flight_together_and_share_append_entries(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    sizes = count_sends(cluster.nodes[leader].dispatcher.replicator)
    writes = 120
    replies = await asyncio.gather(*(cluster.command(leader, "SET", f"k{i}", f"v{i}") for i in range(writes)))
    assert set(replies) == {b"+OK"}
    for n in NODE_IDS:
        await _wait_until(
            lambda n=n: all(cluster.nodes[n].store.get(f"k{i}".encode()) for i in range(writes)), 5, f"{n}"
        )
    carrying = [s for s in sizes if s]
    per_request = sum(carrying) / len(carrying)
    # With the commit wait under the lock every write was one entry per AppendEntries
    # (1.00 in the M1 baseline); overlapping writes share them.
    assert per_request > 2, f"{per_request:.2f} entries per AppendEntries ({len(carrying)} requests)"


async def test_an_idle_leaders_followers_learn_the_commit_within_milliseconds(raft_cluster) -> None:  # noqa: F811
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    replicator = cluster.nodes[leader].dispatcher.replicator
    followers = [n for n in NODE_IDS if n != leader]
    heartbeat_s = cluster.nodes[leader]._config.raft_heartbeat_ms / 1000
    delays = []
    for i in range(5):
        await asyncio.sleep(0.05)  # idle: no entry will carry the commit
        assert await cluster.command(leader, "SET", f"idle{i}", "x") == b"+OK"
        answered = time.monotonic()
        position = cluster.nodes[leader].election.node_log.applied
        await _wait_until(
            lambda p=position: all(cluster.nodes[f].election.node_log.applied >= p for f in followers),
            2,
            "followers applied the write",
        )
        delays.append(time.monotonic() - answered)
    assert replicator.commit_coalesced > 0, "commit updates waited for an entry to carry them"
    assert max(delays) < heartbeat_s / 2, (
        f"followers applied {max(delays) * 1000:.0f} ms after the reply "
        f"(commit delay {log_replicator.COMMIT_DELAY_S * 1000:.0f} ms, heartbeat {heartbeat_s * 1000:.0f} ms)"
    )


async def test_writes_in_flight_answered_not_applied_are_never_applied(raft_cluster) -> None:  # noqa: F811
    """Eight writes in flight while every AppendEntries is refused. Each is answered
    "not applied" (dropped with every later entry: provably never sent) or "outcome
    unknown" (a retry the link had started counts as possibly transmitted, P5), and
    none answered "not applied" is ever applied."""
    cluster = raft_cluster(write_mode="quorum", raft_election_timeout_ms=STEADY_LEADER_TIMEOUT_MS)
    await cluster.start(*NODE_IDS)
    leader = await wait_for_leader(cluster)
    followers = [n for n in NODE_IDS if n != leader]
    for f in followers:
        cluster.faults.block(leader, f, {"AppendEntries"})
    replies = await asyncio.gather(*(cluster.command(leader, "SET", f"lost{i}", "x") for i in range(8)))
    not_applied = [i for i, r in enumerate(replies) if r == b"-ERR quorum not reached, write not applied"]
    unknown = [i for i, r in enumerate(replies) if r.startswith(b"-ERR write outcome unknown")]
    assert len(not_applied) + len(unknown) == 8, replies
    assert not_applied, f"some writes were provably never sent: {replies}"
    for f in followers:
        cluster.faults.unblock(leader, f, {"AppendEntries"})
    assert await cluster.command(leader, "SET", "after", "y") == b"+OK"
    for n in NODE_IDS:
        await _wait_until(lambda n=n: cluster.nodes[n].store.get(b"after") == b"y", 5, f"{n} has after")
        assert all(cluster.nodes[n].store.get(f"lost{i}".encode()) is None for i in not_applied)
