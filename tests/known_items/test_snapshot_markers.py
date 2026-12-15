"""Item (q): a snapshot marker from a member that joined after the snapshot began."""

from __future__ import annotations

import pytest

from miniredis.election.election import PeerEndpoint
from miniredis.snapshot import SnapshotManager

SNAPSHOT_ID = "snap-node-a-0123456789ab"


def _peer(node_id: str) -> PeerEndpoint:
    return PeerEndpoint(node_id, "127.0.0.1:1", "127.0.0.1:2")


async def _node_b_learns_node_d_during_a_snapshot() -> SnapshotManager:
    """node-b records the snapshot on node-a's marker, knowing node-a and node-c only;
    then gossip tells it about node-d (node.py:412), the way the newly joined learner
    node-d did in CI (macos py3.13, test_learner_takes_part_in_locks_and_snapshots)."""
    manager = SnapshotManager(
        node_id="node-b",
        peers={"node-a": _peer("node-a"), "node-c": _peer("node-c")},
        links=None,  # markers to peers are not sent: only node-b's receive side is under test
        capture_state=dict,
        epoch_provider=lambda: 1,
    )
    assert await manager.handle_marker(SNAPSHOT_ID, "node-a", "node-a") == "recorded"
    manager.update_peers({nid: _peer(nid) for nid in ("node-a", "node-b", "node-c", "node-d")})
    return manager


@pytest.mark.xfail(
    strict=True,
    raises=KeyError,
    reason="item (q): handle_marker checks the sender against the current peers (snapshot.py:168), "
    "then looks it up in the snapshot's channels (snapshot.py:185), which were fixed from the peers "
    "when the snapshot began (snapshot.py:201); a marker from a member learned since then raises "
    "KeyError, gRPC returns UNKNOWN to the sender and the snapshot FAILS (P7)",
)
async def test_q_a_marker_from_a_member_joined_since_the_snapshot_began_is_refused() -> None:
    manager = await _node_b_learns_node_d_during_a_snapshot()
    # update_peers: "snapshots already running keep their participants"
    assert await manager.handle_marker(SNAPSHOT_ID, "node-a", "node-d") == "unknown_sender"


async def test_q_characterize_the_marker_raises_key_error() -> None:
    manager = await _node_b_learns_node_d_during_a_snapshot()
    with pytest.raises(KeyError, match="node-d"):
        await manager.handle_marker(SNAPSHOT_ID, "node-a", "node-d")
