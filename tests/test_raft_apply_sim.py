"""P9 M2a: every node computes the same result for every log entry, in seeded simulations
(``miniredis.testing.raft_apply_sim``: the real ``state_machine.apply_write`` on a real
``Store`` per node), with the leader-closure mutation caught."""

from __future__ import annotations

import pytest

from miniredis.testing.raft_apply_sim import ApplySimConfig, run_seeds
from miniredis.testing.raft_sim import Violation
from tests.sim_seeds import batch_seeds


@pytest.mark.parametrize("batch", [0, 1])
def test_seeded_runs_give_every_node_the_same_result_for_every_entry(batch: int) -> None:
    """Seeds in batches of 20, on 3 and 5 nodes, with faults: results compared across
    nodes (and replays after restarts), refusals and ":0" replies included."""
    totals = run_seeds(batch_seeds(batch, 2, 20))
    assert totals["compared"] > 3_000, "most results were compared with another node's"
    assert totals["refused"] > 500 and totals["zeros"] > 200, "stale tokens and missing keys came up"


def test_a_leader_only_apply_that_differs_is_caught() -> None:
    """The mutation accepts, on the leader only, a FENCED_SET whose token equals the
    high-water mark (as a command's own apply closure could before M2a)."""
    caught = 0
    for seed in range(1, 21):
        try:
            run_seeds([seed], ApplySimConfig(leader_closure=True))
        except Violation as exc:
            assert "identical results" in str(exc)
            caught += 1
    assert caught >= 18, f"caught on {caught} of 20 seeds"


@pytest.mark.xfail(
    strict=True,
    raises=Violation,
    reason="open (P9): expiry is decided by each node's clock when it applies, so DEL and "
    "EXPIRE of a key at the moment it expires answer differently on different replicas "
    "(state_machine.py, Store._is_expired); an entry would need the leader's time",
)
def test_expiry_at_apply_is_the_same_on_every_node() -> None:
    run_seeds(range(1, 11), ApplySimConfig(expiry=True))
