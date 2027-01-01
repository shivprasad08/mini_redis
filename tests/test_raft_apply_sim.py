"""P9 M2a: every node computes the same result for every log entry, in seeded simulations
(``miniredis.testing.raft_apply_sim``: the real ``state_machine.apply_write`` on a real
``Store`` per node), with the leader-closure mutation caught; and (item (t)) the same
with expiry, each entry applied at the leader's timestamp, with the local-clock and
timestamp-floor mutations caught."""

from __future__ import annotations

import pytest

from miniredis.testing.raft_apply_sim import ApplySimConfig, run_seeds, run_slower_leader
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


@pytest.mark.parametrize("batch", [0, 1])
def test_expiry_at_apply_is_the_same_on_every_node(batch: int) -> None:
    """Item (t), fixed in P9: deadlines pass during the run, each node on its own drifting
    clock; every entry applies at the leader's timestamp, so DEL, EXPIRE and background
    expiry of a key at the moment it expires give the same result on every node."""
    totals = run_seeds(batch_seeds(batch, 2, 20), ApplySimConfig(expiry=True))
    assert totals["compared"] > 3_000
    assert totals["expired"] > 30, "background expiry removed keys that had expired"


def test_applying_at_the_local_clock_is_caught() -> None:
    """The mutation applies every entry at the node's own clock (expiry before P9)."""
    caught = 0
    for seed in range(1, 21):
        try:
            run_seeds([seed], ApplySimConfig(expiry=True, local_clock=True))
        except Violation:
            caught += 1
    assert caught >= 18, f"caught on {caught} of 20 seeds"


def test_a_timestamp_below_the_previous_one_is_caught() -> None:
    """The mutation stamps entries with the leader's clock alone: a new leader whose clock
    is behind the previous leader's goes back (caught only on seeds with such a leader)."""
    caught = 0
    for seed in range(1, 41):
        try:
            run_seeds([seed], ApplySimConfig(expiry=True, no_floor=True))
        except Violation as exc:
            assert "timestamps never go back" in str(exc)
            caught += 1
    assert caught >= 5, f"caught on {caught} of 40 seeds"


@pytest.mark.parametrize("seed", range(1, 21))
def test_a_slower_clock_leader_never_stamps_below_the_previous_leader(seed: int) -> None:
    """Scripted: n1, 60 s behind n0, is elected after n0's writes reached it. Its entries
    are stamped at or above n0's (the floor), and without the floor the check catches it."""
    stats = run_slower_leader(seed)
    assert stats["behind_ms"] > 50_000, "the new leader's clock really was behind"
    assert stats["lowest_new_ms"] >= stats["floor_ms"]
    with pytest.raises(Violation, match="timestamps never go back"):
        run_slower_leader(seed, no_floor=True)
