"""P9 b: the log simulator with writes that become durable later (``raft_log_disk``),
seeded runs and the scripted dropped-before-durable window, with a mutation test for
each rule that waits for the disk."""

from __future__ import annotations

import pytest

from miniredis.testing.raft_log_disk import run_dropped_before_durable, run_seeds
from miniredis.testing.raft_sim import Violation
from tests.sim_seeds import batch_seeds

NOT_APPLIED = "a write answered 'not applied'"


@pytest.mark.parametrize("disk_delay_s", [0.02, 0.1])
@pytest.mark.parametrize("batch", range(3))
def test_seeded_runs_with_writes_durable_later_keep_every_log_invariant(
    batch: int, disk_delay_s: float
) -> None:
    """Seeds 1-300 in three batches of 100, at two disk delays (about 5 s a batch here)."""
    seeds = batch_seeds(batch, 3, 100)
    totals = run_seeds(seeds, disk_delay_s=disk_delay_s)
    assert totals["committed"] > 50 * len(seeds), "writes are committed"
    assert totals["held_acks"] > 0, "successes wait for the follower's writes"
    assert totals["not_applied"] > 0, "slow links: writes are dropped, never sent"
    assert totals["held_refusals"] > 0, "answered only once the truncation is durable"
    assert totals["lost_writes"] > 0, "crashes lose writes that were not durable yet"


def test_a_refusal_before_the_truncation_is_durable_is_caught_by_random_seeds() -> None:
    """The mutation (P9 b before ``NodeLog.dropped_durable``): 10 of seeds 1-300 catch
    it at either delay; the first is seed 23 at 0.02 s."""
    with pytest.raises(Violation, match=NOT_APPLIED):
        run_seeds(range(1, 301), early_refusal=True)


def test_a_success_before_the_writes_are_durable_is_caught_by_a_seeded_run() -> None:
    """The follower guard removed: it needs a follower and then its leader to crash
    inside the disk window, which random seeds open rarely (4 of seeds 301-2300 at
    0.1 s; seed 891 is the first). The scripted scenario is ``run_resent_before_fsync``."""
    with pytest.raises(Violation, match=r"leads term \d+ without committed entry"):
        run_seeds([891], early_ack=True, disk_delay_s=0.1)


@pytest.mark.parametrize("seed", range(1, 21))
def test_a_dropped_write_is_not_applied_only_once_its_truncation_is_durable(seed: int) -> None:
    stats = run_dropped_before_durable(seed)
    assert stats["window"] == stats["x_back"] == 1, "the crash lost the truncation: X is back"
    assert stats["x_committed"] == 1, "the restarted leader committed X, never answered 'not applied'"


def test_a_refusal_before_the_truncation_is_durable_is_caught_on_every_seed() -> None:
    for seed in range(1, 21):
        with pytest.raises(Violation, match=NOT_APPLIED):
            run_dropped_before_durable(seed, early_refusal=True)
