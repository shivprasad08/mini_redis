"""P6: exactly-once client sessions in seeded simulations (miniredis.testing.raft_session_sim)
and a scripted failover retry, with the unreplicated-dedup mutation caught both ways."""

from __future__ import annotations

import pytest

from miniredis.testing.raft_session_sim import (
    SessionSimConfig,
    SessionSimulation,
    run_failover_retry,
    run_seeds,
)
from miniredis.testing.raft_sim import Violation
from tests.sim_seeds import batch_seeds


@pytest.mark.parametrize(
    "batch,config",
    [(0, SessionSimConfig()), (1, SessionSimConfig()), (2, SessionSimConfig(ttl_ms=1_500))],
    ids=["default-1", "default-2", "short-ttl"],
)
def test_seeded_runs_apply_every_request_at_most_once(batch: int, config: SessionSimConfig) -> None:
    """Seeds in batches of 20, on 3 and 5 nodes, with faults. A short TTL makes sessions
    expire during the run (leaders' clocks drift): requests are refused, never re-applied."""
    totals = run_seeds(batch_seeds(batch, 3, 20), config)  # 60 seeds: always all of them
    assert totals["answered"] > 1_000 and totals["opened"] >= 80
    assert totals["retried"] > 5, "unknown outcomes were retried with their seq"
    assert (totals["expired"] + totals["expired_unknown"] > 0) == (config.ttl_ms < 60_000)


@pytest.mark.parametrize("seed", range(1, 21))
def test_a_retry_after_failover_is_answered_from_the_replicated_table(seed: int) -> None:
    stats = run_failover_retry(seed)
    assert stats["applied_by_n1"] == 1, "n1 committed the write with its NOOP: the window is open"
    assert stats["answered_from_table"] == 1 and stats["answered_seq"] == 1
    assert stats["retried"] == 1


def test_unreplicated_dedup_applies_a_retry_twice_on_every_seed() -> None:
    for seed in range(1, 21):
        with pytest.raises(Violation, match=r"exactly once: n1 applied request .* already applied"):
            run_failover_retry(seed, unreplicated_dedup=True)


def test_unreplicated_dedup_is_caught_in_random_runs_too() -> None:
    """Random faults rarely retry across a failover; the followers' tables then differ
    from the leader's once the logs converge (or a retry is applied twice)."""
    for seed in range(1, 21):
        config = SessionSimConfig(nodes=3 if seed % 2 else 5, unreplicated_dedup=True)
        with pytest.raises(Violation, match="exactly once|the session tables differ"):
            SessionSimulation(seed, config).run()
