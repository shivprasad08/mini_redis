"""P7: snapshots, log compaction and InstallSnapshot in 1,000 seeded simulations
(miniredis.testing.raft_snapshot_sim), seven scripted windows (raft_snapshot_scenarios),
and one mutation per rule, each caught on 20 of 20 seeds, so a passing run is not a
vacuous one."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from typing import Any

import pytest

from miniredis.testing import raft_snapshot_scenarios as scenarios
from miniredis.testing.raft_sim import Violation
from miniredis.testing.raft_snapshot_sim import SnapSimConfig, SnapSimulation, run_seeds
from tests.sim_seeds import batch_seeds

SEEDS = range(1, 21)


@pytest.mark.parametrize("batch", range(10))
def test_a_thousand_seeded_runs_keep_every_snapshot_invariant(batch: int) -> None:
    """Seeds 1-1000 in ten batches of 100 (about 5 s each here), on 3 and 5 nodes. PR CI
    runs 20 per batch (tests/sim_seeds.py); the thresholds scale per seed."""
    seeds = batch_seeds(batch, 10, 100)
    n = len(seeds)
    totals = run_seeds(seeds)
    assert totals["elections"] >= n and totals["committed"] > 50 * n
    assert totals["snapshots"] > 30 * n and totals["compacted"] > 200 * n, "logs are cut"
    assert totals["installs"] > n, "lagging followers catch up through InstallSnapshot"
    assert totals["streams"] > totals["installs"], "some streams break (crashes, loss) and are retried"
    assert totals["kept_pinned"] > 0, "a newer snapshot found a file being streamed"
    assert totals["deduplicated"] > 10 * n, "retries are answered from the session table"
    assert 0 < totals["settle_ms"] <= SnapSimConfig().liveness_bound_s * 1000


# (scenario, the stat that shows its window opened and the rule held, its mutation, the violation)
CASES: list[tuple[Callable[..., dict[str, int]], str, int, str, str]] = [
    (
        scenarios.run_crash_before_durable,
        "snapshot_lost",
        1,
        "cut_before_durable",
        r"restarts with its snapshot at .* its log cut up to",
    ),
    (
        scenarios.run_overlapping_install,
        "n2_held_uncommitted",
        1,
        "replay_overlap",
        r"n2 applies .* again, after",
    ),
    (scenarios.run_restart_with_trail, "n1_trail", 2, "replay_overlap", r"n1 applies .* again, after"),
    (scenarios.run_stale_install, "redelivered", 1, "install_older", r"n2's commit went back"),
    (
        scenarios.run_retry_after_install,
        "retry_answered",
        3,
        "no_session_table",
        r"exactly once: n2 applies write 1 again",
    ),
    (
        scenarios.run_uncommitted_snapshot,
        "n0_snapshots_while_cut",
        0,
        "snapshot_uncommitted",
        r"state machine safety: n0's snapshot",
    ),
    (
        scenarios.run_snapshot_during_stream,
        "kept_pinned",
        1,
        "unpinned_stream",
        r"n0 streams snapshot .* its file was deleted",
    ),
]


@pytest.mark.parametrize(
    "scenario,stat,expected,mutation,violation", CASES, ids=[c[3] + ":" + c[0].__name__ for c in CASES]
)
def test_each_window_holds_and_its_mutation_is_caught_on_every_seed(
    scenario: Callable[..., dict[str, Any]], stat: str, expected: int, mutation: str, violation: str
) -> None:
    for seed in SEEDS:
        assert scenario(seed)[stat] == expected, f"seed {seed}"
        with pytest.raises(Violation, match=violation):
            scenario(seed, **{mutation: True})


@pytest.mark.parametrize(
    "mutation", ["install_older", "no_session_table", "replay_overlap", "unpinned_stream"]
)
def test_random_runs_catch_the_mutations_too(mutation: str) -> None:
    """Random faults open these windows on some seeds (the scripted ones above on all)."""
    caught = 0
    flag: dict[str, Any] = {mutation: True}
    for seed in SEEDS:
        try:
            config = replace(SnapSimConfig(nodes=3 if seed % 2 else 5), **flag)
            SnapSimulation(seed, config).run()
        except Violation:
            caught += 1
    assert caught >= 3, f"{mutation}: caught on {caught} of 20 random seeds"
