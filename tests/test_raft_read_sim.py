"""P6: linearizable reads in seeded simulations (miniredis.testing.raft_read_sim) and
two scripted scenarios (raft_read_scenarios), with one mutation test per rule: each
breaks a rule of the read path and checks that the read invariant catches it (every
read sees every write committed before it arrived), so a passing run is not vacuous."""

from __future__ import annotations

import pytest

from miniredis.election import raft_core
from miniredis.testing.raft_read_scenarios import (
    run_deposed_lease,
    run_late_answer_after_timeout,
    run_read_joins_inflight,
    run_unlearned_commit,
)
from miniredis.testing.raft_read_sim import ReadSimConfig, ReadSimulation, run_seeds
from miniredis.testing.raft_sim import Violation
from tests.sim_seeds import batch_seeds

WIDE_APPLY_LAG_S = 0.2  # nodes apply up to 200 ms after commit: the leader's lag window is wide open
STALE = "stale read: .* was committed before it arrived"


@pytest.mark.parametrize(
    "batch,config",
    [
        *((b, ReadSimConfig()) for b in range(3)),
        *((b, ReadSimConfig(lease_reads=False)) for b in range(3, 5)),
        (5, ReadSimConfig(apply_delay_s=WIDE_APPLY_LAG_S)),
        (6, ReadSimConfig(apply_delay_s=WIDE_APPLY_LAG_S, lease_reads=False)),
    ],
    ids=["lease-1", "lease-2", "lease-3", "readindex-1", "readindex-2", "lease-lag", "readindex-lag"],
)
def test_seeded_runs_serve_every_read_linearizably(batch: int, config: ReadSimConfig) -> None:
    """Seeds in batches of 20 (about 3 s each here), on 3 and 5 nodes, with faults."""
    totals = run_seeds(batch_seeds(batch, 7, 20), config)  # 140 seeds: always all of them
    assert totals["follower"] > 500 and totals["read_index"] > 100, "every kind of read is served"
    assert (totals["lease"] > 100) == config.lease_reads
    assert totals["committed"] > 1_000, "writes are committed meanwhile"


@pytest.mark.parametrize("kind", ["lease", "read_index", "follower"])
def test_serving_before_applied_reaches_the_read_index_is_caught_on_every_seed(kind: str) -> None:
    """Leader (lease, ReadIndex) and follower reads alike: served before this node has
    applied up to the read index, a read misses writes committed before it."""
    config = ReadSimConfig(
        apply_delay_s=WIDE_APPLY_LAG_S, lease_reads=kind == "lease", serve_before_applied=frozenset({kind})
    )
    for seed in range(1, 21):
        sim = ReadSimulation(seed, config)
        with pytest.raises(Violation, match=rf"stale read: .* \({kind}, "):
            sim.run()


@pytest.mark.parametrize("lease_reads", [True, False], ids=["lease", "readindex"])
@pytest.mark.parametrize("seed", range(1, 21))
def test_a_follower_read_waits_for_a_readindex_request_sent_after_it_arrived(
    seed: int, lease_reads: bool
) -> None:
    """P9 M2e: a read that arrives while its follower's ReadIndex request is out waits
    for the next request, so it sees X, committed before it arrived."""
    stats = run_read_joins_inflight(seed, lease_reads=lease_reads)
    assert stats["x_committed"] == stats["window"] == 1, "the window is open"
    assert stats["served"] == 2, "R1, then R2 from the next request"


@pytest.mark.parametrize("lease_reads", [True, False], ids=["lease", "readindex"])
def test_a_follower_read_joining_the_request_already_out_is_caught_on_every_seed(lease_reads: bool) -> None:
    for seed in range(1, 21):
        with pytest.raises(Violation, match=r"stale read: n1 served read \d+ \(follower, "):
            run_read_joins_inflight(seed, lease_reads=lease_reads, join_inflight=True)


@pytest.mark.parametrize("lease_reads", [True, False], ids=["lease", "readindex"])
@pytest.mark.parametrize("seed", range(1, 21))
def test_a_late_answer_to_an_abandoned_request_serves_only_reads_older_than_it(
    seed: int, lease_reads: bool
) -> None:
    """P9 M2e, the timeout path: Q1 (for R1) is answered after it was abandoned and Q2
    sent; R2 arrived between Q1 and Q2. Q1's late answer serves R1 only; R2 waits for a
    request sent after it arrived, and sees X, committed before it arrived."""
    stats = run_late_answer_after_timeout(seed, lease_reads=lease_reads)
    assert stats["x_committed"] == stats["window"] == stats["replaced"] == 1, "the window is open"
    assert stats["late_served"] == stats["r2_waits"] == 1, "the late answer serves R1, not R2"
    assert stats["served"] == 2, "R1, then R2 from a later request"


@pytest.mark.parametrize("lease_reads", [True, False], ids=["lease", "readindex"])
def test_a_late_answer_serving_reads_of_the_next_request_is_caught_on_every_seed(lease_reads: bool) -> None:
    for seed in range(1, 21):
        with pytest.raises(Violation, match=r"stale read: n1 served read \d+ \(follower, "):
            run_late_answer_after_timeout(seed, lease_reads=lease_reads, share_abandoned=True)


@pytest.mark.parametrize("lease_reads", [True, False], ids=["lease", "readindex"])
@pytest.mark.parametrize("seed", range(1, 21))
def test_a_new_leader_serves_only_once_its_noop_is_applied(seed: int, lease_reads: bool) -> None:
    stats = run_unlearned_commit(seed, lease_reads=lease_reads)
    assert stats["x_unlearned"] == stats["n1_behind_at_election"] == 1, "the window is open"
    assert stats["n1_served"] == 1, "served after its NOOP is applied"


@pytest.mark.parametrize("lease_reads", [True, False], ids=["lease", "readindex"])
def test_serving_before_the_noop_is_applied_is_caught_on_every_seed(lease_reads: bool) -> None:
    for seed in range(1, 21):
        with pytest.raises(Violation, match=STALE):
            run_unlearned_commit(seed, lease_reads=lease_reads, serve_before_noop=True)


@pytest.mark.parametrize("lease_reads", [True, False], ids=["lease", "readindex"])
@pytest.mark.parametrize("seed", range(1, 21))
def test_a_deposed_leader_serves_nothing_once_a_newer_leader_commits(seed: int, lease_reads: bool) -> None:
    stats = run_deposed_lease(seed, lease_reads=lease_reads)
    assert stats["n2_elected"] == stats["y_committed"] == 1
    assert stats["n0_lease_valid"] == 0, "stickiness: n2 was elected only after n0's lease ended"
    assert stats["n0_served"] == 0


def test_without_stickiness_a_lease_read_is_caught(monkeypatch) -> None:
    """Both checks catch it: two valid leases, and (with that check off) the stale read."""
    monkeypatch.setattr(raft_core.RaftCore, "sticky", lambda self, now: False)
    for seed in range(1, 21):
        with pytest.raises(Violation, match="two valid leases"):
            run_deposed_lease(seed)
        with pytest.raises(Violation, match=rf"{STALE}|stale read: n0 served read 1 \(lease, "):
            run_deposed_lease(seed, check_leases=False)


def test_without_stickiness_readindex_still_refuses_and_skipping_its_round_is_caught(monkeypatch) -> None:
    """ReadIndex does not rely on the lease: n0's round is acknowledged by no majority,
    so it serves nothing. Serving without the round is caught."""
    monkeypatch.setattr(raft_core.RaftCore, "sticky", lambda self, now: False)
    for seed in range(1, 21):
        stats = run_deposed_lease(seed, check_leases=False, lease_reads=False)
        assert stats["n0_lease_valid"] == 1 and stats["n0_served"] == 0
        with pytest.raises(Violation, match=r"stale read: n0 served read 1 \(read_index, "):
            run_deposed_lease(seed, check_leases=False, lease_reads=False, skip_confirmation=True)
