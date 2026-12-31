"""P4: election safety in 1,000 seeded simulations (miniredis.testing.raft_sim).

The runs include the term rule on heartbeats, writes and syncs, crashes with
restarts from the persisted term, vote and log, and event-loop stalls on the
leader (a stalled leader is offered a write before anything else when it
resumes). Every run ends with a liveness check: once faults stop, a leader that
every node follows is elected within 3 * (T_min + T_max) + 1.5 s. The fast-restart
scenario restarts the leader before its followers time out, with and without its
write log (PR #24). Each mutation test breaks one mechanism of RaftCore and checks
that the simulation catches it, so a passing run is not a vacuous one.
"""

from __future__ import annotations

import pytest

from miniredis.election import raft_core
from miniredis.testing.raft_sim import SimConfig, Violation, run_fast_restart, run_seeds
from tests.sim_seeds import batch_seeds


@pytest.mark.parametrize("batch", range(10))
def test_a_thousand_seeded_runs_keep_every_safety_invariant(batch: int) -> None:
    """Seeds 1-1000 in ten batches of 100, so each test stays far below the per-test
    timeout on a slow CI runner (each batch takes about 4 s at half a CPU). PR CI runs
    20 per batch (tests/sim_seeds.py); the thresholds scale per seed."""
    seeds = batch_seeds(batch, 10, 100)
    totals = run_seeds(seeds)
    assert totals["elections"] >= len(seeds), "every run elects a leader"
    assert totals["acknowledged"] > 50 * len(seeds), "writes are acknowledged by a majority"
    assert totals["refused_writes"] > 0, (
        "leaders whose lease ran out (stalls, partitions) were offered writes"
    )
    assert 0 < totals["settle_ms"] <= SimConfig().liveness_bound_s * 1000


@pytest.mark.parametrize("nodes", [3, 5])
@pytest.mark.parametrize("lose_data", [False, True], ids=["data-kept", "data-lost"])
def test_a_fast_leader_restart_elects_a_leader_in_a_newer_term(lose_data: bool, nodes: int) -> None:
    """The restarted leader starts as a follower in its old term; a leader of a newer
    term follows within the bound. With its data kept the restarted node may win again;
    with its write log lost it never does."""
    won = sum(run_fast_restart(seed, lose_data, nodes)["restarted_won"] for seed in range(1, 201))
    if lose_data:
        assert won == 0
    else:
        assert 0 < won < 200, "both outcomes occur: the restarted node and another one win"


def _adopt_without_persisting(orig):
    def adopt(self, term, now):
        orig(self, term, now)
        self._persist(0, None)

    return adopt


def _lease_from_reply_time(orig):
    def on_heartbeat_reply(self, peer, reply, sent_at, now):
        orig(self, peer, reply, now, now)

    return on_heartbeat_reply


def test_the_liveness_check_catches_voters_that_never_vote(monkeypatch) -> None:
    monkeypatch.setattr(raft_core.RaftCore, "sticky", lambda self, now: True)
    with pytest.raises(Violation, match="no leader"):
        run_seeds(range(1, 11))


def test_the_fast_restart_scenario_catches_a_missing_voting_rule(monkeypatch) -> None:
    monkeypatch.setattr(raft_core.RaftCore, "log_ok", lambda self, epoch, sequence: True)
    with pytest.raises(Violation, match="lost its writes|without acknowledged write"):
        for seed in range(1, 201):
            run_fast_restart(seed, lose_data=True)


@pytest.mark.parametrize(
    ("owner", "attribute", "broken", "caught"),
    [
        (
            raft_core.RaftTimings,
            "lease_s",
            property(lambda self: self.election_timeout_s * 1.6),
            "two valid leases",
        ),
        (raft_core.RaftCore, "on_heartbeat_reply", _lease_from_reply_time, "two valid leases"),
        (raft_core.RaftCore, "sticky", lambda self, now: False, "two valid leases"),
        (
            raft_core.RaftCore,
            "lease_valid",
            lambda self, now: self.role == raft_core.LEADER,
            "lease|write after",
        ),
        (raft_core.RaftCore, "log_ok", lambda self, epoch, sequence: True, "without acknowledged write"),
        (raft_core.RaftCore, "_adopt", _adopt_without_persisting, "went back|two leaders"),
    ],
    ids=[
        "lease-longer-than-timeout",
        "lease-from-reply-time",
        "no-stickiness",
        "no-lease",
        "no-voting-rule",
        "term-not-persisted",
    ],
)
def test_the_simulation_catches_a_broken_mechanism(monkeypatch, owner, attribute, broken, caught) -> None:
    if callable(broken) and broken.__name__.startswith("_"):
        broken = broken(getattr(owner, attribute))
    monkeypatch.setattr(owner, attribute, broken)
    with pytest.raises(Violation, match=caught):
        run_seeds(range(1, 1001))
