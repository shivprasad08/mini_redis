"""P5: log replication safety in 1,000 seeded simulations (miniredis.testing.raft_log_sim),
the scripted Figure 8, stale-voter, step-down, disk-failure and withdrawn-batch scenarios, and one
mutation test per rule: each breaks a rule of the log or the voting rule and checks that the simulation catches it,
so a passing run is not a vacuous one."""

from __future__ import annotations

import pytest

from miniredis.replication import raft_log
from miniredis.replication.raft_log import ORIGIN, Accepted, RaftLog
from miniredis.testing.raft_log_scenarios import (
    run_disk_failure,
    run_figure_8,
    run_resent_before_fsync,
    run_stale_voter,
    run_step_down_in_flight,
    run_withdrawn_batch,
)
from miniredis.testing.raft_log_sim import LogSimConfig, Violation, run_seeds
from tests.sim_seeds import batch_seeds


@pytest.mark.parametrize("batch", range(10))
def test_a_thousand_seeded_runs_keep_every_log_invariant(batch: int) -> None:
    """Seeds 1-1000 in ten batches of 100 (about 4 s each here). PR CI runs 20 per batch
    (tests/sim_seeds.py); the thresholds scale per seed."""
    seeds = batch_seeds(batch, 10, 100)
    totals = run_seeds(seeds)
    assert totals["elections"] >= len(seeds), "every run elects a leader"
    assert totals["committed"] > 50 * len(seeds), "writes are committed"
    assert totals["unknown"] > 0, "some writes time out after they were sent"
    # A leader drops a never-sent write only while it still leads its term (fix 2), and a
    # leader keeps its lease only with a majority up, whose sends are never refused: in
    # this fault model no write is provably unsent (the drop path is covered in-process,
    # with AppendEntries blocked: test_raft_log_cluster.py).
    assert totals["not_applied"] == 0
    # A write's requests start 5 ms after it is handed over and it is decided 2 s later:
    # random runs never withdraw one (the scripted withdrawn batch does, below).
    assert totals["withdrawn"] == 0
    assert totals["repairs"] > 0, "followers' logs are repaired"
    if len(seeds) == 100:  # every 100-seed batch truncates; some 20-seed slices do not
        assert totals["truncations"] > 0, "conflicting entries are truncated"
    assert 0 < totals["settle_ms"] <= LogSimConfig().liveness_bound_s * 1000


@pytest.mark.parametrize("seed", range(1, 21))
def test_the_scripted_scenarios_keep_committed_entries(seed: int) -> None:
    assert run_figure_8(seed)["n4_reelected"] == 0, "n4 cannot win once X is committed"
    assert run_stale_voter(seed)["n3_elected"] == 0, "n1 and n2 refuse a candidate without X"
    assert run_step_down_in_flight(seed)["x_applied"] == 1, "the next leader commits X, answered unknown"
    disk = run_disk_failure(seed)
    assert disk["x_committed"] == 0, "n2 halted with X unwritten: n0 cannot count it"
    assert disk["n3_elected"] == 1, "the others elect a leader without the halted node"
    resent = run_resent_before_fsync(seed)
    assert resent["resent"] >= 1, "n0 resent X while n2's fsync of it had not returned"
    assert resent["x_committed"] == 0, "n2 answers only once X is durable: n0 cannot count it"
    assert resent["n3_elected"] == 1, "a leader without X is elected, legally"


def _commit_by_counting(log, term, own, matches, voters, leader):
    """Figure 8 broken: commit whatever a majority holds, whatever its term."""
    voters = set(voters)
    held = sorted((own if v == leader else matches.get(v, ORIGIN) for v in voters), reverse=True)
    return max(log.commit, held[len(voters) // 2])


def _apply_before_commit(orig):
    def take_committed(self):
        self.commit = max(self.commit, self.last())
        return orig(self)

    return take_committed


def _no_consistency_check(orig):
    def accept(self, prev, entries, leader_commit):
        if self.contains(prev):
            return orig(self, prev, entries, leader_commit)
        for entry in entries:  # append whatever continues the local log, wherever prev is
            if entry.position not in self._index:
                try:
                    self.append(entry)
                except ValueError:
                    break
        return Accepted(True, match=self.last())

    return accept


def test_the_simulation_catches_applying_before_commit(monkeypatch) -> None:
    monkeypatch.setattr(RaftLog, "take_committed", _apply_before_commit(RaftLog.take_committed))
    # A follower that applied entries it must later truncate: "drop committed entries".
    with pytest.raises(Violation, match="state machine safety|not applied|without committed|drop committed"):
        run_seeds(range(1, 101))


def test_the_simulation_catches_a_missing_consistency_check(monkeypatch) -> None:
    monkeypatch.setattr(RaftLog, "accept", _no_consistency_check(RaftLog.accept))
    with pytest.raises(Violation, match="state machine safety|log matching|without committed"):
        run_seeds(range(1, 101))


def test_figure_8_catches_committing_an_older_term_by_counting(monkeypatch) -> None:
    monkeypatch.setattr(raft_log, "commit_position", _commit_by_counting)
    with pytest.raises(Violation, match="without committed entry"):
        for seed in range(1, 21):
            run_figure_8(seed)


def test_the_stale_voter_scenario_catches_voting_on_the_applied_position() -> None:
    with pytest.raises(Violation, match="without committed entry"):
        for seed in range(1, 21):
            run_stale_voter(seed, vote_on_applied=True)


@pytest.mark.parametrize(
    "mutation,message",
    [
        ({"forget_cancelled_sends": True}, "counts .* as never sent, but it was sent"),
        ({"drop_after_step_down": True}, "outside AppendEntries, not leading its term"),
    ],
    ids=["fix_1_removed", "fix_2_removed"],
)
def test_the_step_down_scenario_catches_each_fix_removed(mutation, message) -> None:
    """Item (p) stress, seed 1: with fix 1 removed the leader forgets the request in
    flight at its step-down; with fix 2 removed it truncates its log after it."""
    for seed in range(1, 21):
        with pytest.raises(Violation, match=message):
            run_step_down_in_flight(seed, **mutation)


def test_the_resend_scenario_catches_an_ack_from_memory_before_the_fsync() -> None:
    """P9 (b) follower guard removed: a resent AppendEntries that only matches X in memory
    is answered at once, before n2's fsync of X returned. n0 commits X with it, n2 loses
    X when it crashes with n0, and a leader is elected without committed X."""
    for seed in range(1, 21):
        with pytest.raises(Violation, match="without committed entry"):
            run_resent_before_fsync(seed, ack_matched_before_durable=True)


def test_the_disk_failure_scenario_catches_memory_before_disk() -> None:
    """A follower that takes entries into memory although its disk write failed, and goes
    on answering, acknowledges X without holding it on disk: X is committed, the
    follower loses it at its restart, and a leader is elected without X."""
    for seed in range(1, 21):
        with pytest.raises(Violation, match="without committed entry"):
            run_disk_failure(seed, memory_before_disk=True)


@pytest.mark.parametrize("seed", range(1, 21))
def test_a_write_whose_requests_are_all_queued_is_withdrawn_and_its_batch_resent(seed: int) -> None:
    """X's requests all still wait in n0's links at its deadline: they are withdrawn
    (never delivered: checked) and X is answered "not applied". Y, which they also
    carried and which was sent before, stays, is sent again and is committed."""
    stats = run_withdrawn_batch(seed)
    assert stats["withdrawn"] > 0 and stats["x_not_applied"] == 1 and stats["not_applied"] == 1
    assert stats["unknown"] == 1, "Y was sent: its outcome is unknown, never 'not applied'"
    assert stats["y_applied"] == 1, "Y is resent and committed everywhere"


@pytest.mark.parametrize("seed", range(1, 21))
def test_a_write_that_reuses_a_dropped_position_is_not_taken_for_the_dropped_one(seed: int) -> None:
    """X was dropped ("not applied") before it left n0, so the next write Z takes X's
    position. Applying Z is correct: the check must not confuse it with X (it keyed
    refused writes by position alone; read simulator seed 107 hit it, P9 M2e)."""
    stats = run_withdrawn_batch(seed, then_write=True)
    assert stats["x_not_applied"] == 1 and stats["z_at_x"] == 1 and stats["z_applied"] == 1


@pytest.mark.parametrize("seed", range(1, 21))
def test_a_started_request_is_never_withdrawn(seed: int) -> None:
    """n0's link to n1 starts a request carrying X: X stays counted as sent (unknown)."""
    stats = run_withdrawn_batch(seed, fast=frozenset({"n1"}))
    assert stats["x_reached"] == 1 and stats["x_not_applied"] == 0 and stats["not_applied"] == 0


@pytest.mark.parametrize(
    "mutation,fast,message",
    [
        ("withdraw_started", {"n1"}, "counts .* as never sent, but it was sent|withdrawn, but delivered"),
        ("drop_withdrawn_batch", set(), "drops .*, which was sent"),
    ],
)
def test_the_withdrawn_batch_scenario_catches_each_mutation(mutation, fast, message) -> None:
    """Withdrawing a request the link has started, or dropping the earlier entries of a
    withdrawn request (Y, already sent), is caught on every seed."""
    for seed in range(1, 21):
        with pytest.raises(Violation, match=message):
            run_withdrawn_batch(seed, fast=frozenset(fast), **{mutation: True})
