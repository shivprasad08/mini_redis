"""P4: election safety in 1,000 seeded simulations (miniredis.testing.raft_sim).

The runs include the term rule on heartbeats, writes and syncs, crashes with
restarts from the persisted term, vote and log, and event-loop stalls on the
leader (a stalled leader is offered a write before anything else when it
resumes). Each mutation test breaks one mechanism of RaftCore and checks that
the simulation catches it, so a passing run is not a vacuous one.
"""

from __future__ import annotations

import pytest

from miniredis.election import raft_core
from miniredis.testing.raft_sim import Violation, run_seeds


def test_a_thousand_seeded_runs_keep_every_safety_invariant() -> None:
    totals = run_seeds(range(1, 1001))
    assert totals["elections"] >= 1000, "every run elects a leader"
    assert totals["acknowledged"] > 10_000, "writes are acknowledged by a majority"
    assert totals["refused_writes"] > 0, (
        "leaders whose lease ran out (stalls, partitions) were offered writes"
    )


def _adopt_without_persisting(orig):
    def adopt(self, term, now):
        orig(self, term, now)
        self._persist(0, None)

    return adopt


def _lease_from_reply_time(orig):
    def on_heartbeat_reply(self, peer, reply, sent_at, now):
        orig(self, peer, reply, now, now)

    return on_heartbeat_reply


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
