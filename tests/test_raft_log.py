"""P5: the pure Raft log (miniredis.replication.raft_log): the consistency check, log
repair, the commit rule (Figure 8) and applying committed entries in order."""

from __future__ import annotations

import pytest

from miniredis.replication.raft_log import ORIGIN, Entry, LogSafetyError, RaftLog, commit_position

VOTERS = ["a", "b", "c", "d", "e"]


def log_of(*positions: tuple[int, int], commit=None) -> RaftLog:
    return RaftLog(entries=[Entry(t, s) for t, s in positions], commit=commit)


def test_positions_chain_through_terms() -> None:
    log = log_of((1, 1), (1, 2), (3, 1))
    assert log.last() == (3, 1) and log.before((3, 1)) == (1, 2) and log.before((1, 1)) == ORIGIN
    assert log.next_position(3) == (3, 2) and log.next_position(4) == (4, 1)
    assert [e.position for e in log.after((1, 1))] == [(1, 2), (3, 1)]
    assert [e.position for e in log.after(ORIGIN, limit=1)] == [(1, 1)]
    with pytest.raises(ValueError, match="does not continue"):
        log.append(Entry(3, 3))
    with pytest.raises(ValueError, match="does not continue"):
        log.append(Entry(2, 1))  # an older term


def test_a_follower_without_prev_refuses_with_its_commit_as_the_hint() -> None:
    follower = log_of((1, 1), (1, 2), (1, 3), commit=(1, 2))
    result = follower.accept((2, 4), [Entry(2, 5)], leader_commit=(2, 5))
    assert not result.success and result.hint == (1, 2)
    assert follower.last() == (1, 3), "a refusal changes nothing"


def test_matching_entries_are_kept_and_a_conflicting_suffix_is_replaced() -> None:
    follower = log_of((1, 1), (1, 2), (2, 1), (2, 2), commit=(1, 2))
    result = follower.accept((1, 2), [Entry(3, 1), Entry(3, 2)], leader_commit=(3, 1))
    assert result.success and result.match == (3, 2) and result.truncated_to == (1, 2)
    assert [e.position for e in follower.entries] == [(1, 1), (1, 2), (3, 1), (3, 2)]
    assert follower.commit == (3, 1)


def test_a_late_shorter_request_never_truncates_what_follows() -> None:
    follower = log_of((1, 1), (1, 2), (1, 3))
    result = follower.accept((1, 1), [Entry(1, 2)], leader_commit=(1, 3))
    assert result.success and result.match == (1, 2) and result.truncated_to is None
    assert follower.last() == (1, 3)
    assert follower.commit == (1, 2), "commit only up to what this request matched"


def test_dropping_a_committed_entry_is_a_safety_error() -> None:
    follower = log_of((1, 1), (1, 2), commit=(1, 2))
    with pytest.raises(LogSafetyError):
        follower.accept((1, 1), [Entry(2, 1)], leader_commit=ORIGIN)
    with pytest.raises(LogSafetyError):
        follower.truncate_after((1, 1))


def test_commit_needs_a_majority_and_an_entry_of_the_current_term() -> None:
    leader = log_of((1, 1), (1, 2), (2, 1), commit=(1, 1))
    matches = {"b": (1, 2), "c": (1, 2)}
    # Figure 8: (1, 2) is on a majority, but it is from term 1 and this leader is in term 2.
    assert commit_position(leader, 2, (2, 1), matches, VOTERS, "a") == (1, 1)
    matches["b"] = (2, 1)
    assert commit_position(leader, 2, (2, 1), matches, VOTERS, "a") == (1, 1), "two of five"
    matches["c"] = (2, 1)
    assert commit_position(leader, 2, (2, 1), matches, VOTERS, "a") == (2, 1), "commits (1, 2) with it"
    assert commit_position(leader, 2, (2, 1), {"b": (2, 1)}, ["a", "b", "c"], "a") == (2, 1)
    assert commit_position(leader, 2, (2, 1), {"b": (2, 1)}, ["b", "c"], "a") == (1, 1), (
        "a leader outside the voter set does not count itself"
    )


def test_committed_entries_are_applied_once_in_order() -> None:
    log = log_of((1, 1), (1, 2), (1, 3))
    assert log.take_committed() == []
    log.advance_commit((1, 2))
    assert [e.position for e in log.take_committed()] == [(1, 1), (1, 2)]
    assert log.take_committed() == []
    log.advance_commit((1, 3))
    assert [e.position for e in log.take_committed()] == [(1, 3)]
    assert not log.advance_commit((1, 2)), "the commit never moves back"


def test_a_snapshot_resets_the_log_and_compaction_keeps_unapplied_entries() -> None:
    log = log_of((1, 1), (1, 2), (1, 3), (1, 4), commit=(1, 3))
    log.take_committed()
    assert log.compact_to((1, 4)) == 0, "never past the applied position"
    assert log.compact_to((1, 3), keep=1) == 2  # P7: up to a snapshot at (1, 3), one trailing entry kept
    assert log.base == (1, 2) and [e.position for e in log.entries] == [(1, 3), (1, 4)]
    assert log.compact_to((1, 3)) == 1
    assert log.base == (1, 3) and [e.position for e in log.entries] == [(1, 4)]
    assert log.contains((1, 3)) and not log.contains((1, 2))
    assert log.accept((1, 3), [Entry(1, 4), Entry(1, 5)], (1, 5)).success
    log.reset((5, 9))
    assert (log.base, log.last(), log.commit, log.applied) == ((5, 9), (5, 9), (5, 9), (5, 9))
