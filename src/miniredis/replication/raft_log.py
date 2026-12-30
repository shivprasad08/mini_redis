"""Raft log replication for one node, as a pure state machine (P5): no I/O, no clock.

Raft paper §5.3 (log replication, the consistency check, repairing a follower's log)
and §5.4 (safety: committing entries from the current term only, Figure 8). The
driver (``replication.log_replicator`` on the leader, the ``AppendEntries`` servicer on
a follower) persists what this module decides; the simulator
(``testing.raft_log_sim``, scenarios in ``testing.raft_log_scenarios``) runs it under faults.

Positions
─────────
An entry is named by (term, sequence in that term), the ledger's epoch/seq: the first
entry of a term is (T, 1), the next (T, 2). Every node that holds an entry holds the
same entry under that name (one leader per term), and positions along any log
increase in tuple order, so a log is a chain of positions. The entry before (T, 1)
is whatever the leader's log held when its term began.

A log starts at a *base*: (0, 0), or the position of the snapshot it was installed
from. The base counts as committed and applied.

Follower: ``accept`` (AppendEntries)
────────────────────────────────────
The request names ``prev``, the position right before its entries in the leader's
log. A follower whose log does not hold ``prev`` refuses, and sends back its commit
position as the hint: committed entries are in every later leader's log (§5.4.1), so
the leader resends from there in one step. Otherwise the follower keeps the entries
it shares with the request, drops everything after the first difference (only
uncommitted entries can differ: dropping a committed one is a safety violation and
raises) and appends the rest. Its commit moves to min(leader's commit, the last entry
the request matched).

Leader: ``commit_position``
───────────────────────────
The highest position that a majority of the voters hold (the leader counts its own
durable last entry), and only if that entry is from the leader's current term: an
entry of an earlier term is committed by the first entry of the current term after it
(the leader's NOOP), never by counting replicas (Figure 8).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

Position = tuple[int, int]
ORIGIN: Position = (0, 0)


class LogSafetyError(AssertionError):
    """A request would drop a committed entry: a broken invariant, never a normal refusal."""


@dataclass(frozen=True)
class Entry:
    term: int
    seq: int
    data: Any = field(default=None, compare=False)  # the write; opaque to the log

    @property
    def position(self) -> Position:
        return (self.term, self.seq)


@dataclass(frozen=True)
class Accepted:
    """A follower's answer to one AppendEntries request (the term rule is the caller's)."""

    success: bool
    match: Position = ORIGIN  # success: the last position that now matches the leader's log
    hint: Position = ORIGIN  # refusal: the follower's commit position, where the leader resumes
    truncated_to: Position | None = None  # entries after this position were dropped first
    appended: tuple[Entry, ...] = ()
    commit: Position = ORIGIN  # success: the follower's commit position afterwards


class RaftLog:
    """One node's log: a base, entries after it, a commit and an applied position."""

    def __init__(
        self, base: Position = ORIGIN, entries: Iterable[Entry] = (), commit: Position | None = None
    ):
        self.base = base
        self.entries: list[Entry] = []
        self._index: dict[Position, int] = {}
        for entry in entries:
            self.append(entry)
        self.commit = max(base, commit or base)
        if self.commit != base and not self.contains(self.commit):
            raise ValueError(f"commit {self.commit} is not in the log")
        self.applied = base

    # ── queries ──────────────────────────────────────────────────────

    def last(self) -> Position:
        return self.entries[-1].position if self.entries else self.base

    def contains(self, position: Position) -> bool:
        return position == self.base or position in self._index

    def entry(self, position: Position) -> Entry:
        return self.entries[self._index[position]]

    def after(self, position: Position, limit: int = 64) -> list[Entry]:
        """The entries right after *position* (which must be in the log)."""
        start = 0 if position == self.base else self._index[position] + 1
        return self.entries[start : start + limit]

    def before(self, position: Position) -> Position:
        """The position right before the entry at *position*."""
        index = self._index[position]
        return self.entries[index - 1].position if index else self.base

    def next_position(self, term: int) -> Position:
        last = self.last()
        return (term, last[1] + 1) if last[0] == term else (term, 1)

    # ── changes ──────────────────────────────────────────────────────

    def append(self, entry: Entry) -> None:
        """Append an entry that continues this log (the leader's own, or a follower's)."""
        last = self.last()
        position = entry.position
        if not _continues(last, position):
            raise ValueError(f"entry {position} does not continue the log after {last}")
        self._index[position] = len(self.entries)
        self.entries.append(entry)

    def truncate_after(self, position: Position) -> list[Entry]:
        """Drop the uncommitted entries after *position*; returns them."""
        if position < self.commit:
            raise LogSafetyError(f"truncating to {position} would drop committed entries up to {self.commit}")
        keep = 0 if position == self.base else self._index[position] + 1
        dropped = self.entries[keep:]
        for entry in dropped:
            del self._index[entry.position]
        del self.entries[keep:]
        return dropped

    def accept(self, prev: Position, entries: Iterable[Entry], leader_commit: Position) -> Accepted:
        """Follower side of AppendEntries (§5.3): the consistency check and log repair."""
        result = self.plan_accept(prev, entries, leader_commit)
        if result.success:
            self.apply_accept(result)
        return result

    def plan_accept(self, prev: Position, entries: Iterable[Entry], leader_commit: Position) -> Accepted:
        """What ``accept`` would do, changing nothing: a node with a disk writes the
        truncation and the entries first and applies the plan only once they are written
        (``NodeLog.accept``). Raises ``LogSafetyError`` (a committed entry would be dropped)
        or ``ValueError`` (an entry that does not continue the log) before any change."""
        if not self.contains(prev):
            return Accepted(False, hint=self.commit)
        truncated_to = None
        appended: list[Entry] = []
        match = prev
        for entry in entries:
            position = entry.position
            if not appended and truncated_to is None:
                if position in self._index and self.before(position) == match:
                    match = position  # already here, after the same entry
                    continue
                if self.last() != match:
                    if match < self.commit:
                        raise LogSafetyError(
                            f"truncating to {match} would drop committed entries up to {self.commit}"
                        )
                    truncated_to = match
            if not _continues(match, position):
                raise ValueError(f"entry {position} does not continue the log after {match}")
            appended.append(entry)
            match = position
        # Only the entries this request matched are known to be the leader's.
        commit = max(self.commit, min(leader_commit, match))
        return Accepted(True, match=match, truncated_to=truncated_to, appended=tuple(appended), commit=commit)

    def apply_accept(self, plan: Accepted) -> None:
        """Make the log what *plan* (from ``plan_accept`` on this log, unchanged since) says."""
        if plan.truncated_to is not None:
            self.truncate_after(plan.truncated_to)
        for entry in plan.appended:
            self.append(entry)
        self.commit = plan.commit

    def advance_commit(self, position: Position) -> bool:
        if position <= self.commit:
            return False
        if not self.contains(position):
            raise ValueError(f"commit {position} is not in the log")
        self.commit = position
        return True

    def take_committed(self) -> list[Entry]:
        """The committed entries not applied yet, in order; they count as applied after."""
        if self.applied >= self.commit:
            return []
        start = 0 if self.applied == self.base else self._index[self.applied] + 1
        stop = self._index[self.commit] + 1
        taken = self.entries[start:stop]
        self.applied = self.commit
        return taken

    def reset(self, base: Position) -> None:
        """Install a snapshot taken at *base*: the log restarts empty after it."""
        self.base = base
        self.entries.clear()
        self._index.clear()
        self.commit = self.applied = base

    def compact_to(self, position: Position, keep: int = 0) -> int:
        """Forget the entries up to *position* (applied, and in a durable snapshot) except
        the last *keep* of them: the base moves up. Returns how many were dropped."""
        if position > self.applied or position not in self._index:
            return 0
        drop = self._index[position] + 1 - keep
        if drop <= 0:
            return 0
        self.base = self.entries[drop - 1].position
        del self.entries[:drop]
        self._index = {entry.position: i for i, entry in enumerate(self.entries)}
        return drop


def _continues(last: Position, position: Position) -> bool:
    """Whether an entry at *position* may follow one at *last* (the next term's first, or the next)."""
    return position[0] > last[0] and position[1] == 1 or position == (last[0], last[1] + 1)


def commit_position(
    log: RaftLog,
    term: int,
    own: Position,
    matches: Mapping[str, Position],
    voters: Iterable[str],
    leader: str,
) -> Position:
    """The leader's commit after its followers' matches (§5.3, §5.4.2): the highest
    position a majority of *voters* hold, if it is from *term*; else unchanged.
    *own* is the leader's last durable entry."""
    voters = set(voters)
    held = sorted((own if voter == leader else matches.get(voter, ORIGIN) for voter in voters), reverse=True)
    if not held:
        return log.commit
    candidate = held[len(voters) // 2]  # held by this one and every voter before it: a majority
    if candidate > log.commit and candidate[0] == term:
        return candidate
    return log.commit
