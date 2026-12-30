"""Raft leader election as a pure state machine (no I/O, no clock, no asyncio).

Raft paper §5.2 (terms, votes, randomized timeouts), §5.4.1 (the voting rule),
dissertation §9.6 (pre-vote) and §6.4 (leader leases), restricted to leadership:
replication still goes through the existing replicator until P5.

Every input carries ``now``, a monotonic time in seconds on this node's own
clock; the driver (``miniredis.election.raft``) passes ``loop.time()`` and the
simulator (``miniredis.testing.raft_sim``) passes a drifting simulated clock.
The wall clock is never read. Methods return the messages to send as
``(peer_id, message)`` pairs; the caller sends them and feeds the replies back.
``persist(term, voted_for)`` is called, and must be durable, before any reply
or message that depends on the new term or vote leaves this node.

Lease safety: the three numbers
───────────────────────────────
``heartbeat_s`` (H), ``election_timeout_s`` (T_min) and ``lease_s`` (L):

* Stickiness: a node ignores RequestVote and PreVote (and does not adopt their
  term) while it is the leader, or while less than T_min has passed since it
  last heard from a current leader (a heartbeat accepted, or a vote granted).
* The leader's lease ends L after the *send* time of the latest heartbeat
  round (or vote round) that a majority acknowledged, counting itself.
* L = T_min - drift margin, H <= L / 5, on monotonic clocks only.

Any majority that elects a new leader contains a node that acknowledged the old
leader's latest round, sent at s and received at r >= s. That node grants no vote
before r + T_min (its own clock), so no new leader exists before about
s + T_min * (1 - drift); the old leader stops at s + L, earlier by the margin.

Log position
────────────
``log_position()`` is (term of the last applied write, its sequence in that
term): the (lastLogTerm, lastLogIndex) of §5.4.1 until P5 replaces replication.
A voter refuses a candidate whose position is lower than its own.
"""

from __future__ import annotations

import math
import random
from collections.abc import Callable, Iterable
from dataclasses import dataclass

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"

Position = tuple[int, int]


@dataclass(frozen=True)
class RaftTimings:
    """H, T_min and the drift margin; L and the checks follow from them."""

    heartbeat_s: float = 0.15
    election_timeout_s: float = 1.5  # T_min; each timeout is drawn from [T_min, 2 * T_min]
    drift_margin_s: float = 0.5  # clock-rate drift plus scheduling delay of a lease check
    first_timeout_s: tuple[float, float] | None = None  # bias for the configured primary

    @property
    def lease_s(self) -> float:
        return self.election_timeout_s - self.drift_margin_s

    def check(self) -> None:
        if not 0 < self.drift_margin_s < self.election_timeout_s:
            raise ValueError("drift margin must be positive and below the election timeout")
        if self.heartbeat_s * 5 > self.lease_s:
            raise ValueError(f"heartbeat {self.heartbeat_s}s must be at most lease/5 ({self.lease_s / 5}s)")
        if self.first_timeout_s is not None and not 0 < self.first_timeout_s[0] <= self.first_timeout_s[1]:
            raise ValueError("the first election timeout must be positive")


@dataclass(frozen=True)
class VoteRequest:
    term: int
    candidate_id: str
    log_epoch: int
    log_sequence: int
    pre_vote: bool = False


@dataclass(frozen=True)
class VoteReply:
    term: int
    granted: bool
    pre_vote: bool = False


@dataclass(frozen=True)
class Heartbeat:
    term: int
    leader_id: str


@dataclass(frozen=True)
class HeartbeatReply:
    term: int
    success: bool


def majority_of(voters: Iterable[str]) -> int:
    return len(set(voters)) // 2 + 1


class RaftCore:
    """One node's election state. Not thread-safe; the caller serializes inputs."""

    def __init__(
        self,
        node_id: str,
        voters: Iterable[str],
        *,
        now: float,
        timings: RaftTimings | None = None,
        term: int = 0,
        voted_for: str | None = None,
        rng: random.Random | None = None,
        log_position: Callable[[], Position] = lambda: (0, 0),
        persist: Callable[[int, str | None], None] = lambda term, voted_for: None,
    ) -> None:
        self.node_id = node_id
        self.voters = set(voters)
        self.timings = timings or RaftTimings()
        self.timings.check()
        self.term = term
        self.voted_for = voted_for
        self.role = FOLLOWER
        self.leader_id: str | None = None
        self.lease_deadline = -math.inf
        self.reason = ""  # why the last step-down happened
        self.halted = ""  # fail-stop (the ledger failed): never campaign again
        self._rng = rng or random.Random()
        self._log_position = log_position
        self._persist = persist
        # A node that already took part in a term may have acknowledged a leader just
        # before it restarted: it stays sticky for T_min after starting.
        self.last_heard: float | None = now if term > 0 else None
        self._round: tuple[bool, int, float] | None = None  # (pre_vote, term, sent at)
        self._grants: set[str] = set()
        self._acks: dict[str, float] = {}
        self.election_deadline = 0.0
        self._reset_timer(now, first=True)

    # ── queries ──────────────────────────────────────────────────────

    def is_voter(self, node_id: str | None = None) -> bool:
        return (node_id or self.node_id) in self.voters

    def lease_valid(self, now: float) -> bool:
        return self.role == LEADER and now < self.lease_deadline

    def _alone(self) -> bool:
        return self.voters == {self.node_id}

    def sticky(self, now: float) -> bool:
        """Whether vote requests are ignored now (leader stickiness)."""
        if self.role == LEADER:
            return True
        return self.last_heard is not None and now - self.last_heard < self.timings.election_timeout_s

    def log_ok(self, log_epoch: int, log_sequence: int) -> bool:
        """§5.4.1: the candidate's log is at least as up to date as ours."""
        return (log_epoch, log_sequence) >= self._log_position()

    # ── timers ───────────────────────────────────────────────────────

    def _reset_timer(self, now: float, first: bool = False) -> None:
        t = self.timings
        low, high = (
            t.first_timeout_s
            if first and t.first_timeout_s
            else (t.election_timeout_s, 2 * t.election_timeout_s)
        )
        self.election_deadline = now + self._rng.uniform(low, high)

    def tick(self, now: float) -> list[tuple[str, object]]:
        """Expire the lease or the election timer."""
        if self.role == LEADER:
            if self._alone():
                self.lease_deadline = math.inf  # no one else can be elected
            if now >= self.lease_deadline:
                self.step_down(now, "leader lease expired")
            return []
        if now >= self.election_deadline and self.is_voter():
            return self.campaign(now)
        return []

    # ── campaigning ──────────────────────────────────────────────────

    def campaign(self, now: float) -> list[tuple[str, object]]:
        """Start a pre-vote round (a real election only if a majority would vote)."""
        if self.role == LEADER or not self.is_voter():
            return []
        self._reset_timer(now)
        return self._start_round(now, pre_vote=True)

    def _start_round(self, now: float, pre_vote: bool) -> list[tuple[str, object]]:
        if self.halted:
            return []
        if pre_vote:
            term = self.term + 1
        else:
            self.term += 1
            self.voted_for = self.node_id
            self._persist(self.term, self.voted_for)
            self.role = CANDIDATE
            self.leader_id = None
            term = self.term
        self._round = (pre_vote, term, now)
        self._grants = {self.node_id}
        epoch, sequence = self._log_position()
        request = VoteRequest(term, self.node_id, epoch, sequence, pre_vote)
        out: list[tuple[str, object]] = [(p, request) for p in sorted(self.voters) if p != self.node_id]
        return out + self._count(now)

    def _count(self, now: float) -> list[tuple[str, object]]:
        if self._round is None or len(self._grants) < majority_of(self.voters):
            return []
        pre_vote, _term, sent_at = self._round
        self._round = None
        if pre_vote:
            return self._start_round(now, pre_vote=False)
        self.role = LEADER
        self.leader_id = self.node_id
        self.reason = ""
        self._acks = {}
        # Every voter that granted did so at or after sent_at and is sticky from then.
        self.lease_deadline = sent_at + self.timings.lease_s
        return []

    def on_vote_reply(self, peer: str, reply: VoteReply, now: float) -> list[tuple[str, object]]:
        if reply.term > self.term:
            self.observe_term(reply.term, now)
            return []
        expected = self._round
        if expected is None or not reply.granted or reply.pre_vote != expected[0] or peer not in self.voters:
            return []
        if not expected[0] and (self.role != CANDIDATE or expected[1] != self.term):
            return []
        self._grants.add(peer)
        return self._count(now)

    # ── voting ───────────────────────────────────────────────────────

    def on_vote_request(self, request: VoteRequest, now: float) -> VoteReply:
        refuse = VoteReply(self.term, False, request.pre_vote)
        if self.halted:
            return refuse  # behaves as crashed: it cannot be trusted to persist a vote
        if not self.is_voter() or request.candidate_id not in self.voters or self.sticky(now):
            return refuse
        up_to_date = self.log_ok(request.log_epoch, request.log_sequence)
        if request.pre_vote:
            # Nothing changes here: a pre-vote never moves a term.
            return VoteReply(self.term, request.term > self.term and up_to_date, True)
        if request.term < self.term:
            return refuse
        if request.term > self.term:
            self._adopt(request.term, now)
        if self.voted_for not in (None, request.candidate_id) or not up_to_date:
            return VoteReply(self.term, False)
        self.voted_for = request.candidate_id
        self._persist(self.term, self.voted_for)
        self.last_heard = now
        self._reset_timer(now)
        return VoteReply(self.term, True)

    # ── leading ──────────────────────────────────────────────────────

    def heartbeat(self) -> Heartbeat:
        return Heartbeat(self.term, self.node_id)

    def on_heartbeat(self, request: Heartbeat, now: float) -> HeartbeatReply:
        if self.halted:
            return HeartbeatReply(self.term, False)  # behaves as crashed: no lease ack, no term
        if request.term < self.term:
            return HeartbeatReply(self.term, False)  # a deposed leader: it learns the term
        if request.term > self.term:
            self._adopt(request.term, now)
        elif self.role == LEADER:
            return HeartbeatReply(self.term, False)  # never two leaders in one term
        self.role = FOLLOWER
        self._round = None
        self.leader_id = request.leader_id
        self.last_heard = now
        self._reset_timer(now)
        return HeartbeatReply(self.term, True)

    def on_heartbeat_reply(self, peer: str, reply: HeartbeatReply, sent_at: float, now: float) -> None:
        if reply.term > self.term:
            self.observe_term(reply.term, now)
            return
        if self.role != LEADER or not reply.success or reply.term != self.term or peer not in self.voters:
            return
        self._acks[peer] = max(self._acks.get(peer, -math.inf), sent_at)
        need = majority_of(self.voters) - (1 if self.is_voter() else 0)
        times = sorted((t for p, t in self._acks.items() if p in self.voters), reverse=True)
        if need <= 0:
            self.lease_deadline = math.inf
        elif len(times) >= need:
            self.lease_deadline = max(self.lease_deadline, times[need - 1] + self.timings.lease_s)

    def confirmed_since(self, since: float) -> bool:
        """ReadIndex (dissertation §6.4): a majority, counting this leader, acknowledged
        a heartbeat round of this term sent at or after *since*, so no newer leader
        existed at *since* and the commit index read then was the latest."""
        if self.role != LEADER:
            return False
        need = majority_of(self.voters) - (1 if self.is_voter() else 0)
        return sum(1 for p, t in self._acks.items() if p in self.voters and t >= since) >= need

    # ── terms ────────────────────────────────────────────────────────

    def observe_term(self, term: int, now: float) -> bool:
        """The term rule: adopt (and persist) any higher term; a leader steps down.
        Returns True when the term changed."""
        if term <= self.term:
            return False
        self._adopt(term, now)
        return True

    def raise_term_floor(self, term: int) -> None:
        """Terms count up from the highest stored epoch (ledger, membership config)."""
        if term > self.term:
            self.term = term
            self.voted_for = None
            self._persist(self.term, None)

    def _adopt(self, term: int, now: float) -> None:
        was_leader = self.role == LEADER
        self.term = term
        self.voted_for = None
        self._persist(term, None)
        self.role = FOLLOWER
        self.leader_id = None
        self._round = None
        if was_leader:
            self.reason = f"newer term {term}"
            self.lease_deadline = -math.inf
            self._reset_timer(now)

    def step_down(self, now: float, reason: str) -> None:
        if self.role != LEADER:
            return
        self.role = FOLLOWER
        self.leader_id = None
        self.reason = reason
        self.lease_deadline = -math.inf
        self._reset_timer(now)

    def halt(self, now: float, reason: str) -> None:
        """Fail-stop: step down if leading and never campaign again (until restart).
        Until then the node behaves as crashed: it grants no vote or pre-vote and
        acknowledges no heartbeat (and the follower refuses AppendEntries), so it
        never counts toward a quorum on state it may not have made durable."""
        self.halted = reason
        self.step_down(now, reason)

    def set_voters(self, voters: Iterable[str]) -> None:
        self.voters = set(voters)
