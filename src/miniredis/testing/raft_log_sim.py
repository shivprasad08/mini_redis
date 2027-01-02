"""A seeded simulation of Raft log replication, for safety checks (P5).

It runs the real ``RaftCore`` (elections, the lease) and the real ``RaftLog``
(``replication.raft_log``: the consistency check, log repair, the commit rule) on the
fault model of the election simulator (``raft_sim``: drifting clocks, message delay
and loss, partitions, cut links, crashes and restarts, stalls). Around them it models
what the node adds: a new leader appends a NOOP and takes client writes only once that
is applied; the leader keeps one AppendEntries in flight per follower (at most 16 entries,
resent after 100 ms without an answer, the follower's commit position as the repair hint)
while the follower lags, and sends one on every heartbeat; entries are durable when
appended, the commit position when applied (the commit marker), so a restart applies the
log up to its marker and keeps the rest uncommitted.

A request is handed to the link to its follower, which sends it shortly after, in
order (``raft_log_links``). A client write that is not committed within 2 s is answered
"not applied" only if it was never sent to any peer (the peers were down, so every send
was refused, or every request carrying it was still queued and is withdrawn) and the
leader drops it from its log; otherwise its outcome is unknown. An entry counts as sent
from the moment its request is handed to the link, whatever happens to it, unless that
request is withdrawn before it starts. A leader that steps down answers its pending
writes "outcome unknown" and drops nothing.

Checked at every step (``Violation`` names the first one broken), besides the
election simulator's checks:

* log matching: two logs holding an entry hold the same entry before it;
* leader completeness: a new leader of term T holds every entry committed in a term before T;
* state machine safety: every node applies the same entry as its k-th;
* no committed entry is ever dropped (``LogSafetyError``);
* a write answered "not applied" is never applied anywhere;
* the leader's record of what it sent is sound: an entry that reached a peer is never
  counted as never sent (checked at every decision and at step-down), nor dropped;
* a withdrawn request is never delivered;
* the truncate invariant: outside AppendEntries, only the leader of an entry's term
  truncates it;
* a follower's repair hint (its commit position) is in the leader's log.

A follower whose disk write fails halts, its log unchanged, as if crashed until restarted (scenarios only).

Liveness, at the end of every run (after the election simulator's check): with no new
writes, every node applies the stable leader's whole log within ``CONVERGE_S``.

Scripted scenarios (``raft_log_scenarios``) build the windows that random faults almost
never open: Figure 8, the stale voter, a step-down with a request in flight, a disk
failure, and a withdrawn batch.

``python -m miniredis.testing.raft_log_sim --runs 1000`` runs the seeds 1..runs.
"""

from __future__ import annotations

import argparse
import math
from dataclasses import dataclass
from typing import Any

from miniredis.election.raft_core import LEADER, VoteRequest
from miniredis.replication import raft_log
from miniredis.replication.raft_log import ORIGIN, Entry, LogSafetyError, Position, RaftLog
from miniredis.testing.raft_log_links import LinkQueue
from miniredis.testing.raft_sim import SimConfig, SimNode, Simulation, Violation

WRITE_TIMEOUT_S = 2.0
REQUEST_TIMEOUT_S = 0.1  # a leader resends to a follower that has not answered by then
CONVERGE_S = 5.0  # after a stable leader, every log applies the leader's whole log within
BATCH = 16
NOOP = "noop"


@dataclass(frozen=True)
class LogSimConfig(SimConfig):
    batch: int = BATCH  # entries per AppendEntries
    vote_on_applied: bool = False  # mutation: the voting rule compares the applied position
    # mutation (fix 1 removed): an entry counts as sent only once a request carrying it is
    # answered; a step-down (the senders cancelled) forgets the requests in flight
    forget_cancelled_sends: bool = False
    drop_after_step_down: bool = False  # mutation (fix 2 removed): a deposed leader drops never-sent entries
    # mutation: a follower whose disk write fails keeps the entries in memory, its disk
    # stays behind, and it keeps answering from memory (instead of halting, memory unchanged)
    memory_before_disk: bool = False
    withdraw_started: bool = False  # mutation: a request the link has started is withdrawn too
    drop_withdrawn_batch: bool = False  # mutation: a withdrawn request's earlier entries are dropped too


class LogNode(SimNode):
    """A node whose durable state is its term, vote, log entries and commit marker."""

    def boot(self, true_now: float) -> None:
        stored: tuple[list[Entry], Position] = getattr(self, "stored", ([], ORIGIN))
        self.stored = stored
        self.disk_broken = False  # memory_before_disk: nothing reaches the disk any more
        super().boot(true_now)
        self.log = RaftLog(entries=stored[0], commit=stored[1])
        on_applied = getattr(self.config, "vote_on_applied", False)
        self.core._log_position = (lambda: self.log.applied) if on_applied else self.log.last
        self.applied: list[Position] = []
        self.leading = 0  # the term this node leads, once it has acted on it
        self.ready = False  # its NOOP is applied: it takes client writes
        self.next: dict[str, Position] = {}  # leader: where each follower's next request starts
        self.match: dict[str, Position] = {}
        self.sent: dict[str, Position] = {}  # leader: the last entry each peer may have received
        self.carried: dict[str, Position] = {}  # leader, fix 1 removed: in flight, not yet counted
        self.handed: dict[str, Position] = {}  # the truth: the last entry actually sent to each peer
        self.commit_sent: dict[str, Position] = {}
        self.inflight: dict[str, float] = {}  # leader: one request per follower, until its reply or timeout
        self.pending: dict[Position, float] = {}  # leader: client writes and their deadlines

    def persist(self, marker: Position | None = None) -> None:
        if self.disk_broken:
            return
        self.stored = (list(self.log.entries), self.stored[1] if marker is None else marker)


class LogSimulation(Simulation):
    def __init__(self, seed: int, config: LogSimConfig | None = None) -> None:
        super().__init__(seed, config or LogSimConfig())
        self.nodes = {i: LogNode(i, self.ids, self.rng, self.config, 0.0) for i in self.ids}
        self.applied_order: list[Position] = []  # the k-th entry every state machine applies
        self.prev_of: dict[Position, Position] = {}  # entry -> the entry before it, in any log
        self.committed_in: dict[int, Position] = {}  # term -> the highest position its leader committed
        self.refused: set[tuple[Position, str]] = set()  # "not applied": (position, repr(data))
        self.clients = 0
        self.campaigners: set[str] | None = None  # scenarios: only these nodes' vote requests travel
        self.disk_fails: set[str] = set()  # scenarios: these nodes' next log write fails
        del self.stats["acknowledged"]  # the election simulator's count; commits are counted here
        self.stats.update(committed=0, not_applied=0, unknown=0, repairs=0, truncations=0, withdrawn=0)
        self.links = LinkQueue(self)

    def send(self, source: str, target: str, message: Any) -> None:
        if (
            isinstance(message, VoteRequest)
            and self.campaigners is not None
            and source not in self.campaigners
        ):
            return
        super().send(source, target, message)

    def node(self, node_id: str) -> LogNode:
        node = self.nodes[node_id]
        assert isinstance(node, LogNode)
        return node

    # ── leadership ───────────────────────────────────────────────────

    def observe(self, node: SimNode) -> None:
        super().observe(node)
        assert isinstance(node, LogNode)
        core = node.core
        if core.role == LEADER and node.leading != core.term:
            self.start_leading(node)
        elif core.role != LEADER and node.leading:
            self.stop_leading(node)

    def start_leading(self, node: LogNode) -> None:
        # Leader completeness (§5.4): what the leaders of earlier terms committed. A node
        # can win an old term late (it counts vote grants after a stall); such a leader
        # cannot commit anything, since a majority is already in a newer term.
        earlier = max((p for t, p in self.committed_in.items() if t < node.core.term), default=ORIGIN)
        if not node.log.contains(earlier):
            raise Violation(f"{node.id} leads term {node.core.term} without committed entry {earlier}")
        node.leading, node.ready, node.pending = node.core.term, False, {}
        node.next = {p: node.log.last() for p in self.ids if p != node.id}
        node.match, node.sent, node.commit_sent, node.inflight = {}, {}, {}, {}
        node.carried, node.handed = {}, {}
        self.links.reset(node.id)
        self.append(node, Entry(*node.log.next_position(node.core.term), data=NOOP))
        self.advance(node)

    def stop_leading(self, node: LogNode) -> None:
        node.carried = {}  # the senders are cancelled
        node.leading, node.ready = 0, False
        for position in sorted(node.pending):
            self.check_sent(node, position)
            if getattr(self.config, "drop_after_step_down", False):
                self.decide(node, position)
            else:
                self.stats["unknown"] += 1
        node.pending = {}

    def transmitted(self, node: LogNode, position: Position) -> bool:
        return any(p >= position for p in [*node.sent.values(), *node.carried.values()])

    def check_sent(self, node: LogNode, position: Position) -> None:
        if not self.transmitted(node, position) and any(p >= position for p in node.handed.values()):
            raise Violation(f"{node.id} counts {position} as never sent, but it was sent")

    def decide(self, node: LogNode, position: Position) -> None:
        """A pending write that missed its deadline (or, mutated, whose leader stepped down)."""
        node.pending.pop(position, None)
        if position <= node.log.commit or not node.log.contains(position):
            return
        drop_from = self.links.withdraw(node, position)  # None: a request carrying it started
        self.check_sent(node, position)
        if drop_from is None:
            self.stats["unknown"] += 1
            return
        if node.leading != position[0]:
            raise Violation(f"{node.id} truncates at {position} outside AppendEntries, not leading its term")
        for entry in node.log.truncate_after(node.log.before(drop_from)):
            if any(p >= entry.position for p in node.handed.values()):
                raise Violation(f"{node.id} drops {entry.position}, which was sent")
            self.refused.add((entry.position, repr(entry.data)))  # the position can be reused
            node.pending.pop(entry.position, None)
            self.stats["not_applied"] += 1
        node.persist()

    # ── the log ──────────────────────────────────────────────────────

    def append(self, node: LogNode, entry: Entry) -> None:
        prev = node.log.last()
        node.log.append(entry)
        self.check_prev(entry.position, prev)
        node.persist()

    def check_prev(self, position: Position, prev: Position) -> None:
        known = self.prev_of.setdefault(position, prev)
        if known != prev:
            raise Violation(
                f"log matching: entry {position} follows {prev} in one log and {known} in another"
            )

    def apply(self, node: LogNode) -> None:
        for entry in node.log.take_committed():
            position = entry.position
            if (position, repr(entry.data)) in self.refused:
                raise Violation(f"{node.id} applied {position}, a write answered 'not applied'")
            node.applied.append(position)
            k = len(node.applied)
            if k <= len(self.applied_order) and self.applied_order[k - 1] != position:
                raise Violation(
                    f"state machine safety: {node.id} applied {position} as entry {k}, "
                    f"another node applied {self.applied_order[k - 1]}"
                )
            if k > len(self.applied_order):
                self.applied_order.append(position)
            if node.leading and entry.data == NOOP and position[0] == node.leading:
                node.ready = True
            self.applied_entry(node, entry)  # the state machine (raft_session_sim); before the reply
            if node.pending.pop(position, None) is not None:
                self.stats["committed"] += 1
        node.persist(node.log.commit)

    def applied_entry(self, node: LogNode, entry: Entry) -> None:
        """A node applied *entry* (its client's write while it is in ``node.pending``)."""

    def advance(self, node: LogNode) -> None:
        """The leader's commit after a change to its log or its followers' matches."""
        core = node.core
        position = raft_log.commit_position(
            node.log, core.term, node.log.last(), node.match, core.voters, node.id
        )
        if node.log.advance_commit(position):
            self.committed_in[core.term] = max(self.committed_in.get(core.term, ORIGIN), position)
            self.apply(node)
        self.replicate(node)

    def replicate(self, node: LogNode, heartbeat: bool = False) -> None:
        if node.core.role != LEADER or not node.leading:
            return
        for peer in self.ids:
            if peer == node.id:
                continue
            prev = node.next.get(peer, node.log.commit)
            if not node.log.contains(prev):
                prev = node.next[peer] = node.log.commit
            entries = node.log.after(prev, getattr(self.config, "batch", BATCH))
            if not (entries or heartbeat or node.commit_sent.get(peer, ORIGIN) < node.log.commit):
                continue
            if not heartbeat and node.inflight.get(peer, 0.0) > self.t:
                continue
            if not self.nodes[peer].up:
                continue  # refused at once: nothing was sent
            node.commit_sent[peer] = node.log.commit
            node.inflight[peer] = self.t + REQUEST_TIMEOUT_S
            message = ("ae", node.core.term, prev, tuple(entries), node.log.commit)
            self.links.hand(node, peer, message, entries)  # counts its entries as sent (fix 1)

    @staticmethod
    def _count(node: LogNode, peer: str, match: Position | None) -> None:
        """Fix 1 removed: a reply counts what its request carried (up to its match)."""
        carried = node.carried.get(peer)
        if carried is not None:
            answered = carried if match is None else min(carried, match)
            node.sent[peer] = max(node.sent.get(peer, ORIGIN), answered)
            if answered >= carried:
                del node.carried[peer]

    # ── messages ─────────────────────────────────────────────────────

    def handle(self, node: SimNode, source: str, message: Any) -> None:
        assert isinstance(node, LogNode)
        if isinstance(message, tuple) and message[0] == "ae":
            self.links.check_delivery(message[5])
            self.on_append(node, source, *message[1:5])
        elif isinstance(message, tuple) and message[0] == "ae_reply":
            self.on_append_reply(node, source, *message[1:])
        elif isinstance(message, tuple) and message[0] == "hb_reply":
            _, reply, sent_at, _log = message
            node.core.on_heartbeat_reply(source, reply, sent_at, node.now(self.t))
        else:
            super().handle(node, source, message)
            return
        self.observe(node)

    def on_append(
        self,
        node: LogNode,
        source: str,
        term: int,
        prev: Position,
        entries: tuple[Entry, ...],
        commit: Position,
    ) -> None:
        core = node.core
        if term < core.term:
            self.send(node.id, source, ("ae_reply", core.term, False, ORIGIN, ORIGIN))
            return
        core.observe_term(term, node.now(self.t))
        if core.role == LEADER:
            raise Violation(
                f"{node.id} leads term {core.term} and got AppendEntries of that term from {source}"
            )
        try:
            if node.id in self.disk_fails:
                if self.write_fails(node, source, node.log.plan_accept(prev, entries, commit)):
                    return
            result = node.log.accept(prev, entries, commit)
        except LogSafetyError as exc:
            raise Violation(f"{node.id}: {exc}") from None
        if result.truncated_to is not None:
            self.stats["truncations"] += 1
        before = prev if not result.appended else None
        for entry in result.appended:
            self.check_prev(entry.position, before if before is not None else node.log.before(entry.position))
        node.persist()
        self.apply(node)
        self.send(node.id, source, ("ae_reply", term, result.success, result.match, result.hint))

    def write_fails(self, node: LogNode, source: str, plan: raft_log.Accepted) -> bool:
        """A follower's disk write fails: it halts with its log unchanged (disk before
        memory), and a halted node behaves as crashed. Mutated: memory takes the entries."""
        if not plan.success or not (plan.appended or plan.truncated_to is not None):
            return False  # nothing to write
        self.disk_fails.discard(node.id)
        if not getattr(self.config, "memory_before_disk", False):
            node.up = False
            return True
        node.disk_broken = True
        node.log.apply_accept(plan)
        self.send(node.id, source, ("ae_reply", node.core.term, False, ORIGIN, node.log.commit))
        return True

    def on_append_reply(
        self, node: LogNode, source: str, term: int, success: bool, match: Position, hint: Position
    ) -> None:
        core = node.core
        if core.observe_term(term, node.now(self.t)) or core.role != LEADER or term != core.term:
            return
        node.inflight.pop(source, None)
        self._count(node, source, match if success else None)
        if success:
            node.match[source] = max(node.match.get(source, ORIGIN), match)
            node.next[source] = max(node.next.get(source, ORIGIN), match)
            self.advance(node)
            return
        if not node.log.contains(hint):
            raise Violation(f"{source}'s commit {hint} is not in leader {node.id}'s log")
        node.next[source] = hint
        self.stats["repairs"] += 1

    # ── clients and time ─────────────────────────────────────────────

    def client_write(self, node: SimNode) -> None:
        assert isinstance(node, LogNode)
        core, now = node.core, node.now(self.t)
        if core.role != LEADER or not node.leading:
            return
        if not core.lease_valid(now) or not node.ready:
            self.stats["refused_writes"] += 1
            return
        newer = [t for t, at in self.elected_at.items() if t > core.term and at <= self.t]
        if newer:
            raise Violation(f"{node.id} (term {core.term}) accepted a write after term {min(newer)} elected")
        self.clients += 1
        entry = Entry(*node.log.next_position(core.term), data=("w", self.clients))
        self.append(node, entry)
        node.pending[entry.position] = self.t + WRITE_TIMEOUT_S
        self.stats["writes"] += 1
        self.advance(node)

    def _on_tick(self, node_id: str) -> None:
        node = self.node(node_id)
        beat = node.up and node.core.role == LEADER and node.now(self.t) >= node.next_heartbeat
        super()._on_tick(node_id)
        if not node.up or self.t < node.stalled_until:
            return
        for position, deadline in sorted(node.pending.items()):
            if self.t >= deadline:
                self.decide(node, position)
        self.replicate(node, heartbeat=beat)

    def settle(self) -> str:
        leader = super().settle()
        self.quiet_until = math.inf

        def converged() -> bool:
            current = self.stable_leader()
            if current is None:
                return False
            last = self.node(current).log.last()
            return all(self.node(n).log.applied == last for n in self.ids)

        if not self.run_until(self.t + CONVERGE_S, converged):
            logs = {n: (self.node(n).log.last(), self.node(n).log.applied) for n in self.ids}
            raise Violation(f"logs did not converge within {CONVERGE_S} s: (last, applied) {logs}")
        return leader

    def _on_link_start(self, rid: int) -> None:
        self.links.start(rid)

    def _on_restart(self, node_id: str) -> None:
        super()._on_restart(node_id)
        node = self.node(node_id)
        self.apply(node)  # replay: the log up to the commit marker


def run_seeds(seeds: range | list[int], config: LogSimConfig | None = None) -> dict[str, int]:
    totals: dict[str, int] = {}
    for seed in seeds:
        nodes = 3 if seed % 2 else 5
        sim = LogSimulation(seed, config or LogSimConfig(nodes=nodes))
        try:
            stats = sim.run()
        except Violation as exc:
            raise Violation(f"seed {seed}: {exc}") from None
        for key, value in stats.items():
            merge = max if key == "settle_ms" else int.__add__
            totals[key] = merge(totals.get(key, 0), value)
    return totals


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--runs", type=int, default=1000)
    args = parser.parse_args()
    print(run_seeds(range(1, args.runs + 1)))


if __name__ == "__main__":
    main()
