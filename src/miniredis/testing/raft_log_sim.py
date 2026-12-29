"""A seeded simulation of Raft log replication, for safety checks (P5).

It runs the real ``RaftCore`` (elections, the lease) and the real ``RaftLog``
(``replication.raft_log``: the consistency check, log repair, the commit rule) on the
fault model of the election simulator (``raft_sim``: drifting clocks, message delay
and loss, partitions, cut links, crashes and restarts, stalls). Around them it models
what the node adds: a new leader appends a NOOP and takes client writes only once that
is applied; the leader keeps one AppendEntries in flight per follower (at most 16 entries, resent
after 100 ms without an answer, the follower's commit position as the repair hint)
while the follower lags, and sends one on every heartbeat;
entries are durable when appended, the commit position when applied (the commit
marker), so a restart applies the log up to its marker and keeps the rest uncommitted.

A client write that is not committed within 2 s is answered "not applied" only if it
was never sent to any peer (the peers were down, so every send was refused) and the
leader drops it from its log; otherwise its outcome is unknown. A leader that steps
down answers its pending writes the same way.

Checked at every step (``Violation`` names the first one broken), besides the
election simulator's checks:

* log matching: two logs holding an entry hold the same entry before it;
* leader completeness: a new leader of term T holds every entry committed in a term before T;
* state machine safety: every node applies the same entry as its k-th;
* no committed entry is ever dropped (``LogSafetyError``);
* a write answered "not applied" is never applied anywhere;
* a follower's repair hint (its commit position) is in the leader's log.

Liveness, at the end of every run (after the election simulator's check): with no new
writes, every node applies the stable leader's whole log within ``CONVERGE_S``.

Two scripted scenarios build the windows that random faults almost never open
(a commit notice goes out in the step that commits): ``run_figure_8`` (Raft paper,
Figure 8: a leader must not commit an entry of an older term by counting replicas)
and ``run_stale_voter`` (a voter that holds a committed entry it has not applied yet
must still refuse a candidate without it).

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


class LogNode(SimNode):
    """A node whose durable state is its term, vote, log entries and commit marker."""

    def boot(self, true_now: float) -> None:
        stored: tuple[list[Entry], Position] = getattr(self, "stored", ([], ORIGIN))
        self.stored = stored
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
        self.commit_sent: dict[str, Position] = {}
        self.inflight: dict[str, float] = {}  # leader: one request per follower, until its reply or timeout
        self.pending: dict[Position, float] = {}  # leader: client writes and their deadlines

    def persist(self, marker: Position | None = None) -> None:
        self.stored = (list(self.log.entries), self.stored[1] if marker is None else marker)


class LogSimulation(Simulation):
    def __init__(self, seed: int, config: LogSimConfig | None = None) -> None:
        super().__init__(seed, config or LogSimConfig())
        self.nodes = {i: LogNode(i, self.ids, self.rng, self.config, 0.0) for i in self.ids}
        self.applied_order: list[Position] = []  # the k-th entry every state machine applies
        self.prev_of: dict[Position, Position] = {}  # entry -> the entry before it, in any log
        self.committed_in: dict[int, Position] = {}  # term -> the highest position its leader committed
        self.refused: set[Position] = set()  # writes answered "not applied"
        self.clients = 0
        self.campaigners: set[str] | None = None  # scenarios: only these nodes' vote requests travel
        del self.stats["acknowledged"]  # the election simulator's count; commits are counted here
        self.stats.update(committed=0, not_applied=0, unknown=0, repairs=0, truncations=0)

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
        self.append(node, Entry(*node.log.next_position(node.core.term), data=NOOP))
        self.advance(node)

    def stop_leading(self, node: LogNode) -> None:
        for position in sorted(node.pending):
            self.decide(node, position)
        node.leading, node.ready, node.pending = 0, False, {}

    def decide(self, node: LogNode, position: Position) -> None:
        """A pending write that missed its deadline, or whose leader stepped down."""
        node.pending.pop(position, None)
        if position <= node.log.commit or not node.log.contains(position):
            return
        if any(sent >= position for sent in node.sent.values()):
            self.stats["unknown"] += 1
            return
        for entry in node.log.truncate_after(node.log.before(position)):
            self.refused.add(entry.position)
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
            if position in self.refused:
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
            if node.pending.pop(position, None) is not None:
                self.stats["committed"] += 1
        node.persist(node.log.commit)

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
            if entries:
                node.sent[peer] = max(node.sent.get(peer, ORIGIN), entries[-1].position)
            node.commit_sent[peer] = node.log.commit
            node.inflight[peer] = self.t + REQUEST_TIMEOUT_S
            self.send(node.id, peer, ("ae", node.core.term, prev, tuple(entries), node.log.commit))

    # ── messages ─────────────────────────────────────────────────────

    def handle(self, node: SimNode, source: str, message: Any) -> None:
        assert isinstance(node, LogNode)
        if isinstance(message, tuple) and message[0] == "ae":
            self.on_append(node, source, *message[1:])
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

    def on_append_reply(
        self, node: LogNode, source: str, term: int, success: bool, match: Position, hint: Position
    ) -> None:
        core = node.core
        if core.observe_term(term, node.now(self.t)) or core.role != LEADER or term != core.term:
            return
        node.inflight.pop(source, None)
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

    def _on_restart(self, node_id: str) -> None:
        super()._on_restart(node_id)
        node = self.node(node_id)
        self.apply(node)  # replay: the log up to the commit marker


def _scenario(seed: int, batch: int = BATCH, **config: Any) -> LogSimulation:
    """5 nodes, no random faults, no loss, no client writes but the scenario's; n0 leads."""
    sim = LogSimulation(seed, LogSimConfig(nodes=5, faults=False, loss=0.0, batch=batch, **config))
    sim.quiet_until = math.inf
    for node_id in sim.ids:
        sim.at(sim.rng.uniform(0, sim.config.tick_s), "tick", node_id)
    sim.campaigners = {"n0"}
    sim.await_leader(0.0)
    if not sim.run_until(
        sim.t + 3, lambda: all(sim.node(n).log.applied == (sim.node("n0").log.last()) for n in sim.ids)
    ):
        raise Violation("the first leader's NOOP was not applied everywhere")
    return sim


def _elect(sim: LogSimulation, winner: str, within_s: float = 8.0) -> bool:
    sim.campaigners = {winner}
    return sim.run_until(sim.t + within_s, lambda: sim.node(winner).leading != 0)


def run_figure_8(seed: int, **config: Any) -> dict[str, int]:
    """Raft paper, Figure 8, with one entry per request: n0 (leader) sends entry X to n1
    only and crashes; n4 is elected and appends its NOOP alone; n0 restarts, is elected
    and sends X to n2 one request before its own NOOP. If n0 commits X by counting
    replicas (X is from an older term) and crashes, n4 can be elected without X: the
    commit rule must wait for n0's NOOP. Ends with a Violation only if a rule is broken."""
    sim = _scenario(seed, batch=1, **config)
    n0, n4 = sim.node("n0"), sim.node("n4")
    sim.groups = {"n0": 0, "n1": 0, "n2": 1, "n3": 1, "n4": 1}
    sim.client_write(n0)
    x = n0.log.last()
    sim.run_until(sim.t + 0.2)
    n0.up = False
    if not _elect(sim, "n4"):
        raise Violation("n4 was not elected while n0 was down")
    sim.groups = {"n0": 0, "n1": 0, "n2": 0, "n3": 2, "n4": 1}  # n4's NOOP reaches no one
    n4.up = False
    sim._on_restart("n0")
    if not _elect(sim, "n0"):
        raise Violation("n0 was not re-elected")
    sim.run_until(sim.t + 3, lambda: n0.log.commit >= x)
    n0.up = False  # with X committed (by its NOOP, or wrongly by counting)
    sim._on_restart("n4")
    sim.groups = {"n0": 0, "n1": 0, "n2": 1, "n3": 1, "n4": 1}
    _elect(sim, "n4")  # possible only while n2 lacks n0's NOOP: then X must not be committed
    return {**sim.stats, "n4_reelected": int(n4.leading != 0)}


def run_stale_voter(seed: int, **config: Any) -> dict[str, int]:
    """n0 commits X with n1 and n2 (n3 and n4 cannot hear it), and its commit notices are
    lost: n1 and n2 hold X but have not applied it. n0 crashes and n3 campaigns. n1 and
    n2 must refuse it (its log ends before X): only the last log entry counts, never
    the applied position."""
    sim = _scenario(seed, **config)
    n0 = sim.node("n0")
    sim.cut |= {frozenset({"n0", "n3"}), frozenset({"n0", "n4"})}
    sim.client_write(n0)
    x = n0.log.last()
    if not sim.run_until(sim.t + 2, lambda: n0.log.commit >= x):
        raise Violation("n0 did not commit with n1 and n2")
    sim.groups = {"n0": 1, "n1": 0, "n2": 0, "n3": 0, "n4": 0}  # its notices in flight are lost
    sim.run_until(sim.t + 0.1)
    n0.up = False
    sim.cut.clear()
    won = _elect(sim, "n3", within_s=6.0)
    return {**sim.stats, "n3_elected": int(won)}


def run_seeds(seeds: range, config: LogSimConfig | None = None) -> dict[str, int]:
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
