"""A seeded simulation of Raft leader election, for safety checks (P4).

Each node runs the real ``RaftCore`` on its own drifting clock. Around it the
simulator models what the node adds: a write path (a leader writes only while
its lease is valid; replicas refuse lower terms, adopt higher ones and accept a
write only if it continues their log), catch-up by snapshot from the accepted
leader (the adoption rule of ``replication.adoption``), and durable state
(term, vote and log position survive a crash; nothing else does).

Faults, drawn from the seed: message delay and loss, partitions, single cut
links (one node hears two that cannot hear each other), crashes and
restarts, and stalls (a node processes nothing for a while, as in a long fsync
or GC pause; when it resumes, a client write reaches it before anything else).
Client writes arrive every 50 ms, except in quiet periods.

Checked at every step (``Violation`` names the first one broken):

* election safety: at most one leader per term;
* the lease: at most one node holds a valid lease at any instant;
* no stale write: no leader accepts a write after a higher term elected a leader;
* leader completeness: a leader of term T holds every write of a term before T
  that a majority acknowledged;
* terms never decrease, across restarts too;
* the term rule: heartbeats, writes and syncs from a lower term are refused.

Liveness, at the end of every run: faults stop (links heal, crashed nodes restart,
stalls end) and within ``liveness_bound_s`` one node leads with a valid lease and
every node follows it in its term. ``run_fast_restart`` is a scripted scenario: the
leader restarts before its followers time out, with or without its write log.

``python -m miniredis.testing.raft_sim --runs 1000`` runs the seeds 1..runs.
"""

from __future__ import annotations

import argparse
import heapq
import itertools
import math
import random
from dataclasses import dataclass, field
from typing import Any

from miniredis.election.raft_core import (
    LEADER,
    RaftCore,
    RaftTimings,
    VoteReply,
    VoteRequest,
)

Position = tuple[int, int]


class Violation(AssertionError):
    pass


@dataclass(frozen=True)
class SimConfig:
    nodes: int = 3
    duration_s: float = 12.0
    tick_s: float = 0.02
    drift: float = 0.05  # each clock runs at a rate in [1 - drift, 1 + drift]
    delay_s: tuple[float, float] = (0.001, 0.04)
    loss: float = 0.02
    fault_every_s: tuple[float, float] = (0.5, 2.5)
    write_every_s: float = 0.05
    timings: RaftTimings = field(default_factory=RaftTimings)
    faults: bool = True

    @property
    def liveness_bound_s(self) -> float:
        """Three election rounds, each at most T_min of stickiness plus a timeout of up to
        T_max = 2 * T_min, plus 1.5 s for stalls and delays: 3 * (T_min + T_max) + 1.5 s."""
        t_min = self.timings.election_timeout_s
        return 3 * (t_min + 2 * t_min) + 1.5


@dataclass
class Disk:
    term: int = 0
    voted_for: str | None = None
    log: Position = (0, 0)


class SimNode:
    def __init__(self, node_id: str, ids: list[str], rng: random.Random, config: SimConfig, true_now: float):
        self.id = node_id
        self.rate = 1 + rng.uniform(-config.drift, config.drift)
        self.offset = rng.uniform(0, 100)
        self.disk = Disk()
        self.ids = ids
        self.config = config
        self.rng = random.Random(rng.random())
        self.up = True
        self.stalled_until = 0.0
        self.backlog: list[tuple[str, Any]] = []
        self.boot(true_now)

    def now(self, true_now: float) -> float:
        return self.offset + self.rate * true_now

    def boot(self, true_now: float) -> None:
        """Start (or restart) from the durable state only."""

        def persist(term: int, voted_for: str | None) -> None:
            self.disk.term, self.disk.voted_for = term, voted_for

        self.core = RaftCore(
            self.id,
            self.ids,
            now=self.now(true_now),
            timings=self.config.timings,
            term=self.disk.term,
            voted_for=self.disk.voted_for,
            rng=self.rng,
            log_position=lambda: self.disk.log,
            persist=persist,
        )
        self.next_heartbeat = 0.0
        self.acks: dict[Position, set[str]] = {}
        self.backlog = []


class Simulation:
    def __init__(self, seed: int, config: SimConfig | None = None) -> None:
        self.seed = seed
        self.config = config or SimConfig()
        self.rng = random.Random(seed)
        self.ids = [f"n{i}" for i in range(self.config.nodes)]
        self.nodes = {i: SimNode(i, self.ids, self.rng, self.config, 0.0) for i in self.ids}
        self.majority = len(self.ids) // 2 + 1
        self.t = 0.0
        self.events: list[tuple[float, int, str, tuple[Any, ...]]] = []
        self.counter = itertools.count()
        self.groups: dict[str, int] = dict.fromkeys(self.ids, 0)
        self.cut: set[frozenset[str]] = set()  # single failed links (asymmetric partitions)
        self.quiet_until = 0.0  # no client writes before then
        self.leaders: dict[int, str] = {}  # term -> leader
        self.elected_at: dict[int, float] = {}  # term -> true time of election
        self.acknowledged: dict[int, int] = {}  # term -> highest sequence a majority acknowledged
        self.terms_seen: dict[str, int] = dict.fromkeys(self.ids, 0)
        self.stats = {"elections": 0, "writes": 0, "acknowledged": 0, "refused_writes": 0, "settle_ms": 0}
        self.settling = False

    # ── scheduling ───────────────────────────────────────────────────

    def at(self, when: float, kind: str, *args: Any) -> None:
        heapq.heappush(self.events, (when, next(self.counter), kind, args))

    def run(self) -> dict[str, int]:
        for node_id in self.ids:
            self.at(self.rng.uniform(0, self.config.tick_s), "tick", node_id)
        if self.config.faults:
            self.at(self.rng.uniform(*self.config.fault_every_s), "fault")
        self.at(self.config.write_every_s, "write")
        self.run_until(self.config.duration_s)
        self.settle()
        return self.stats

    def run_until(self, end: float, done: Any = None) -> bool:
        """Process events up to *end*; stop early (True) once *done()* holds."""
        while self.events and self.events[0][0] <= end:
            when, _, kind, args = heapq.heappop(self.events)
            self.t = when
            getattr(self, f"_on_{kind}")(*args)
            self.check()
            if done is not None and done():
                return True
        self.t = max(self.t, end)
        return False

    def stable_leader(self) -> str | None:
        """The node that leads with a valid lease and that every node follows, if any."""
        leaders = [n for n in self.nodes.values() if n.up and n.core.role == LEADER]
        if len(leaders) != 1 or not leaders[0].core.lease_valid(leaders[0].now(self.t)):
            return None
        leader = leaders[0]
        for node in self.nodes.values():
            if node is not leader and (
                not node.up or node.core.leader_id != leader.id or node.core.term != leader.core.term
            ):
                return None
        return leader.id

    def settle(self) -> str:
        """Liveness: stop all faults; a stable leader must follow within the bound."""
        self.settling = True
        self._on_heal_all()
        for node in self.nodes.values():
            if not node.up:
                self._on_restart(node.id)
            elif node.stalled_until > self.t:
                node.stalled_until = self.t
                self._on_resume(node.id)
        return self.await_leader(self.t)

    def await_leader(self, since: float) -> str:
        bound = self.config.liveness_bound_s
        if not self.run_until(since + bound, lambda: self.stable_leader() is not None):
            raise Violation(f"no leader {bound:.1f} s after faults stopped at t={since:.3f}")
        self.stats["settle_ms"] = max(self.stats["settle_ms"], round((self.t - since) * 1000))
        return self.stable_leader() or ""

    # ── the network ──────────────────────────────────────────────────

    def send(self, source: str, target: str, message: Any) -> None:
        if target == source or self.rng.random() < self.config.loss:
            return
        self.at(self.t + self.rng.uniform(*self.config.delay_s), "deliver", source, target, message)

    def send_all(self, source: str, messages: list[tuple[str, object]]) -> None:
        for target, message in messages:
            self.send(source, target, message)

    def _on_deliver(self, source: str, target: str, message: Any) -> None:
        node = self.nodes[target]
        if not node.up or self.groups[source] != self.groups[target] or {source, target} in self.cut:
            return
        if self.t < node.stalled_until:
            node.backlog.append((source, message))
            return
        self.handle(node, source, message)

    # ── a node's inputs ──────────────────────────────────────────────

    def _on_tick(self, node_id: str) -> None:
        self.at(self.t + self.config.tick_s, "tick", node_id)
        node = self.nodes[node_id]
        if not node.up or self.t < node.stalled_until:
            return
        now = node.now(self.t)
        self.send_all(node_id, node.core.tick(now))
        self.observe(node)
        if node.core.role == LEADER and now >= node.next_heartbeat:
            node.next_heartbeat = now + self.config.timings.heartbeat_s
            for peer in self.ids:
                self.send(node_id, peer, ("hb", node.core.heartbeat(), now, node.disk.log))

    def handle(self, node: SimNode, source: str, message: Any) -> None:
        core, now = node.core, node.now(self.t)
        if isinstance(message, VoteRequest):
            self.send(node.id, source, core.on_vote_request(message, now))
        elif isinstance(message, VoteReply):
            self.send_all(node.id, core.on_vote_reply(source, message, now))
        elif message[0] == "hb":
            _, beat, sent_at, leader_log = message
            stale = beat.term < core.term
            reply = core.on_heartbeat(beat, now)
            if stale and reply.success:
                raise Violation(f"{node.id} accepted a heartbeat of older term {beat.term}")
            self.send(node.id, source, ("hb_reply", reply, sent_at, node.disk.log))
        elif message[0] == "hb_reply":
            _, reply, sent_at, follower_log = message
            core.on_heartbeat_reply(source, reply, sent_at, now)
            if core.role == LEADER and reply.success and follower_log != node.disk.log:
                self.send(node.id, source, ("sync", core.term, node.id, node.disk.log))
        elif message[0] == "write":
            self.on_replicate(node, source, *message[1:])
        elif message[0] == "ack":
            _, term, position = message
            if core.observe_term(term, now) or position not in node.acks:
                return
            node.acks[position].add(source)
            term_, sequence = position
            if len(node.acks[position]) >= self.majority and sequence > self.acknowledged.get(term_, 0):
                self.acknowledged[term_] = sequence
                self.stats["acknowledged"] += 1
        elif message[0] == "sync":
            self.on_sync(node, *message[1:])
        self.observe(node)

    def on_replicate(self, node: SimNode, source: str, term: int, position: Position, prev: Position) -> None:
        core = node.core
        if term < core.term:
            self.send(node.id, source, ("ack", core.term, position))  # refused: the sender learns the term
            return
        core.observe_term(term, node.now(self.t))
        if node.disk.log == prev:
            node.disk.log = position
            self.send(node.id, source, ("ack", term, position))

    def on_sync(self, node: SimNode, term: int, leader: str, position: Position) -> None:
        """The adoption rule (replication.adoption.adoption_refusal)."""
        core = node.core
        if term < core.term:
            return
        if term > core.term:
            core.observe_term(term, node.now(self.t))
            return
        local = node.disk.log
        if position >= local or (leader == core.leader_id and term > local[0]):
            node.disk.log = position

    def client_write(self, node: SimNode) -> None:
        core, now = node.core, node.now(self.t)
        if core.role != LEADER:
            return
        if not core.lease_valid(now):
            self.stats["refused_writes"] += 1
            return
        newer = [t for t, at in self.elected_at.items() if t > core.term and at <= self.t]
        if newer:
            raise Violation(f"{node.id} (term {core.term}) accepted a write after term {min(newer)} elected")
        prev = node.disk.log
        position = (core.term, prev[1] + 1 if prev[0] == core.term else 1)
        node.disk.log = position
        node.acks[position] = {node.id}
        self.stats["writes"] += 1
        for peer in self.ids:
            self.send(node.id, peer, ("write", core.term, position, prev))

    def _on_write(self) -> None:
        self.at(self.t + self.config.write_every_s, "write")
        if self.t < self.quiet_until:
            return
        for node in self.nodes.values():
            if node.up and self.t >= node.stalled_until:
                self.client_write(node)

    # ── faults ───────────────────────────────────────────────────────

    def _on_fault(self) -> None:
        if self.settling:
            return
        self.at(self.t + self.rng.uniform(*self.config.fault_every_s), "fault")
        kind = self.rng.choice(("partition", "cut", "heal", "crash", "stall", "stall_leader", "quiet"))
        victim = self.rng.choice(self.ids)
        if kind == "stall_leader":
            leaders = [n for n in self.ids if self.nodes[n].core.role == LEADER]
            victim, kind = (leaders[0], "stall") if leaders else (victim, "stall")
        if kind == "partition":
            self.groups = {n: self.rng.randrange(2) for n in self.ids}
            self.at(self.t + self.rng.uniform(0.5, 4), "heal_all")
        elif kind == "cut":
            self.cut.add(frozenset(self.rng.sample(self.ids, 2)))
            self.at(self.t + self.rng.uniform(0.5, 4), "heal_all")
        elif kind == "heal":
            self._on_heal_all()
        elif kind == "quiet":
            self.quiet_until = self.t + self.rng.uniform(1, 5)
        elif kind == "crash" and self.nodes[victim].up:
            self.nodes[victim].up = False
            self.at(self.t + self.rng.uniform(0.1, 3), "restart", victim)
        elif kind == "stall":
            node = self.nodes[victim]
            node.stalled_until = max(node.stalled_until, self.t + self.rng.uniform(0.3, 2.5))
            self.at(node.stalled_until, "resume", victim)

    def _on_heal_all(self) -> None:
        self.groups = dict.fromkeys(self.ids, 0)
        self.cut.clear()

    def _on_restart(self, node_id: str) -> None:
        node = self.nodes[node_id]
        if node.up:
            return  # already restarted when the faults stopped
        node.up, node.stalled_until = True, 0.0
        node.boot(self.t)

    def _on_resume(self, node_id: str) -> None:
        node = self.nodes[node_id]
        if not node.up or self.t < node.stalled_until:
            return
        self.client_write(node)  # the first thing after the stall: before any timer or reply
        backlog, node.backlog = node.backlog, []
        for source, message in backlog:
            if node.up:
                self.handle(node, source, message)

    # ── invariants ───────────────────────────────────────────────────

    def observe(self, node: SimNode) -> None:
        core = node.core
        if core.role == LEADER and self.leaders.get(core.term) != node.id:
            if core.term in self.leaders:
                raise Violation(f"two leaders in term {core.term}: {self.leaders[core.term]} and {node.id}")
            earlier = max(((t, s) for t, s in self.acknowledged.items() if t < core.term), default=(0, 0))
            if node.disk.log < earlier:
                raise Violation(f"{node.id} leads term {core.term} without acknowledged write {earlier}")
            self.leaders[core.term] = node.id
            self.elected_at[core.term] = self.t
            self.stats["elections"] += 1

    def check(self) -> None:
        holders = [n.id for n in self.nodes.values() if n.up and n.core.lease_valid(n.now(self.t))]
        if len(holders) > 1:
            raise Violation(f"two valid leases at t={self.t:.3f}: {holders}")
        for node in self.nodes.values():
            if node.core.term < self.terms_seen[node.id]:
                raise Violation(
                    f"{node.id}'s term went back from {self.terms_seen[node.id]} to {node.core.term}"
                )
            self.terms_seen[node.id] = node.core.term


def run_fast_restart(seed: int, lose_data: bool, nodes: int = 3) -> dict[str, int]:
    """The leader crashes once every log matches and restarts 0.05-0.5 s later (before
    its followers time out) with its term and vote, and with or without its write log:
    a leader of a newer term within the bound, and never the node that lost its writes."""
    sim = Simulation(seed, SimConfig(nodes=nodes, faults=False, loss=0.0))
    for node_id in sim.ids:
        sim.at(sim.rng.uniform(0, sim.config.tick_s), "tick", node_id)
    sim.at(sim.config.write_every_s, "write")
    first = sim.await_leader(0.0)
    sim.run_until(sim.t + 0.5)  # some writes in its term
    sim.quiet_until = math.inf
    if not sim.run_until(sim.t + 2, lambda: len({n.disk.log for n in sim.nodes.values()}) == 1):
        raise Violation(f"logs never matched before the restart: {[n.disk.log for n in sim.nodes.values()]}")
    victim, old_term = sim.nodes[first], sim.nodes[first].core.term
    victim.up = False
    sim.run_until(sim.t + sim.rng.uniform(0.05, 0.5))
    if lose_data:
        victim.disk.log = (0, 0)
    sim._on_restart(victim.id)
    if victim.core.role == LEADER or victim.core.term != old_term:
        raise Violation(f"{victim.id} restarted as {victim.core.role} in term {victim.core.term}")
    leader = sim.await_leader(sim.t)
    if sim.nodes[leader].core.term <= old_term:
        raise Violation(f"{leader} leads term {sim.nodes[leader].core.term}, not newer than {old_term}")
    if lose_data and leader == victim.id:
        raise Violation(f"{leader} lost its writes and was elected")
    return {**sim.stats, "restarted_won": int(leader == victim.id)}


def run_seeds(seeds: range | list[int], config: SimConfig | None = None) -> dict[str, int]:
    totals: dict[str, int] = {}
    for seed in seeds:
        nodes = 3 if seed % 2 else 5
        sim = Simulation(seed, config or SimConfig(nodes=nodes))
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
