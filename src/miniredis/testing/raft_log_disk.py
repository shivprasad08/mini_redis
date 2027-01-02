"""Writes that become durable later (P9 b): the log simulator (``raft_log_sim``) with
each node's disk behind its memory, as with the ledger's writer thread.

Every write of a node (its entries, a truncation, its commit marker) becomes durable
after a random delay of up to ``disk_delay_s``, after every earlier write of that node.
A crash loses every write not durable yet; the node restarts from the rest. What may
only follow durable writes waits for them:

* a follower's AppendEntries success waits for every write that changed its log
  (entries, truncations), not for its commit marker (``AppendEntriesService``);
* the leader counts its own copy of an entry only once it is durable (the commit rule);
* a write the leader dropped (never sent) is answered "not applied" only once the
  truncation is durable (``NodeLog.dropped_durable``); a crash before then leaves its
  outcome unknown.

Two random faults besides the election simulator's: a leader's links turn slow for a
while (its heartbeats still pass, so it keeps its lease), so writes are still queued at
their deadline and dropped; and a leader that drops writes may crash before the
truncation is durable. (Without them no random run drops a write: 0 "not applied" in
seeds 1-300 of the log simulator.) A restarted node's queued requests are gone.

Mutations (each must be caught): ``early_ack`` (a success before the writes are
durable) and ``early_refusal`` ("not applied" before the truncation is durable: P9 b
before ``dropped_durable``). ``run_dropped_before_durable`` builds the window for the
second on every seed.

``python -m miniredis.testing.raft_log_disk --runs 300`` runs the seeds 1..runs.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from miniredis.election.raft_core import LEADER
from miniredis.replication.raft_log import ORIGIN, Entry, Position
from miniredis.testing.raft_log_scenarios import _elect, _scenario
from miniredis.testing.raft_log_sim import LogNode, LogSimConfig, LogSimulation
from miniredis.testing.raft_sim import Violation

State = tuple[list[Entry], Position]  # a node's log entries and commit marker


@dataclass(frozen=True)
class DiskSimConfig(LogSimConfig):
    disk_delay_s: float = 0.02  # a write is durable up to this long after the previous one
    slow_links: float = 0.2  # the share of random faults that slow the leader's links
    crash_dropping: float = 0.3  # the chance a leader crashes before its truncation is durable
    early_ack: bool = False  # mutation
    early_refusal: bool = False  # mutation


class DiskNode(LogNode):
    sim: DiskSimulation | None = None

    def boot(self, true_now: float) -> None:
        super().boot(true_now)
        self.boots = getattr(self, "boots", 0) + 1  # a write of an earlier boot is lost
        self.written: State = self.stored  # the latest write, durable or not
        self.disk_ready = 0.0  # when the latest write is durable
        self.log_ready = 0.0  # when the latest write that changed the log is durable
        self.after_disk: list[tuple[float, Callable[[], None]]] = []  # (ready, action)

    def persist(self, marker: Position | None = None) -> None:
        state = (list(self.log.entries), self.written[1] if marker is None else marker)
        if state == self.written:
            return
        sim = self.sim
        assert sim is not None
        ready = max(self.disk_ready, sim.t + sim.rng.uniform(0.0, sim.dc.disk_delay_s))
        self.disk_ready = ready
        if state[0] != self.written[0]:
            self.log_ready = ready
        self.written = state
        sim.at(ready, "disk", self.id, self.boots, state)

    def durable_last(self) -> Position:
        """The leader's own last entry the commit counts: its last durable one still in the log."""
        assert self.sim is not None
        if self.log_ready <= self.sim.t:
            return self.log.last()
        for entry in reversed(self.stored[0]):
            if self.log.contains(entry.position) and self.log.entry(entry.position) == entry:
                return entry.position
        return ORIGIN


class DiskSimulation(LogSimulation):
    def __init__(self, seed: int, config: DiskSimConfig | None = None) -> None:
        dc = config or DiskSimConfig()
        super().__init__(seed, dc)
        self.dc = dc
        self.nodes = {i: DiskNode(i, self.ids, self.rng, self.config, 0.0) for i in self.ids}
        for node in self.nodes.values():
            assert isinstance(node, DiskNode)
            node.sim = self
        self.stats.update(lost_writes=0, held_acks=0, held_refusals=0)

    def disk_node(self, node_id: str) -> DiskNode:
        node = self.nodes[node_id]
        assert isinstance(node, DiskNode)
        return node

    def _on_disk(self, node_id: str, boots: int, state: State) -> None:
        node = self.disk_node(node_id)
        if not node.up or node.boots != boots:
            self.stats["lost_writes"] += 1  # the node crashed before this write was durable
            return
        node.stored = state
        due = [action for ready, action in node.after_disk if ready <= self.t]
        node.after_disk = [(ready, action) for ready, action in node.after_disk if ready > self.t]
        for action in due:
            action()
        if node.leading:
            self.advance(node)  # its own copy may count now

    def send(self, source: str, target: str, message: Any) -> None:
        node = self.nodes.get(source)
        success = isinstance(message, tuple) and message[0] == "ae_reply" and message[2]
        if success and isinstance(node, DiskNode) and node.log_ready > self.t and not self.dc.early_ack:
            send = super().send
            node.after_disk.append((node.log_ready, lambda: send(source, target, message)))
            self.stats["held_acks"] += 1
            return
        super().send(source, target, message)

    def decide(self, node: LogNode, position: Position) -> None:
        before = set(self.refused)
        super().decide(node, position)
        dropped = self.refused - before
        assert isinstance(node, DiskNode)
        if not dropped or node.log_ready <= self.t:
            return
        if self.config.faults and not self.settling and self.rng.random() < self.dc.crash_dropping:
            self.at(self.rng.uniform(self.t, node.log_ready), "crash", node.id)
        if self.dc.early_refusal:
            return
        # Not "not applied" yet: only once the truncation is durable (lost in a crash: unknown).
        self.refused -= dropped
        self.stats["not_applied"] -= len(dropped)
        self.stats["unknown"] += len(dropped)
        self.stats["held_refusals"] += len(dropped)

        def refuse() -> None:
            self.refused |= dropped
            self.stats["not_applied"] += len(dropped)
            self.stats["unknown"] -= len(dropped)

        node.after_disk.append((node.log_ready, refuse))

    # ── faults ───────────────────────────────────────────────────────

    def _on_fault(self) -> None:
        if self.settling or self.rng.random() >= self.dc.slow_links:
            super()._on_fault()
            return
        self.at(self.t + self.rng.uniform(*self.config.fault_every_s), "fault")
        leader = next((n for n in self.ids if self.nodes[n].core.role == LEADER), None)
        if leader is not None:  # what it hands its links meanwhile starts only then
            self.links.held = {
                (leader, p): self.t + self.rng.uniform(2.5, 4.0) for p in self.ids if p != leader
            }

    def _on_crash(self, node_id: str) -> None:
        node = self.nodes[node_id]
        if node.up and not self.settling:
            node.up = False
            self.at(self.t + self.rng.uniform(0.1, 3), "restart", node_id)

    def _on_restart(self, node_id: str) -> None:
        if not self.nodes[node_id].up:  # its process's queued requests died with it
            self.links._pending = {i: r for i, r in self.links._pending.items() if r.source != node_id}
        super()._on_restart(node_id)

    def settle(self) -> str:
        self.links.held = {}
        return super().settle()


def run_seeds(seeds: range | list[int], **config: Any) -> dict[str, int]:
    totals: dict[str, int] = {}
    for seed in seeds:
        sim = DiskSimulation(seed, DiskSimConfig(nodes=3 if seed % 2 else 5, **config))
        try:
            stats = sim.run()
        except Violation as exc:
            raise Violation(f"seed {seed}: {exc}") from None
        for key, value in stats.items():
            merge = max if key == "settle_ms" else int.__add__
            totals[key] = merge(totals.get(key, 0), value)
    return totals


def run_dropped_before_durable(seed: int, **config: Any) -> dict[str, int]:
    """n0's links are slow, so write X never leaves it; at X's deadline n0 withdraws the
    requests carrying it and drops X (the truncation is written, not durable yet). n0
    crashes at once and restarts with X in its log (the truncation is lost); it is
    elected (its log is the longest) and commits X with its NOOP. X must not have been
    answered "not applied"; mutated (*early_refusal*) it was. Ends with a Violation only
    if a rule is broken."""
    sim = _scenario(seed, sim_class=DiskSimulation, config_class=DiskSimConfig, **config)
    assert isinstance(sim, DiskSimulation)
    n0 = sim.disk_node("n0")
    sim.links.slow = {("n0", peer): 10.0 for peer in sim.ids if peer != "n0"}
    sim.client_write(n0)
    x = n0.log.last()
    sim.run_until(sim.t + 3, lambda: x not in n0.pending)
    window = int(not n0.log.contains(x) and n0.log_ready > sim.t)
    n0.up = False  # before the truncation is durable
    sim.links.slow = {}
    sim._on_restart("n0")
    back = int(n0.log.contains(x))
    _elect(sim, "n0")
    sim.run_until(sim.t + 2, lambda: n0.log.applied >= x)
    return {**sim.stats, "window": window, "x_back": back, "x_committed": int(n0.log.applied >= x)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--runs", type=int, default=300)
    args = parser.parse_args()
    print(run_seeds(range(1, args.runs + 1)))


if __name__ == "__main__":
    main()
