"""A seeded simulation of Raft snapshots, log compaction and InstallSnapshot (P7).

It extends the log simulation (``raft_log_sim``: the real ``RaftCore`` and ``RaftLog``
on the election simulator's fault model) with what P7 adds to a node:

* a state machine (the written ids, in order) and its session table (the ids already
  applied): a client may send a write again (a retry, 20 %), and an entry whose id is in
  the table is answered, not applied;
* every ``snap_every`` applied entries a node captures its *applied* state (the
  positions applied, the data, the table) and writes it; once the write is durable
  (5-50 ms later; lost if the node crashes first) the snapshot becomes the node's, older
  files are deleted and the log is cut up to it, keeping ``trail`` entries
  (``RaftLog.compact_to``). A restart restores the latest durable snapshot and replays
  the log after it;
* a leader whose follower needs an entry it has cut streams its latest durable snapshot,
  in ``chunks`` pieces read ``chunk_s`` apart from the file, which is pinned (not
  deleted by a newer snapshot) until the stream ends; a broken stream (a crash, a lost
  message, a step-down) is retried after 0.5 s from the start;
* a follower installs only a snapshot newer than its commit; if its log holds the
  snapshot's last entry it keeps the entries after it, else its log restarts at the
  snapshot (``RaftLog.reset``); either way its state becomes the snapshot's.

Checked (``Violation``), besides the log simulation's checks:

* state machine safety, across snapshots: a restored or installed snapshot's k-th
  position is the k-th entry every node applies;
* exactly once: no node applies an entry, or a write id, twice;
* a node's commit never moves back while it is up;
* a restart finds every entry after its durable snapshot in its log (none lost);
* a streamed snapshot's file exists for every chunk read;
* at the end, every node that applied the whole log holds the same data.

Mutations (each must be caught, ``raft_snapshot_scenarios`` opens the window):
``cut_before_durable`` (the log is cut when a snapshot is captured, before it is
written), ``install_older`` (a follower installs a snapshot older than its commit),
``no_session_table`` (snapshots leave the session table out), ``replay_overlap`` (after a
restore, entries the snapshot already holds are applied again), ``snapshot_uncommitted``
(a snapshot captures the leader's uncommitted entries, as an async leader's early
apply), ``unpinned_stream`` (a newer snapshot deletes a file being streamed).

``python -m miniredis.testing.raft_snapshot_sim --runs 1000`` runs the seeds 1..runs.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from miniredis.election.raft_core import LEADER
from miniredis.replication.raft_log import ORIGIN, Entry, Position, RaftLog
from miniredis.testing.raft_log_sim import (
    NOOP,
    REQUEST_TIMEOUT_S,
    WRITE_TIMEOUT_S,
    LogNode,
    LogSimConfig,
    LogSimulation,
)
from miniredis.testing.raft_sim import SimNode, Simulation, Violation

STREAM_TIMEOUT_S = 0.5  # a leader streams a snapshot to a follower again after this
EVERYTHING = 1 << 30


@dataclass(frozen=True)
class SnapSimConfig(LogSimConfig):
    snap_every: int = 6  # applied entries between snapshots
    trail: int = 2  # entries kept before the snapshot's position when the log is cut
    chunks: int = 3
    chunk_s: float = 0.02
    write_s: tuple[float, float] = (0.005, 0.05)  # until a captured snapshot is durable
    retry: float = 0.2  # a client write sends a recent id again
    cut_before_durable: bool = False  # mutations (see the module docstring)
    install_older: bool = False
    no_session_table: bool = False
    replay_overlap: bool = False
    snapshot_uncommitted: bool = False
    unpinned_stream: bool = False


@dataclass(frozen=True)
class Snap:
    position: Position
    applied: tuple[Position, ...]  # the positions applied, in order (the state machine's history)
    data: tuple[int, ...]  # the write ids applied, in order
    table: frozenset[int]  # the session table: the ids already applied


class SnapNode(LogNode):
    """Durable: term, vote, the log (base, entries, commit marker), the latest snapshot."""

    def boot(self, true_now: float) -> None:
        entries, marker = getattr(self, "stored", ([], ORIGIN))
        self.stored = ([], ORIGIN)
        super().boot(true_now)
        self.stored = (entries, marker)
        self.disk_base: Position = getattr(self, "disk_base", ORIGIN)
        self.snap_disk: Snap | None = getattr(self, "snap_disk", None)
        self.log = RaftLog(self.disk_base, entries, marker)
        self.core._log_position = self.log.last
        self.boots = getattr(self, "boots", 0) + 1
        self.data: list[int] = []
        self.table: set[int] = set()
        self.files = {self.snap_disk.position: self.snap_disk} if self.snap_disk else {}
        self.pins: Counter[Position] = Counter()
        self.streams: dict[str, float] = {}  # leader: peer -> when its stream may start again
        self.taking: Snap | None = None  # captured, being written
        self.mark = 0  # len(applied) at the last capture
        self.high = self.log.commit  # the highest commit since boot

    def persist(self, marker: Position | None = None) -> None:
        super().persist(marker)
        self.disk_base = self.log.base


class SnapSimulation(LogSimulation):
    def __init__(self, seed: int, config: SnapSimConfig | None = None) -> None:
        sc = config or SnapSimConfig()
        super().__init__(seed, sc)
        self.sc = sc
        self.nodes = {i: SnapNode(i, self.ids, self.rng, self.config, 0.0) for i in self.ids}
        self.lose: Callable[[str, str, Any], bool] | None = None  # scenarios: messages to drop
        self.stats.update(
            snapshots=0, compacted=0, streams=0, installs=0, kept_pinned=0, retries=0, deduplicated=0
        )

    def snap_node(self, node_id: str) -> SnapNode:
        node = self.nodes[node_id]
        assert isinstance(node, SnapNode)
        return node

    def send(self, source: str, target: str, message: Any) -> None:
        if self.lose is None or not self.lose(source, target, message):
            super().send(source, target, message)

    # ── the state machine ────────────────────────────────────────────

    def applied_entry(self, node: LogNode, entry: Entry) -> None:
        assert isinstance(node, SnapNode)
        if len(node.applied) > 1 and node.applied[-2] >= entry.position:
            raise Violation(f"{node.id} applies {entry.position} again, after {node.applied[-2]}")
        if not isinstance(entry.data, tuple):
            return
        wid = entry.data[1]
        if wid in node.table:
            self.stats["deduplicated"] += 1
            return
        if wid in node.data:
            raise Violation(f"exactly once: {node.id} applies write {wid} again at {entry.position}")
        node.data.append(wid)
        node.table.add(wid)

    def apply(self, node: LogNode) -> None:
        super().apply(node)
        assert isinstance(node, SnapNode)
        self.maybe_snapshot(node)

    def adopt(self, node: SnapNode, snap: Snap) -> None:
        """*node*'s state becomes *snap*'s; its history must be every node's."""
        for k, position in enumerate(snap.applied):
            if any(p == position for p, _ in self.refused):  # positions only: no data here
                raise Violation(
                    f"{node.id}'s snapshot {snap.position} holds {position}, answered 'not applied'"
                )
            if k == len(self.applied_order):
                self.applied_order.append(position)
            elif self.applied_order[k] != position:
                raise Violation(
                    f"state machine safety: {node.id}'s snapshot {snap.position} holds {position} "
                    f"as entry {k + 1}, another node applied {self.applied_order[k]}"
                )
        node.applied, node.data, node.table = list(snap.applied), list(snap.data), set(snap.table)
        node.mark = len(node.applied)

    # ── snapshots and compaction ─────────────────────────────────────

    def maybe_snapshot(self, node: SnapNode) -> None:
        sc = self.sc
        if not node.up or node.taking is not None:
            return
        upto, applied, data = node.log.applied, list(node.applied), list(node.data)
        if sc.snapshot_uncommitted:  # mutation: the early-applied (uncommitted) entries too
            for entry in node.log.after(upto, EVERYTHING):
                applied.append(entry.position)
                if isinstance(entry.data, tuple) and entry.data[1] not in data:
                    data.append(entry.data[1])
            upto = node.log.last()
        if len(applied) - node.mark < sc.snap_every:
            return
        table = frozenset() if sc.no_session_table else frozenset(data)
        snap = Snap(upto, tuple(applied), tuple(data), table)
        node.taking, node.mark = snap, len(applied)
        if sc.cut_before_durable:
            self.compact(node, upto)
        self.at(self.t + self.rng.uniform(*sc.write_s), "snap_durable", node.id, node.boots, snap)

    def _on_snap_durable(self, node_id: str, boots: int, snap: Snap) -> None:
        node = self.snap_node(node_id)
        if not node.up or node.boots != boots:
            return  # crashed while writing it: the snapshot is lost
        node.taking = None
        if node.snap_disk is not None and snap.position <= node.snap_disk.position:
            return  # an install overtook it
        node.snap_disk = node.files[snap.position] = snap
        self.stats["snapshots"] += 1
        for position in [p for p in node.files if p != snap.position]:
            if node.pins[position] and not self.sc.unpinned_stream:
                self.stats["kept_pinned"] += 1
            else:
                del node.files[position]
        self.compact(node, snap.position)

    def compact(self, node: SnapNode, position: Position) -> None:
        dropped = node.log.compact_to(position, self.sc.trail)
        if dropped:
            self.stats["compacted"] += dropped
            node.persist()

    def _on_restart(self, node_id: str) -> None:
        node = self.snap_node(node_id)
        if node.up:
            return
        Simulation._on_restart(self, node_id)  # boot: the durable state only
        snap, log = node.snap_disk, node.log
        at = snap.position if snap else log.base
        if at < log.base or (snap is None and log.base != ORIGIN):
            raise Violation(f"{node_id} restarts with its snapshot at {at}, its log cut up to {log.base}")
        if snap is not None:
            self.adopt(node, snap)
            log.commit = max(log.commit, at)
            log.applied = log.base if self.sc.replay_overlap else at  # mutation: replays from the base
        node.high = log.commit
        self.apply(node)

    # ── InstallSnapshot ──────────────────────────────────────────────

    def stream(self, node: SnapNode, peer: str) -> None:
        snap = node.snap_disk
        if node.streams.get(peer, 0.0) > self.t or not self.nodes[peer].up or snap is None:
            return
        node.streams[peer] = self.t + STREAM_TIMEOUT_S
        node.pins[snap.position] += 1
        self.stats["streams"] += 1
        self.at(self.t + self.sc.chunk_s, "chunk", node.id, node.boots, node.leading, peer, snap, 1)

    def _on_chunk(self, node_id: str, boots: int, leading: int, peer: str, snap: Snap, i: int) -> None:
        node = self.snap_node(node_id)
        if node.boots != boots:
            return  # it restarted: the stream and its pin are gone
        if node.up and node.leading == leading:
            if snap.position not in node.files:
                raise Violation(f"{node_id} streams snapshot {snap.position} to {peer}: its file was deleted")
            if i < self.sc.chunks:
                self.at(self.t + self.sc.chunk_s, "chunk", node_id, boots, leading, peer, snap, i + 1)
                return
            self.send(node_id, peer, ("is", leading, snap))
        node.pins[snap.position] -= 1
        current = node.snap_disk.position if node.snap_disk else None
        if not node.pins[snap.position] and snap.position != current:
            node.files.pop(snap.position, None)

    def on_install(self, node: SnapNode, source: str, term: int, snap: Snap) -> None:
        core, log = node.core, node.log
        if term < core.term:
            self.send(node.id, source, ("is_reply", core.term, ORIGIN))
            return
        core.observe_term(term, node.now(self.t))
        if core.role == LEADER:
            raise Violation(f"{node.id} leads term {core.term} and got InstallSnapshot of that term")
        if snap.position <= log.commit and not self.sc.install_older:
            self.send(node.id, source, ("is_reply", term, log.commit))  # already holds it
            return
        held = log.contains(snap.position)
        if held and self.sc.replay_overlap:  # mutation: keeps its log and where it applied up to
            applied = log.applied
            log.commit = max(log.commit, snap.position)
            self.adopt(node, snap)
            log.applied = applied
        else:
            later = log.after(snap.position, EVERYTHING) if held else []
            log.reset(snap.position)
            for entry in later:
                log.append(entry)
            self.adopt(node, snap)
        node.snap_disk = snap
        node.files = {p: f for p, f in node.files.items() if node.pins[p]} | {snap.position: snap}
        node.persist(log.commit)
        self.stats["installs"] += 1
        self.apply(node)
        self.send(node.id, source, ("is_reply", term, snap.position))

    def on_install_reply(self, node: SnapNode, source: str, term: int, match: Position) -> None:
        core = node.core
        if core.observe_term(term, node.now(self.t)) or core.role != LEADER or term != core.term:
            return
        node.streams.pop(source, None)
        node.inflight.pop(source, None)
        if match != ORIGIN:
            node.match[source] = max(node.match.get(source, ORIGIN), match)
            node.next[source] = match
            self.advance(node)

    # ── the leader ───────────────────────────────────────────────────

    def start_leading(self, node: LogNode) -> None:
        """As the log simulation's, but an entry the leader cut is in its snapshot."""
        assert isinstance(node, SnapNode)
        earlier = max((p for t, p in self.committed_in.items() if t < node.core.term), default=ORIGIN)
        if not node.log.contains(earlier) and earlier > node.log.base:
            raise Violation(f"{node.id} leads term {node.core.term} without committed entry {earlier}")
        node.leading, node.ready, node.pending = node.core.term, False, {}
        node.next = {p: node.log.last() for p in self.ids if p != node.id}
        node.match, node.sent, node.commit_sent, node.inflight = {}, {}, {}, {}
        node.carried, node.handed, node.streams = {}, {}, {}
        self.links.reset(node.id)
        self.append(node, Entry(*node.log.next_position(node.core.term), data=NOOP))
        self.advance(node)

    def replicate(self, node: LogNode, heartbeat: bool = False) -> None:
        """As the log simulation's, but a follower that needs a cut entry gets the snapshot."""
        assert isinstance(node, SnapNode)
        if node.core.role != LEADER or not node.leading:
            return
        for peer in self.ids:
            if peer == node.id:
                continue
            prev = node.next.get(peer, node.log.commit)
            if not node.log.contains(prev):
                if prev < node.log.base:
                    self.stream(node, peer)
                    continue
                prev = node.next[peer] = node.log.commit
            entries = node.log.after(prev, self.sc.batch)
            if not (entries or heartbeat or node.commit_sent.get(peer, ORIGIN) < node.log.commit):
                continue
            if not heartbeat and node.inflight.get(peer, 0.0) > self.t:
                continue
            if not self.nodes[peer].up:
                continue
            node.commit_sent[peer] = node.log.commit
            node.inflight[peer] = self.t + REQUEST_TIMEOUT_S
            message = ("ae", node.core.term, prev, tuple(entries), node.log.commit)
            self.links.hand(node, peer, message, entries)

    def on_append_reply(
        self, node: LogNode, source: str, term: int, success: bool, match: Position, hint: Position
    ) -> None:
        core = node.core
        if not success and core.role == LEADER and term == core.term and hint < node.log.base:
            node.inflight.pop(source, None)
            self._count(node, source, None)
            node.next[source] = hint  # cut: the next replicate streams the snapshot
            self.stats["repairs"] += 1
            return
        super().on_append_reply(node, source, term, success, match, hint)

    def handle(self, node: SimNode, source: str, message: Any) -> None:
        assert isinstance(node, SnapNode)
        if isinstance(message, tuple) and message[0] == "is":
            self.on_install(node, source, *message[1:])
        elif isinstance(message, tuple) and message[0] == "is_reply":
            self.on_install_reply(node, source, *message[1:])
        else:
            super().handle(node, source, message)
            return
        self.observe(node)

    def client_write(self, node: SimNode, retry: int | None = None) -> None:
        assert isinstance(node, SnapNode)
        core, now = node.core, node.now(self.t)
        if core.role != LEADER or not node.leading:
            return
        if not core.lease_valid(now) or not node.ready:
            self.stats["refused_writes"] += 1
            return
        newer = [t for t, at in self.elected_at.items() if t > core.term and at <= self.t]
        if newer:
            raise Violation(f"{node.id} (term {core.term}) accepted a write after term {min(newer)} elected")
        if retry is None and self.clients and self.rng.random() < self.sc.retry:
            retry = self.rng.randint(max(1, self.clients - 8), self.clients)
        if retry is None:
            self.clients += 1
        else:
            self.stats["retries"] += 1
        entry = Entry(*node.log.next_position(core.term), data=("w", retry or self.clients))
        self.append(node, entry)
        node.pending[entry.position] = self.t + WRITE_TIMEOUT_S
        self.stats["writes"] += 1
        self.maybe_snapshot(node)  # counts applied entries only, unless mutated
        self.advance(node)

    # ── invariants ───────────────────────────────────────────────────

    def check(self) -> None:
        super().check()
        for node in self.nodes.values():
            assert isinstance(node, SnapNode)
            if node.up and node.log.commit < node.high:
                raise Violation(f"{node.id}'s commit went back from {node.high} to {node.log.commit}")
            node.high = max(node.high, node.log.commit)

    def settle(self) -> str:
        leader = super().settle()
        last = self.node(leader).log.last()
        states = {n: self.snap_node(n).data for n in self.ids if self.node(n).log.applied == last}
        if len({repr(s) for s in states.values()}) > 1:
            raise Violation(f"the data differs after the logs converged: {sorted(states)}")
        return leader


def run_seeds(seeds: range | list[int], config: SnapSimConfig | None = None) -> dict[str, int]:
    totals: dict[str, int] = {}
    for seed in seeds:
        sim = SnapSimulation(seed, replace(config or SnapSimConfig(), nodes=3 if seed % 2 else 5))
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
