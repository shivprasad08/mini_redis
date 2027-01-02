"""A seeded simulation of Raft reads, for linearizability checks (P6).

It extends the log simulation (``raft_log_sim``: the real ``RaftCore`` and ``RaftLog``
on the election simulator's fault model) with client reads at random nodes, served as
``election.raft_reads`` serves them:

* **a lease read** (the leader, ``lease_reads``): its NOOP is applied, its lease has at
  least one heartbeat interval left and it has applied its whole commit: served at once;
* **ReadIndex** (the leader): once its NOOP is applied it takes ``index = commit`` and
  the time ``since`` (its clock), sends a heartbeat round, and waits until a majority
  acknowledged a round sent at or after ``since`` (``RaftCore.confirmed_since``), then
  until it has applied up to ``index``;
* **a follower read**: the follower asks its leader for a read index (the leader
  answers with its commit at once while its lease holds, as for a lease read, otherwise
  runs the ReadIndex steps), then serves once it has applied up to that index. Reads
  are batched (P9 M2e): a follower has at most one ReadIndex request out; reads that
  arrive meanwhile wait together and go in the next request, sent when the reply comes.
  A read uses only a request sent after it arrived. A request not answered within
  ``REQUEST_TIMEOUT_S`` is abandoned and its reads go in the next one; a node that does
  not lead refuses a request, and its reads are refused.

A read not served within 2 s is refused. Nodes apply committed entries after a random
delay of up to ``apply_delay_s`` (a real node applies asynchronously), so a leader's
applied position can lag its commit as a follower's does.

Checked at every read served (``Violation``), besides the log simulation's checks:

* **linearizable reads**: the serving node has applied every entry committed (by any
  leader) before the read arrived. Entries are committed in log order (state machine
  safety, checked), so this is ``applied >= the highest committed position then``.

Mutations (each must be caught): ``serve_before_applied`` (the given kinds of read
serve without waiting until applied >= the read index; the lease skips its applied >=
commit check), ``serve_before_noop`` (a leader serves before its NOOP is applied),
``skip_confirmation`` (ReadIndex without a heartbeat round), ``join_inflight`` (a
follower read joins the ReadIndex request already out, M2e), ``share_abandoned`` (the
request sent after a timeout shares the abandoned request's reads, so a late answer to
the abandoned one serves reads that arrived after it was sent, M2e), and, with
``RaftCore.sticky`` patched off, ``check_leases=False`` lets a lease read without
stickiness reach the read check. Scripted scenarios (``raft_read_scenarios``) open
the windows random faults almost never open.

``python -m miniredis.testing.raft_read_sim --runs 200`` runs the seeds 1..runs.
"""

from __future__ import annotations

import argparse
import itertools
from dataclasses import dataclass, replace
from typing import Any

from miniredis.election.raft_core import LEADER
from miniredis.replication.raft_log import ORIGIN, Position
from miniredis.testing.raft_log_sim import LogNode, LogSimConfig, LogSimulation
from miniredis.testing.raft_sim import SimNode, Violation

READ_TIMEOUT_S = 2.0
REQUEST_TIMEOUT_S = 0.5  # as raft_reads.ROUND_TIMEOUT_S


@dataclass(frozen=True)
class ReadSimConfig(LogSimConfig):
    read_every_s: float = 0.03
    lease_reads: bool = True  # False: read_consistency = readindex
    apply_delay_s: float = 0.03
    # mutation: these kinds of read ("lease", "read_index", "follower") serve without
    # waiting until applied >= the read index (the lease: without applied >= commit)
    serve_before_applied: frozenset[str] = frozenset()
    serve_before_noop: bool = False  # mutation
    skip_confirmation: bool = False  # mutation
    join_inflight: bool = False  # mutation: a follower read joins the request already out
    share_abandoned: bool = False  # mutation: the next request reuses an abandoned one's reads
    check_leases: bool = True  # False (with stickiness patched off): only the read check catches it


@dataclass
class Read:
    rid: int
    origin: str  # the node the client asked
    started: float  # true time the read arrived
    required: Position  # the highest committed position then
    deadline: float
    stage: str = "noop"  # noop -> confirm (at the leader) -> apply (at the origin)
    at: str = ""  # the node the read waits at
    term: int = 0
    index: Position = ORIGIN
    since: float = 0.0  # the leader's clock when it took the index
    members: list[Read] | None = None  # a follower's ReadIndex request: the reads it serves


class ReadSimulation(LogSimulation):
    def __init__(self, seed: int, config: ReadSimConfig | None = None) -> None:
        rc = config or ReadSimConfig()
        super().__init__(seed, rc)
        self.rc = rc
        self.reads: list[Read] = []
        self.rids = itertools.count(1)
        self.ri_open: dict[str, list[Read]] = {}  # per follower: reads for the next request
        self.ri_out: dict[str, Read] = {}  # per follower: its request out (at most one)
        self.stats.update(lease=0, read_index=0, follower=0, refused_reads=0)

    def run(self) -> dict[str, int]:
        self.at(self.rc.read_every_s, "read")
        return super().run()

    # ── applying, after a delay ──────────────────────────────────────

    def apply(self, node: LogNode) -> None:
        if self.rc.apply_delay_s <= 0:
            super().apply(node)
            self.progress()
            return
        self.at(self.t + self.rng.uniform(0, self.rc.apply_delay_s), "apply", node.id)

    def _on_apply(self, node_id: str) -> None:
        node = self.node(node_id)
        if not node.up:
            return  # a restart replays its log
        if self.t < node.stalled_until:
            self.at(node.stalled_until, "apply", node_id)
            return
        super().apply(node)
        self.observe(node)
        self.progress()

    # ── clients ──────────────────────────────────────────────────────

    def _on_read(self) -> None:
        self.at(self.t + self.rc.read_every_s, "read")
        if self.t < self.quiet_until:
            return
        ready = [n for n in self.ids if self.nodes[n].up and self.t >= self.nodes[n].stalled_until]
        if ready:
            self.client_read(self.node(self.rng.choice(ready)))

    def client_read(self, node: LogNode) -> None:
        required = max(self.committed_in.values(), default=ORIGIN)
        read = Read(next(self.rids), node.id, self.t, required, self.t + READ_TIMEOUT_S)
        core = node.core
        if core.role == LEADER and node.leading:
            if self.lease_read(node):
                self.serve(node, read, "lease")
                return
            read.at, read.term = node.id, core.term
        elif core.leader_id is not None and core.leader_id != node.id:
            read.stage = "asked"
            out = self.ri_out.get(node.id)
            if out is not None and self.rc.join_inflight:
                assert out.members is not None
                out.members.append(read)  # the mutation: a request sent before it arrived
            else:
                self.ri_open.setdefault(node.id, []).append(read)
                if out is None:
                    self.send_request(node)
        else:
            self.stats["refused_reads"] += 1  # no leader elected yet
            return
        self.reads.append(read)
        self.progress()

    def send_request(self, node: LogNode) -> None:
        """One ReadIndex request for every read waiting at *node* (none out)."""
        members = self.ri_open.pop(node.id, [])
        leader = node.core.leader_id
        if not members or leader is None or leader == node.id or not node.up:
            return  # no leader to ask: the reads time out
        request = Read(next(self.rids), node.id, self.t, ORIGIN, self.t + READ_TIMEOUT_S, "asked")
        request.members = members
        self.ri_out[node.id] = request
        self.send(node.id, leader, ("ri", request))
        self.at(self.t + REQUEST_TIMEOUT_S, "ri_timeout", node.id, request.rid)

    def _on_ri_timeout(self, node_id: str, rid: int) -> None:
        out = self.ri_out.get(node_id)
        if out is not None and out.rid == rid:  # abandoned: its reads go in the next request
            assert out.members is not None
            del self.ri_out[node_id]
            waiting = [r for r in out.members if r.stage == "asked" and self.t < r.deadline]
            if self.rc.share_abandoned:  # the mutation: a late answer serves the next request's reads
                out.members[:] = waiting + self.ri_open.get(node_id, [])
                self.ri_open[node_id] = out.members
            else:
                self.ri_open[node_id] = waiting + self.ri_open.get(node_id, [])
            self.send_request(self.node(node_id))

    def _request_done(self, node: LogNode, request: Read) -> None:
        if self.ri_out.get(node.id) is request:
            del self.ri_out[node.id]
            self.send_request(node)

    def lease_holds(self, node: LogNode) -> bool:
        core, now = node.core, node.now(self.t)
        return (
            self.rc.lease_reads
            and (node.ready or self.rc.serve_before_noop)
            and core.lease_deadline - now >= core.timings.heartbeat_s
        )

    def lease_read(self, node: LogNode) -> bool:
        applied = node.log.applied >= node.log.commit or "lease" in self.rc.serve_before_applied
        return self.lease_holds(node) and applied

    def serve(self, node: LogNode, read: Read, kind: str) -> None:
        if node.log.applied < read.required:
            raise Violation(
                f"stale read: {node.id} served read {read.rid} ({kind}, arrived at {read.origin} at "
                f"t={read.started:.3f}) at applied {node.log.applied}, but {read.required} was "
                "committed before it arrived"
            )
        self.stats[kind] += 1

    # ── messages ─────────────────────────────────────────────────────

    def handle(self, node: SimNode, source: str, message: Any) -> None:
        if isinstance(message, tuple) and message[0] == "ri":
            read = message[1]
            assert isinstance(node, LogNode)
            core = node.core
            if core.role == LEADER and node.leading and self.lease_holds(node):
                self.send(node.id, source, ("ri_reply", read, node.log.commit))  # no round
            elif core.role == LEADER and node.leading:
                read.stage, read.at, read.term = "noop", node.id, core.term
                self.reads.append(read)
                self.progress()
            else:
                self.send(node.id, source, ("ri_refused", read))
            return
        if isinstance(message, tuple) and message[0] in ("ri_reply", "ri_refused"):
            request = message[1]
            assert isinstance(node, LogNode) and request.members is not None
            for read in request.members:
                if read.stage != "asked":
                    continue
                if message[0] == "ri_refused":
                    read.deadline = self.t  # refused at the next progress
                else:
                    read.stage, read.at, read.index = "apply", read.origin, message[2]
            self._request_done(node, request)
            self.progress()
            return
        super().handle(node, source, message)
        self.progress()

    def progress(self) -> None:
        """Move every waiting read as far as it can go now."""
        waiting: list[Read] = []
        for read in self.reads:
            if self.t >= read.deadline:
                self.stats["refused_reads"] += read.members is None  # a request is no read
                continue
            if read.stage == "asked" or not self.step(read):
                waiting.append(read)
        self.reads = waiting

    def step(self, read: Read) -> bool:
        """Advance *read*; True once it is served, refused or handed to another node."""
        node = self.node(read.at)
        if not node.up or self.t < node.stalled_until:
            return not node.up  # a crashed node forgets it (refused: the client times out)
        core = node.core
        if read.stage in ("noop", "confirm") and (core.role != LEADER or core.term != read.term):
            self.stats["refused_reads"] += read.members is None  # leadership lost
            return True
        if read.stage == "noop":
            if not (node.ready or self.rc.serve_before_noop):
                return False
            read.stage, read.index, read.since = "confirm", node.log.commit, node.now(self.t)
            self.heartbeat_round(node)
        if read.stage == "confirm":
            if not (core.confirmed_since(read.since) or self.rc.skip_confirmation):
                return False
            if read.origin != node.id:
                self.send(node.id, read.origin, ("ri_reply", read, read.index))
                return True
            read.stage = "apply"
        kind = "read_index" if core.role == LEADER else "follower"
        if node.log.applied >= read.index or kind in self.rc.serve_before_applied:
            self.serve(node, read, kind)
            return True
        return False

    def heartbeat_round(self, node: LogNode) -> None:
        now = node.now(self.t)
        for peer in self.ids:
            if peer != node.id:
                self.send(node.id, peer, ("hb", node.core.heartbeat(), now, node.disk.log))

    # ── the mutation that turns stickiness off ───────────────────────

    def check(self) -> None:
        if self.rc.check_leases:
            super().check()
            return
        for node in self.nodes.values():
            if node.core.term < self.terms_seen[node.id]:
                raise Violation(f"{node.id}'s term went back to {node.core.term}")
            self.terms_seen[node.id] = node.core.term

    def client_write(self, node: SimNode) -> None:
        if self.rc.check_leases:
            super().client_write(node)
            return
        elected, self.elected_at = self.elected_at, {}  # skip "a write after a newer leader"
        try:
            super().client_write(node)
        finally:
            self.elected_at = elected


def run_seeds(seeds: range | list[int], config: ReadSimConfig | None = None) -> dict[str, int]:
    totals: dict[str, int] = {}
    for seed in seeds:
        nodes = 3 if seed % 2 else 5
        sim = ReadSimulation(seed, replace(config or ReadSimConfig(), nodes=nodes))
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
    parser.add_argument("--runs", type=int, default=200)
    args = parser.parse_args()
    print(run_seeds(range(1, args.runs + 1)))


if __name__ == "__main__":
    main()
