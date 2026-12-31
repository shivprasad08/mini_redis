"""A seeded simulation of client sessions on the Raft log, for exactly-once checks (P6).

It extends the log simulation (``raft_log_sim``: the real ``RaftCore`` and ``RaftLog``
on the election simulator's fault model) with clients that use sessions as the smart
client does, and a state machine per node that applies the real ``SessionTable``
(``miniredis.sessions``) as ``node_log`` does:

* a client first opens a session (an ``open`` entry; its id is the entry's position);
* then it sends one write at a time, ``(client id, seq, ack = seq - 1, at_ms)``, to the
  leader; the leader answers from its table if it already has the reply (or refuses an
  expired session), else appends a ``req`` entry and answers once it is applied;
* a write whose outcome the client does not know (the leader stepped down, crashed,
  or the write missed its 2 s deadline) is sent again with the *same* seq, to whichever
  node leads next; a session refused as expired is replaced by a new one.

Every node applies every committed entry to its table (``open`` / ``apply``); a new
request's write counts as applied on that node. ``at_ms`` is the leader's drifting
clock. Checked (``Violation``), besides the log simulation's checks:

* **exactly once**: no node applies the same (client id, seq) twice;
* **the first reply**: a duplicate is answered with the reply of its first application;
* at the end, every node that applied the whole log has the same session table.

Mutation (must be caught): ``unreplicated_dedup``: only the leader's own client path
records requests in the table (followers apply the write but do not learn it was
applied), so a retry after a failover, or a duplicate entry, is applied again.

Scripted scenario ``run_failover_retry`` (random faults almost never line it up): n0's
write reaches n1, n1's acknowledgement is lost, and n0 is cut off: the client never
gets a reply. n1 is elected and commits the write with its NOOP; the client retries
the same seq at n1, which must answer it from its table and not apply it again.

``python -m miniredis.testing.raft_session_sim --runs 200`` runs the seeds 1..runs.
"""

from __future__ import annotations

import argparse
import math
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any

from miniredis.election.raft_core import LEADER
from miniredis.replication.raft_log import Entry, Position
from miniredis.sessions import DISCARDED, EXPIRED, TTL_MS, Request, SessionTable, client_id
from miniredis.testing.raft_log_sim import WRITE_TIMEOUT_S, LogNode, LogSimConfig, LogSimulation
from miniredis.testing.raft_sim import SimNode, Violation


@dataclass(frozen=True)
class SessionSimConfig(LogSimConfig):
    clients: int = 4
    ttl_ms: int = TTL_MS  # shorter: sessions expire during the run (leaders' clocks drift)
    unreplicated_dedup: bool = False  # mutation


@dataclass
class Client:
    index: int
    session: str | None = None
    seq: int = 1
    waiting: tuple[str, Position] | None = None  # the leader and entry it waits for
    uncertain: bool = False  # the current seq may already be applied
    replies: dict[tuple[str, int], bytes] = field(default_factory=dict)


class SessionNode(LogNode):
    def boot(self, true_now: float) -> None:
        super().boot(true_now)  # replay (the log up to its marker) rebuilds the table
        self.table = SessionTable(ttl_ms=getattr(self.config, "ttl_ms", TTL_MS))
        self.writes: dict[tuple[str, int], Position] = {}  # the state machine: applied requests


class SessionSimulation(LogSimulation):
    def __init__(self, seed: int, config: SessionSimConfig | None = None) -> None:
        sc = config or SessionSimConfig()
        super().__init__(seed, sc)
        self.sc = sc
        self.nodes = {i: SessionNode(i, self.ids, self.rng, self.config, 0.0) for i in self.ids}
        self.users = [Client(i) for i in range(sc.clients)]
        self.first: dict[tuple[str, int], Position] = {}  # where each request was first applied
        self.lose: Callable[[str, str, Any], bool] | None = None  # scenarios: messages to drop
        self.stats.update(
            opened=0, answered=0, retried=0, duplicates=0, deduplicated=0, expired=0, expired_unknown=0
        )

    def send(self, source: str, target: str, message: Any) -> None:
        if self.lose is None or not self.lose(source, target, message):
            super().send(source, target, message)

    def session_node(self, node_id: str) -> SessionNode:
        node = self.nodes[node_id]
        assert isinstance(node, SessionNode)
        return node

    # ── the state machine ────────────────────────────────────────────

    def applied_entry(self, node: LogNode, entry: Entry) -> None:
        assert isinstance(node, SessionNode)
        data = entry.data
        if not (isinstance(data, tuple) and data[0] in ("open", "req")):
            return
        if data[0] == "open":
            _, user, at_ms = data
            reply = node.table.open(client_id(entry.position), at_ms)
        else:
            _, user, session, seq, at_ms = data
            key = (session, seq)

            def run() -> bytes:
                if key in node.writes:
                    raise Violation(
                        f"exactly once: {node.id} applied request {key} at {entry.position}, "
                        f"already applied at {node.writes[key]}"
                    )
                node.writes[key] = entry.position
                first = self.first.setdefault(key, entry.position)
                return b"applied at %d.%d" % first

            fields = {"seq": seq, "ack": seq - 1, "at_ms": at_ms}
            if self.sc.unreplicated_dedup and entry.position not in node.pending:
                reply = run()  # the mutation: a follower does not record it in its table
            else:
                reply = node.table.apply(session, fields, run)
                if node.writes.get(key) != entry.position and not reply.startswith(b"-"):
                    self.stats["deduplicated"] += 1  # a duplicate entry: answered, not applied
        if entry.position in node.pending and node.leading:
            self.deliver(self.users[user], node.id, entry.position, reply)

    # ── clients ──────────────────────────────────────────────────────

    def deliver(self, user: Client, node_id: str, position: Position | None, reply: bytes) -> None:
        if position is not None and user.waiting != (node_id, position):
            return  # an earlier attempt: the client gave up on it
        user.waiting = None
        if user.session is None:
            user.session, user.seq, user.uncertain = reply.split(b"\r\n")[1].decode(), 1, False
            self.stats["opened"] += 1
            return
        key = (user.session, user.seq)
        if reply.startswith(b"-"):
            message = reply[1:-2].decode()
            if message == DISCARDED:
                raise Violation(f"{key}: a sequential client's request was answered {message!r}")
            if message != EXPIRED:
                raise Violation(f"{key}: unexpected reply {reply!r}")
            self.stats["expired_unknown" if user.uncertain else "expired"] += 1
            user.session, user.uncertain = None, False  # a new session; this write is given up
            return
        first = self.first.get(key)
        if first is None or reply != b"applied at %d.%d" % first:
            raise Violation(f"{key} answered {reply!r}, first applied at {first}")
        if key in user.replies:
            raise Violation(f"{key} answered twice")
        user.replies[key] = reply
        self.stats["answered"] += 1
        user.seq, user.uncertain = user.seq + 1, False

    def client_write(self, node: SimNode) -> None:
        assert isinstance(node, SessionNode)
        core, now = node.core, node.now(self.t)
        for user in self.users:
            if user.waiting is not None:
                leader, position = user.waiting
                if position not in self.session_node(leader).pending:  # no reply: outcome unknown
                    user.waiting, user.uncertain = None, user.session is not None
                    self.stats["retried"] += 1
        if core.role != LEADER or not node.leading:
            return
        if not core.lease_valid(now) or not node.ready:
            self.stats["refused_writes"] += 1
            return
        newer = [t for t, at in self.elected_at.items() if t > core.term and at <= self.t]
        if newer:
            raise Violation(f"{node.id} (term {core.term}) accepted a write after term {min(newer)} elected")
        idle = [u for u in self.users if u.waiting is None]
        if not idle:
            return
        user = self.rng.choice(idle)
        at_ms = int(now * 1000)
        if user.session is None:
            data: tuple[object, ...] = ("open", user.index, at_ms)
        else:
            answered = node.table.check(Request(user.session, user.seq, user.seq - 1), at_ms)
            if answered is not None:
                self.stats["duplicates"] += 1
                self.deliver(user, node.id, None, answered)
                return
            data = ("req", user.index, user.session, user.seq, at_ms)
        entry = Entry(*node.log.next_position(core.term), data=data)
        self.append(node, entry)
        node.pending[entry.position] = self.t + WRITE_TIMEOUT_S
        user.waiting = (node.id, entry.position)
        self.stats["writes"] += 1
        self.advance(node)

    def settle(self) -> str:
        leader = super().settle()
        last = self.node(leader).log.last()
        states = {n: self.session_node(n).table.state() for n in self.ids if self.node(n).log.applied == last}
        if len({repr(s) for s in states.values()}) > 1:
            raise Violation(f"the session tables differ after the logs converged: {sorted(states)}")
        return leader


def run_failover_retry(seed: int, **config: Any) -> dict[str, int]:
    sim = SessionSimulation(seed, SessionSimConfig(nodes=3, faults=False, loss=0.0, clients=1, **config))
    sim.quiet_until = math.inf  # no client writes but the scenario's
    for node_id in sim.ids:
        sim.at(sim.rng.uniform(0, sim.config.tick_s), "tick", node_id)
    sim.campaigners = {"n0"}
    sim.await_leader(0.0)
    n0, n1, user = sim.session_node("n0"), sim.session_node("n1"), sim.users[0]
    if not sim.run_until(sim.t + 3, lambda: n0.ready):
        raise Violation("n0 did not become ready")
    sim.client_write(n0)
    if not sim.run_until(sim.t + 2, lambda: user.session is not None):
        raise Violation("the session was not opened")
    sim.cut.add(frozenset({"n0", "n2"}))
    sim.lose = lambda source, target, message: source == "n1" and message[0] == "ae_reply"
    sim.client_write(n0)
    x = n0.log.last()
    if not sim.run_until(sim.t + 1, lambda: n1.log.contains(x)):
        raise Violation("the write did not reach n1")
    sim.cut.add(frozenset({"n0", "n1"}))
    sim.lose = None
    if not sim.run_until(sim.t + 3, lambda: n0.leading == 0):
        raise Violation("n0 did not step down")
    sim.campaigners = {"n1"}
    if not sim.run_until(sim.t + 8, lambda: n1.leading != 0 and n1.ready):
        raise Violation("n1 was not elected")
    applied_by_n1 = int((user.session, user.seq) in n1.writes)
    before = sim.stats["duplicates"]
    sim.client_write(n1)  # notices the unknown outcome and retries the same seq at n1
    sim.run_until(sim.t + 2, lambda: user.waiting is None and user.seq == 2)
    return {
        **sim.stats,
        "applied_by_n1": applied_by_n1,
        "answered_from_table": sim.stats["duplicates"] - before,
        "answered_seq": user.seq - 1,
    }


def run_seeds(seeds: range | list[int], config: SessionSimConfig | None = None) -> dict[str, int]:
    totals: dict[str, int] = {}
    for seed in seeds:
        sim = SessionSimulation(seed, replace(config or SessionSimConfig(), nodes=3 if seed % 2 else 5))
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
