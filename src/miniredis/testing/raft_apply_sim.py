"""A seeded simulation of the replicated state machine's results, for the P9 M2a check:
every node computes the same result for every log entry.

It extends the log simulation (``raft_log_sim``: the real ``RaftCore`` and ``RaftLog``
on the election simulator's fault model) with a real ``Store`` per node, to which every
applied entry is applied with the function every node runs
(``replication.state_machine.apply_write``). Clients send single-key writes on a few
keys: SET, DEL and EXPIRE (DEL and EXPIRE often of a missing key), and FENCED_SET with
tokens from a small range, so many are stale (refused at apply, with the entry logged).
A node's client gets the result its own copy produced.

Checked (``Violation``), besides the log simulation's checks:

* **identical results**: every node that applies an entry (a follower, the leader, a
  replay after a restart) gets the result the first node to apply it got: the reply,
  or the refusal;
* **timestamps never go back**: every entry's timestamp is at or above the log clock
  of the node applying it (the largest timestamp it applied before);
* at the end, every node that applied the whole log has the same keys, values, expiry
  deadlines (expired keys included), log clock and fencing high-water marks.

``expiry=True``: each node's store on its own drifting clock, and SET EX and EXPIRE
with absolute deadlines a fraction of a second ahead or relative TTLs, plus the
leader's background-expiry entries (a DEL that removes only an expired key). Each entry
carries the leader's timestamp (its clock, never below the previous entry's) and every
node applies it at that time (P9, open item (t)), so DEL and EXPIRE of a key at the
moment it expires get the same result everywhere.

Mutations (each must be caught):

* ``leader_closure``: the leader applies its own clients' writes with a second
  implementation, as before P9 (a command's own apply closure), which differs from the
  replicated one in one case: it accepts a FENCED_SET whose token equals the high-water
  mark;
* ``local_clock`` (with ``expiry``): every node applies entries at its own clock, not
  the entry's timestamp (expiry before P9);
* ``no_floor`` (with ``expiry``): the leader stamps entries with its clock alone, so a
  new leader with a slower clock goes back.

``python -m miniredis.testing.raft_apply_sim --runs 200`` runs the seeds 1..runs.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from dataclasses import dataclass, replace

from miniredis.election.raft_core import LEADER
from miniredis.mutex.protocol import FencingToken
from miniredis.protocol import encode_simple_string
from miniredis.replication.node_log import Write
from miniredis.replication.raft_log import Entry, Position
from miniredis.replication.state_machine import EXPIRED_ONLY, WriteRejected, apply_write
from miniredis.storage import Store
from miniredis.testing.raft_log_sim import WRITE_TIMEOUT_S, LogNode, LogSimConfig, LogSimulation
from miniredis.testing.raft_sim import SimNode, Violation

KEYS = (b"k0", b"k1", b"k2")
FAR_MS = 10**13  # an expiry deadline that never comes during a run


@dataclass(frozen=True)
class ApplySimConfig(LogSimConfig):
    leader_closure: bool = False  # mutation
    expiry: bool = False  # deadlines that pass during the run, on drifting clocks
    local_clock: bool = False  # mutation: apply at the node's clock, not the entry's timestamp
    no_floor: bool = False  # mutation: an entry's timestamp may be below the previous one


class ApplyNode(LogNode):
    def boot(self, true_now: float) -> None:
        super().boot(true_now)  # replay (the log up to its marker) rebuilds the store
        # The store's clock: 0 (expiry never decides anything), or with ``expiry`` this
        # node's drifting clock (set once by the simulation; kept across restarts).
        self.clock_source: Callable[[], float] | None = getattr(self, "clock_source", None)
        self.store = Store(clock=lambda: self.clock_source() if self.clock_source is not None else 0.0)


class ApplySimulation(LogSimulation):
    def __init__(self, seed: int, config: ApplySimConfig | None = None) -> None:
        ac = config or ApplySimConfig()
        super().__init__(seed, ac)
        self.ac = ac
        self.nodes = {i: ApplyNode(i, self.ids, self.rng, self.config, 0.0) for i in self.ids}
        if ac.expiry:
            for node in self.nodes.values():
                assert isinstance(node, ApplyNode)
                node.clock_source = lambda n=node: n.now(self.t)
        self.results: dict[Position, tuple[str, bytes]] = {}  # the first node's result per entry
        self.stats.update(results=0, refused=0, zeros=0, compared=0, expired=0)

    def apply_node(self, node_id: str) -> ApplyNode:
        node = self.nodes[node_id]
        assert isinstance(node, ApplyNode)
        return node

    # ── the state machine ────────────────────────────────────────────

    def applied_entry(self, node: LogNode, entry: Entry) -> None:
        assert isinstance(node, ApplyNode)
        write = entry.data
        if not isinstance(write, Write):
            return
        if write.ts_ms and write.ts_ms < node.store.log_clock_ms:
            raise Violation(
                f"timestamps never go back: {node.id} applies {entry.position} at {write.ts_ms} "
                f"after {node.store.log_clock_ms}"
            )
        now: float | None = node.store.advance_log_clock(write.ts_ms)  # as NodeLog._result
        if self.ac.local_clock:
            now = None
        own = node.leading and entry.position in node.pending
        result = self._leader_closure(node, write) if own and self.ac.leader_closure else None
        if result is None:
            try:
                w = write
                result = apply_write(
                    node.store,
                    w.op,
                    w.key,
                    w.value,
                    w.ttl_seconds,
                    w.expiry_deadline_ms,
                    w.fencing_token,
                    now,
                ).reply
            except WriteRejected as exc:
                result = exc.reply
        first = self.results.setdefault(entry.position, (node.id, result))
        self.stats["results"] += 1
        if first[0] != node.id or first[1] != result:
            self.stats["compared"] += 1
            if first[1] != result:
                raise Violation(
                    f"identical results: {node.id} applied {entry.position} ({write.op} {write.key!r}) "
                    f"with {result!r}, {first[0]} with {first[1]!r}"
                )
        if result.startswith(b"-"):
            self.stats["refused"] += 1
        elif result == b":0\r\n":
            self.stats["zeros"] += 1
        if write.value == EXPIRED_ONLY and result == b":1\r\n":
            self.stats["expired"] += 1

    @staticmethod
    def _leader_closure(node: ApplyNode, write: Write) -> bytes | None:
        """The mutation: a leader-only FENCED_SET that accepts a token equal to the
        high-water mark (the replicated apply refuses it). None: every other write goes
        through the replicated apply."""
        if write.op != "SET" or not write.fencing_token:
            return None
        current = node.store.get_watermark(write.key)
        if current is None or FencingToken.from_str(write.fencing_token) != FencingToken.from_str(current):
            return None
        node.store.set(write.key, write.value)
        return encode_simple_string("OK")

    # ── clients ──────────────────────────────────────────────────────

    def client_write(self, node: SimNode) -> None:
        assert isinstance(node, ApplyNode)
        core, now = node.core, node.now(self.t)
        if core.role != LEADER or not node.leading:
            return
        if not core.lease_valid(now) or not node.ready:
            self.stats["refused_writes"] += 1
            return
        newer = [t for t, at in self.elected_at.items() if t > core.term and at <= self.t]
        if newer:
            raise Violation(f"{node.id} (term {core.term}) accepted a write after term {min(newer)} elected")
        write = self._random_write(now)
        # The leader's timestamp, as NodeLog.append stamps it.
        previous = [e.data.ts_ms for e in node.log.entries[-1:] if isinstance(e.data, Write)]
        floor = 0 if self.ac.no_floor else max([*previous, node.store.log_clock_ms])
        write = replace(write, ts_ms=max(int(now * 1000), floor))
        entry = Entry(*node.log.next_position(core.term), data=write)
        self.append(node, entry)
        node.pending[entry.position] = self.t + WRITE_TIMEOUT_S
        self.stats["writes"] += 1
        self.advance(node)

    def _random_write(self, now: float) -> Write:
        rng, key = self.rng, self.rng.choice(KEYS)
        soon = int((now + rng.uniform(0.02, 0.4)) * 1000) if self.ac.expiry else FAR_MS
        kinds = ("SET", "SET_EX", "DEL", "EXPIRE", "FENCED_SET", "FENCED_SET")
        kind = rng.choice(kinds + (("SET_TTL", "EXPIRE_TTL", "EXPIRED") if self.ac.expiry else ()))
        if kind == "SET":
            return Write("SET", key, b"v%d" % rng.randrange(100))
        if kind == "SET_EX":
            return Write("SET", key, b"v%d" % rng.randrange(100), 1, soon)
        if kind == "SET_TTL":  # a relative TTL, from the entry's timestamp (Raft's SET EX)
            return Write("SET", key, b"t%d" % rng.randrange(100), 1)
        if kind == "EXPIRE":
            return Write("EXPIRE", key, b"", 1, soon)
        if kind == "EXPIRE_TTL":
            return Write("EXPIRE", key, b"", 1)
        if kind == "EXPIRED":  # the leader's background expiry
            return Write("DEL", key, EXPIRED_ONLY)
        if kind == "FENCED_SET":
            return Write("SET", key, b"f%d" % rng.randrange(100), 0, 0, f"1:{rng.randint(1, 6)}:1:n1")
        return Write("DEL", key)

    def settle(self) -> str:
        leader = super().settle()
        last = self.node(leader).log.last()
        states = {
            n: (
                sorted(self.apply_node(n).store.snapshot_items(include_expired=True)),
                self.apply_node(n).store.log_clock_ms,
                self.apply_node(n).store.fencing_watermarks(),
            )
            for n in self.ids
            if self.node(n).log.applied == last
        }
        if len({repr(s) for s in states.values()}) > 1:
            raise Violation(f"the stores differ after the logs converged: {states}")
        return leader


def run_seeds(seeds: range | list[int], config: ApplySimConfig | None = None) -> dict[str, int]:
    totals: dict[str, int] = {}
    for seed in seeds:
        sim = ApplySimulation(seed, replace(config or ApplySimConfig(), nodes=3 if seed % 2 else 5))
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
