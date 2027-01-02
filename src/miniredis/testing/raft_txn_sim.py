"""A seeded simulation of EXEC with WATCH against writes still in flight (P9, after M2b):
no write to a watched key is ordered between the WATCH and the transaction.

Since M2b a leader's writes wait for their commit outside the commit lock, so many are
appended but not applied when a transaction starts. PREPARE (the 2PC key lock, a
leader-side check) never took the commit lock: a write admitted before the lock can
still apply after it. That is safe because log order is append order: such a write is
before the transaction's TXN entry in the log on every node, so the transaction is
ordered after it, and EXEC re-checks WATCH only once every entry appended before the
lock has applied (the M2a barrier, ``Coordinator`` with ``set_log_barrier``). A write
admitted after the lock is refused until the decision. So no pending-keys set is needed.

This extends the apply simulation (``raft_apply_sim``: the real ``RaftCore``,
``RaftLog``, ``Store`` and ``apply_write``, with faults) with clients that run
``WATCH k; MULTI; SET k; EXEC`` on the leader, as the coordinator does: WATCH records
the key's version on the leader (the position of the last applied entry that touched
it), EXEC locks the key (writes to it are then refused), waits until the log's
unapplied end at that moment has applied, re-checks the version, then appends one TXN
entry (a SET of the key) or aborts. Transactions with earlier writes to their key still
in flight when they lock it come up on most seeds (``stats["over_inflight"]``).

Checked (``Violation``), besides the apply simulation's checks:

* **no lost update**: when a node applies a TXN entry, the key's version on that node
  is the one its WATCH recorded: no entry touching the key is between them in the log.

Mutations (each must be caught):

* ``no_barrier``: EXEC checks WATCH when it locks the key, against the applied state,
  without waiting for the writes already appended (the WATCH bug M2a fixed);
* ``no_lock``: PREPARE locks nothing, so a write admitted after it is appended between
  the WATCH check and the TXN entry.

``python -m miniredis.testing.raft_txn_sim --runs 200`` runs the seeds 1..runs.
"""

from __future__ import annotations

import argparse
import math
from dataclasses import dataclass, replace
from typing import Any

from miniredis.election.raft_core import LEADER
from miniredis.replication.node_log import Write
from miniredis.replication.raft_log import ORIGIN, Entry, Position
from miniredis.testing.raft_apply_sim import KEYS, ApplyNode, ApplySimConfig, ApplySimulation
from miniredis.testing.raft_log_sim import LogNode
from miniredis.testing.raft_sim import SimNode, Violation

POLL_S = 0.005  # the barrier's check interval
BARRIER_S = 1.0  # EXEC aborts if the earlier writes have not applied by then (txn timeout)
VOTE_S = (0.002, 0.02)  # from the WATCH re-check to the TXN append: the other PREPAREs, the decision


@dataclass(frozen=True)
class TxnSimConfig(ApplySimConfig):
    txn_share: float = 0.3  # share of a leader's client writes that start a transaction
    no_barrier: bool = False  # mutation
    no_lock: bool = False  # mutation


@dataclass
class Txn:
    tid: int
    node: str
    term: int
    key: bytes
    watched: Position  # the key's version on the leader at WATCH
    checked: bool = False  # WATCH re-checked, waiting for the votes
    done: bool = False  # decided and applied on its leader, or aborted
    entry: Position | None = None  # its TXN entry


class TxnSimulation(ApplySimulation):
    def __init__(self, seed: int, config: TxnSimConfig | None = None) -> None:
        self.tc = config or TxnSimConfig()
        super().__init__(seed, self.tc)
        self.version: dict[str, dict[bytes, Position]] = {n: {} for n in self.ids}
        self.locks: dict[str, dict[bytes, Txn]] = {n: {} for n in self.ids}
        self.txn_at: dict[Position, Txn] = {}  # TXN entry position -> its transaction
        self.tids = 0
        self.stats.update(txns=0, txn_committed=0, txn_aborted=0, over_inflight=0, locked=0)

    # ── the key locks (PREPARE) ──────────────────────────────────────

    def holder(self, node: ApplyNode, key: bytes) -> Txn | None:
        txn = self.locks[node.id].get(key)
        dropped = txn is not None and any(p == txn.entry for p, _ in self.refused)
        if txn is not None and (txn.done or node.leading != txn.term or dropped):
            self.locks[node.id].pop(key)  # decided, its leader's term is over, or TXN dropped
            return None
        return txn

    def refuses(self, node: ApplyNode, write: Write) -> bool:
        if self.holder(node, write.key) is None:
            return False
        self.stats["locked"] += 1
        return True

    # ── transactions ─────────────────────────────────────────────────

    def client_write(self, node: SimNode) -> None:
        assert isinstance(node, ApplyNode)
        core = node.core
        if core.role == LEADER and node.leading and node.ready and self.rng.random() < self.tc.txn_share:
            if core.lease_valid(node.now(self.t)):
                self.begin(node)
                return
        super().client_write(node)

    def begin(self, node: ApplyNode, key: bytes | None = None, exec_in: float | None = None) -> Txn:
        """WATCH k (the version on the leader's applied state), then EXEC a little later."""
        self.tids += 1
        key = key or self.rng.choice(KEYS)
        txn = Txn(self.tids, node.id, node.leading, key, self.version[node.id].get(key, ORIGIN))
        self.stats["txns"] += 1
        delay = self.rng.uniform(0.001, 0.05) if exec_in is None else exec_in
        self.at(self.t + delay, "exec", txn)
        return txn

    def _on_exec(self, txn: Txn) -> None:
        node = self.apply_node(txn.node)
        if not self.leading(node, txn) or self.holder(node, txn.key) is not None:
            return self.abort(txn)  # not the leader any more, or the key is locked (votes NO)
        if not self.tc.no_lock:
            self.locks[node.id][txn.key] = txn
        appended = node.log.last()  # the unapplied end when the key is locked
        if any(self.touches(e, txn.key) for e in node.log.after(node.log.applied, 10**9)):
            self.stats["over_inflight"] += 1  # an earlier write to the key is still in flight
        if self.tc.no_barrier:
            return self.recheck(node, txn)
        self._on_barrier(txn, appended, self.t + BARRIER_S)

    def _on_barrier(self, txn: Txn, appended: Position, deadline: float) -> None:
        node = self.apply_node(txn.node)
        if not self.leading(node, txn) or self.t >= deadline:
            return self.abort(txn)
        if node.log.applied < appended:
            self.at(self.t + POLL_S, "barrier", txn, appended, deadline)
            return
        self.recheck(node, txn)

    def recheck(self, node: ApplyNode, txn: Txn) -> None:
        """The WATCH re-check, then the other participants' votes before the decision."""
        if self.version[node.id].get(txn.key, ORIGIN) != txn.watched:
            return self.abort(txn)  # "watched key changed"
        txn.checked = True
        self.at(self.t + self.rng.uniform(*VOTE_S), "decide", txn)

    def _on_decide(self, txn: Txn) -> None:
        node = self.apply_node(txn.node)
        if not self.leading(node, txn):
            return self.abort(txn)
        write = Write("SET", txn.key, b"txn%d" % txn.tid)
        txn.entry = self.propose(node, write)
        self.txn_at[txn.entry] = txn

    def abort(self, txn: Txn) -> None:
        txn.done = True
        self.stats["txn_aborted"] += 1

    def leading(self, node: ApplyNode, txn: Txn) -> bool:
        return node.up and node.leading == txn.term and node.core.role == LEADER

    @staticmethod
    def touches(entry: Entry, key: bytes) -> bool:
        return isinstance(entry.data, Write) and entry.data.key == key

    # ── the state machine ────────────────────────────────────────────

    def applied_entry(self, node: LogNode, entry: Entry) -> None:
        assert isinstance(node, ApplyNode)
        txn = self.txn_at.get(entry.position)
        if txn is not None:
            current = self.version[node.id].get(txn.key, ORIGIN)
            if current != txn.watched:
                raise Violation(
                    f"lost update: {node.id} applies transaction {txn.tid}'s TXN {entry.position} on "
                    f"{txn.key!r}, watched at version {txn.watched}, after entry {current} wrote it"
                )
            if node.id == txn.node and not txn.done:
                txn.done = True  # its leader releases the key once the TXN applies
                self.stats["txn_committed"] += 1
        super().applied_entry(node, entry)
        if isinstance(entry.data, Write) and entry.data.key in KEYS:
            self.version[node.id][entry.data.key] = entry.position

    def _on_restart(self, node_id: str) -> None:
        if not self.nodes[node_id].up:  # else a no-op (already restarted)
            self.version[node_id] = {}  # rebuilt by the replay
            self.locks[node_id] = {}
        super()._on_restart(node_id)


def run_inflight(seed: int, **config: Any) -> dict[str, Any]:
    """Scripted (random runs line these up only sometimes), on a 3-node cluster without
    faults, n0 leading:

    1. WATCH k0; a write to k0 is appended (in flight) and then EXEC locks k0. The write
       is before the TXN in the log, so the transaction must abort ("earlier").
       ``no_barrier`` commits it, and the TXN applies after that write: caught.
    2. WATCH k1; EXEC locks k1 and re-checks WATCH; before the decision another client
       writes k1. The lock refuses it ("later"). ``no_lock`` appends it before the TXN:
       caught.
    """
    sim = TxnSimulation(seed, TxnSimConfig(nodes=3, faults=False, loss=0.0, **config))
    sim.quiet_until = math.inf  # no client writes but the scenario's
    for node_id in sim.ids:
        sim.at(sim.rng.uniform(0, sim.config.tick_s), "tick", node_id)
    sim.campaigners = {"n0"}
    sim.await_leader(0.0)
    n0 = sim.apply_node("n0")
    if not sim.run_until(sim.t + 3, lambda: n0.ready):
        raise Violation("n0 did not become ready")
    earlier = sim.begin(n0, b"k0", exec_in=0.0)
    inflight = sim.propose(n0, Write("SET", b"k0", b"earlier"))
    sim.run_until(sim.t + 2, lambda: earlier.done)
    later = sim.begin(n0, b"k1", exec_in=0.0)
    if not sim.run_until(sim.t + 2, lambda: later.checked or later.done):
        raise Violation("the second transaction did not reach its decision")
    late = Write("SET", b"k1", b"later")
    refused = sim.refuses(n0, late)
    if not refused:
        sim.propose(n0, late)
    sim.run_until(sim.t + 2, lambda: later.done and n0.log.applied == n0.log.last())
    return {
        **sim.stats,
        "earlier": "committed" if earlier.entry is not None else "aborted",
        "earlier_after_inflight": earlier.entry is not None and earlier.entry > inflight,
        "later_refused": refused,
        "later": "committed" if later.entry is not None else "aborted",
    }


def run_seeds(seeds: range | list[int], config: TxnSimConfig | None = None) -> dict[str, int]:
    totals: dict[str, int] = {}
    for seed in seeds:
        sim = TxnSimulation(seed, replace(config or TxnSimConfig(), nodes=3 if seed % 2 else 5))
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
