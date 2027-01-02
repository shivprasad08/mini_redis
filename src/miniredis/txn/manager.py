"""
Atomic multi-key transactions with two-phase commit (2PC).

The primary is the coordinator; the participants are every member of the
committed configuration (voters and learners), the coordinator included.

``TxnManager`` is the facade the node, the dispatcher and the gRPC service use;
the work is split by role:

* :mod:`miniredis.txn.types`        states, the ``Txn`` record, op conversions
* :mod:`miniredis.txn.participant`  the transaction table, key locks, PREPARE/DECIDE/QUERY
* :mod:`miniredis.txn.coordinator`  ``execute``: one EXEC's 2PC round
* :mod:`miniredis.txn.recovery`     cooperative termination of undecided transactions
* :mod:`miniredis.txn.rpc`          calls to the other participants
* :mod:`miniredis.txn.service`      the gRPC ``TxnService``

Unreachable participants learn the decision when they return (they list the
transaction as in doubt and recovery tells them).

A resolving ``Query`` *fences* the transaction on the old coordinator (it may no
longer decide COMMIT) and leaves a tombstone on a participant that never
prepared it (it may no longer PREPARE it), so the answers cannot change after
they were collected. A participant that answered COMMITTED did so only after the
coordinator durably decided COMMIT; one that answered ABORTED/UNKNOWN proves the
coordinator never got all YES votes or decided ABORT. Hence no transaction is
ever committed on one node and aborted on another.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from miniredis.logical_clock import LamportClock
from miniredis.txn.coordinator import Coordinator
from miniredis.txn.participant import Participant
from miniredis.txn.proto import txn_pb2
from miniredis.txn.recovery import Recovery
from miniredis.txn.rpc import TxnPeers
from miniredis.txn.service import TxnServicer
from miniredis.txn.types import (
    ABORTED,
    COMMITTED,
    DECIDED,
    IN_DOUBT,
    MAX_HISTORY,
    PREPARED,
    PREPARING,
    RESOLVE_IDLE_SECONDS,
    RESOLVE_INTERVAL_SECONDS,
    UNKNOWN,
    Ops,
    Txn,
    TxnUncertain,
)

__all__ = [
    "ABORTED",
    "COMMITTED",
    "DECIDED",
    "IN_DOUBT",
    "MAX_HISTORY",
    "PREPARED",
    "PREPARING",
    "RESOLVE_IDLE_SECONDS",
    "RESOLVE_INTERVAL_SECONDS",
    "UNKNOWN",
    "Ops",
    "Txn",
    "TxnManager",
    "TxnServicer",
    "TxnUncertain",
]


class TxnManager:
    def __init__(
        self,
        node_id: str,
        store: Any,
        ledger: Any,
        epoch_provider: Callable[[], int],
        leader_epoch: Callable[[], int],
        is_primary: Callable[[], bool],
        members: Callable[[], dict[str, Any]],
        lamport_clock: LamportClock | None = None,
        rpc_filter: Callable[[str, str], bool] | None = None,
        timeout_ms: int = 2000,
    ) -> None:
        self.node_id = node_id
        self._members = members
        self._participant = Participant(node_id, ledger, epoch_provider)
        self._peers = TxnPeers(
            node_id, members, leader_epoch, lamport_clock or LamportClock(), rpc_filter, timeout_ms
        )
        self._coordinator = Coordinator(
            node_id, store, self._participant, self._peers, leader_epoch, is_primary, members
        )
        self._recovery = Recovery(
            node_id, self._participant, self._peers, self._coordinator, leader_epoch, is_primary, members
        )
        self.stopped = asyncio.Event()

    def set_committer(self, apply_commit: Callable[[Txn], Awaitable[list[int]]]) -> None:
        """Dispatcher hook that applies a COMMIT as one TXN replication entry."""
        self._coordinator.apply_commit = apply_commit

    def set_log_barrier(
        self, unapplied_end: Callable[[], Any], wait_applied: Callable[[Any, float], Awaitable[bool]]
    ) -> None:
        """Raft: EXEC re-checks WATCH once the log's entries up to PREPARE are applied."""
        self._coordinator.log_last = unapplied_end
        self._coordinator.wait_applied = wait_applied

    # ── settings and test access ─────────────────────────────────────

    @property
    def timeout_ms(self) -> int:
        return self._peers.timeout_ms

    @timeout_ms.setter
    def timeout_ms(self, value: int) -> None:
        self._peers.timeout_ms = value

    @property
    def metrics(self) -> dict[str, Any]:
        return self._coordinator.metrics

    @property
    def test_hook(self) -> Callable[[str, Txn], Awaitable[None]] | None:
        """Tests: awaited at "local_prepared", "votes_collected", "decided"."""
        return self._coordinator.test_hook

    @test_hook.setter
    def test_hook(self, hook: Callable[[str, Txn], Awaitable[None]] | None) -> None:
        self._coordinator.test_hook = hook

    @property
    def _txns(self):  # tests read the table directly
        return self._participant.txns

    async def _send_decide(self, node_id: str, txid: str, decision: str, reason: str) -> bool:
        return await self._peers.send_decide(node_id, txid, decision, reason)

    # ── local state (participant) ────────────────────────────────────

    def lock_holder(self, key: bytes) -> str | None:
        return self._participant.lock_holder(key)

    def undecided_holder(self, key: bytes) -> str | None:
        """The PREPARED (undecided) transaction locking *key*, if any."""
        return self._participant.undecided_holder(key)

    def committed_holder(self, key: bytes) -> str | None:
        """The COMMITTED transaction locking *key* until it is applied here, if any."""
        return self._participant.committed_holder(key)

    def get(self, txid: str) -> Txn | None:
        return self._participant.get(txid)

    @property
    def participant(self) -> Participant:
        """The transaction table (P7: captured and restored by ``state_snapshot``)."""
        return self._participant

    def states(self) -> dict[str, str]:
        """txid -> COMMITTED/ABORTED/PREPARED on this node (invariant checks)."""
        return self._participant.states()

    def in_doubt(self) -> list[Txn]:
        return self._participant.in_doubt()

    def restore(self, records: list[Any]) -> None:
        """Rebuild prepared/decided transactions from the ledger (after replay)."""
        self._participant.restore(records)

    def on_applied(self, txid: str, ops: Ops) -> None:
        """The transaction's TXN entry was applied here (replication, replay or commit)."""
        self._participant.on_applied(txid, ops)

    def snapshot_states(self) -> list[tuple[str, str, bool]]:
        return self._participant.snapshot_states()

    def merge_snapshot_states(self, states: list[tuple[str, str, bool]]) -> list[str]:
        return self._participant.merge_snapshot_states(states)

    async def on_synced(self, primary_address: str) -> None:
        await self._recovery.on_synced(primary_address)

    async def handle_prepare(
        self, txid: str, coordinator: str, epoch: int, ops: Ops, participants: list[str]
    ) -> tuple[bool, str]:
        return await self._participant.handle_prepare(txid, coordinator, epoch, ops, participants)

    async def handle_decide(
        self, txid: str, decision: str, epoch: int, reason: str, sender: str
    ) -> tuple[bool, str]:
        return await self._participant.handle_decide(txid, decision, epoch, reason, sender)

    def handle_query(self, txid: str, epoch: int, resolve: bool) -> txn_pb2.TxnInfo:
        return self._participant.handle_query(txid, epoch, resolve)

    # ── coordinator and recovery ─────────────────────────────────────

    async def execute(self, ops: Ops, watch: dict[bytes, Any]) -> dict[str, Any]:
        """Run 2PC for *ops*. Returns {txid, decision, reason, results}."""
        return await self._coordinator.execute(ops, watch)

    async def resolve_once(self, poll_peers: bool = True) -> None:
        await self._recovery.resolve_once(poll_peers)

    # ── status / lifecycle ───────────────────────────────────────────

    def report(self) -> dict[str, Any]:
        prepared = self.in_doubt()
        active = self._coordinator.active
        return {
            "node_id": self.node_id,
            "metrics": {
                "commits": self.metrics["commits"],
                "aborts": dict(self.metrics["aborts"]),
                "aborts_total": sum(self.metrics["aborts"].values()),
                "prepared": len(prepared),
                "in_doubt": sum(1 for t in prepared if t.in_doubt or t.txid not in active),
            },
            "locked_keys": {k.decode(errors="replace"): v for k, v in self._participant.locks.items()},
            "recent": [self._summary(t) for t in reversed(list(self._participant.txns.values())[-50:])],
        }

    def _summary(self, txn: Txn) -> dict[str, Any]:
        body = txn.summary()
        if txn.txid in self._coordinator.active and txn.state in (PREPARED, PREPARING):
            body["state"] = PREPARING  # coordinator still collecting votes
        return body

    async def status(self, txid: str) -> dict[str, Any]:
        """TXSTATUS <txid>: this node's record plus every member's state."""
        local = self._participant.txns.get(txid)
        nodes: dict[str, str] = {}
        info_any: txn_pb2.TxnInfo | None = None
        for node_id, member in sorted(self._members().items()):
            if node_id == self.node_id:
                nodes[node_id] = local.display_state if local is not None else UNKNOWN
                continue
            info = await self._peers.query(member.grpc_address, txid, resolve=False)
            nodes[node_id] = "UNREACHABLE" if info is None else info.state
            if info is not None and info.state != UNKNOWN and info_any is None:
                info_any = info
        states = set(nodes.values())
        decision = (
            COMMITTED
            if COMMITTED in states
            else ABORTED
            if ABORTED in states
            else (IN_DOUBT if PREPARED in states or IN_DOUBT in states else UNKNOWN)
        )
        body = (
            self._summary(local)
            if local is not None
            else {
                "txid": txid,
                "coordinator": info_any.coordinator_id if info_any else "",
                "votes": {},
                "reason": info_any.reason if info_any else "",
                "state": decision,
            }
        )
        body.update({"decision": decision, "nodes": nodes})
        return body

    def start(self) -> None:
        self._recovery.start()

    async def stop(self) -> None:
        self._coordinator.halted = True
        self.stopped.set()
        await self._recovery.stop()
        await self._peers.close()
