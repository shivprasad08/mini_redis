"""The coordinator role of 2PC, run by the primary for each EXEC.

1. txid = ``<election epoch>-<per-epoch counter>``; WATCHed keys are checked
   against the versions recorded at WATCH time (optimistic concurrency).
2. PREPARE on itself, then on every other participant (``TxnService.Prepare``).
3. COMMIT only if every participant voted YES within ``--txn-timeout-ms``, the
   node is still the primary of that epoch and no newer primary has asked about
   the transaction; otherwise ABORT. The decision is appended to the ledger
   and made durable *before* anything is sent or applied.
4. COMMIT is applied as **one** ``TXN`` entry of the normal replication
   sequence (so STALENESS, VERIFY, snapshots and catch-up see one write); then
   COMMIT/ABORT is sent to every participant.
"""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Any

from miniredis.ledger import LedgerWriteError
from miniredis.txn.participant import Participant
from miniredis.txn.rpc import TxnPeers
from miniredis.txn.types import (
    ABORTED,
    COMMITTED,
    PREPARING,
    CoordinatorStopped,
    Ops,
    Txn,
    TxnUncertain,
)


class Coordinator:
    def __init__(
        self,
        node_id: str,
        store: Any,
        participant: Participant,
        peers: TxnPeers,
        leader_epoch: Callable[[], int],
        is_primary: Callable[[], bool],
        members: Callable[[], dict[str, Any]],
    ) -> None:
        self.node_id = node_id
        self._store = store
        self._participant = participant
        self._peers = peers
        self._leader_epoch = leader_epoch
        self._is_primary = is_primary
        self._members = members
        self._seq = 0
        self.active: set[str] = set()  # txids this coordinator is still deciding
        self.apply_commit: Callable[[Txn], Awaitable[list[int]]] | None = None
        self.halted = False
        self.metrics: dict[str, Any] = {"commits": 0, "aborts": Counter()}
        # Tests: awaited at "local_prepared", "votes_collected", "decided".
        self.test_hook: Callable[[str, Txn], Awaitable[None]] | None = None

    async def _hook(self, stage: str, txn: Txn) -> None:
        if self.test_hook is not None:
            await self.test_hook(stage, txn)
        if self.halted:
            raise CoordinatorStopped(stage)

    def abort_count(self, category: str) -> None:
        self.metrics["aborts"][category] += 1

    async def execute(self, ops: Ops, watch: dict[bytes, Any]) -> dict[str, Any]:
        """Run 2PC for *ops*. Returns {txid, decision, reason, results}."""
        epoch = self._leader_epoch()
        self._seq += 1
        txid = f"{epoch}-{self._seq}"
        participants = sorted(self._members())
        if self.node_id not in participants:
            participants.append(self.node_id)
        txn = Txn(txid, self.node_id, epoch, list(ops), participants, state=PREPARING)
        self.active.add(txid)
        try:
            return await self._execute(txn, watch)
        except CoordinatorStopped:
            return {"txid": txid, "decision": "UNKNOWN", "reason": "coordinator stopped", "results": None}
        finally:
            self.active.discard(txid)

    async def _execute(self, txn: Txn, watch: dict[bytes, Any]) -> dict[str, Any]:
        participant = self._participant

        def outcome(results: list[int] | None = None) -> dict[str, Any]:
            return {
                "txid": txn.txid,
                "decision": "COMMIT" if txn.state == COMMITTED else "ABORT",
                "reason": txn.reason,
                "results": results,
            }

        changed = [k for k, version in watch.items() if self._store.version(k) != version]
        if changed:
            txn.state, txn.reason = ABORTED, f"watched key '{changed[0].decode(errors='replace')}' changed"
            txn.decided_ms = int(time.time() * 1000)
            participant.remember(txn)
            self.abort_count("watch")
            return outcome()

        yes, reason = await participant.handle_prepare(
            txn.txid, self.node_id, txn.epoch, txn.ops, txn.participants
        )
        if not yes:
            txn.state, txn.reason, txn.votes = (
                ABORTED,
                f"{self.node_id} voted NO: {reason}",
                {self.node_id: f"NO: {reason}"},
            )
            txn.decided_ms = int(time.time() * 1000)
            if txn.txid not in participant.txns:
                participant.remember(txn)
            self.abort_count("participant_no")
            return outcome()
        txn = participant.txns[txn.txid]
        txn.votes[self.node_id] = "YES"
        await self._hook("local_prepared", txn)

        deadline = time.monotonic() + self._peers.timeout_ms / 1000.0
        others = [p for p in txn.participants if p != self.node_id]
        replies = await asyncio.gather(*(self._peers.remote_prepare(p, txn, deadline) for p in others))
        failure: tuple[str, str] | None = None
        for node_id, vote_yes, vote_reason, category in replies:
            txn.votes[node_id] = "YES" if vote_yes else f"NO: {vote_reason}"
            if not vote_yes and failure is None:
                failure = (
                    f"{node_id} voted NO: {vote_reason}" if category == "participant_no" else vote_reason,
                    category,
                )
        await self._hook("votes_collected", txn)

        # Decide, with no await between the checks and the durable record.
        if failure is None and txn.fenced:
            failure = ("a newer primary took over the transaction", "leadership_lost")
        if failure is None and (not self._is_primary() or self._leader_epoch() != txn.epoch):
            failure = ("coordinator lost leadership before deciding", "leadership_lost")
        decision = "COMMIT" if failure is None else "ABORT"
        reason = "" if failure is None else failure[0]
        try:
            record = participant.log(decision, txn, reason)
        except LedgerWriteError as exc:
            decision, reason, record = "ABORT", f"decision not persisted: {exc}", None
            failure = (reason, "ledger")
        participant.finish(txn, COMMITTED if decision == "COMMIT" else ABORTED, reason)
        await participant.durable(record)
        await self._hook("decided", txn)

        results = None
        if decision == "COMMIT":
            assert self.apply_commit is not None
            try:
                results = await self.apply_commit(txn)
            except TxnUncertain as exc:
                asyncio.ensure_future(self._peers.broadcast_decision(txn, "COMMIT", ""))
                raise TxnUncertain(f"transaction {txn.txid} committed but not applied here: {exc}") from None
            self.metrics["commits"] += 1
        else:
            self.abort_count(failure[1] if failure else "other")
        await self._peers.broadcast_decision(txn, decision, reason)
        return outcome(results)
