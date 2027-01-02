"""The coordinator role of 2PC, run by the primary for each EXEC.

1. txid = ``<election epoch>-<per-epoch counter>``; WATCHed keys are checked
   against the versions recorded at WATCH time (optimistic concurrency).
2. PREPARE on itself (its keys are locked from then on: no later write to them passes
   its checks). Under Raft the WATCH check is then repeated once every entry appended
   before that moment has applied: a write that passed its checks earlier but was still
   in flight comes before the TXN entry in the log, so the transaction must see it
   (P9 M2a; with a log barrier, ``set_log_barrier``). Then PREPARE on every other
   participant (``TxnService.Prepare``).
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

# A NO vote with this prefix: a committed transaction still holds the keys there until
# it is applied (``redirect.not_applied_yet``); the EXEC answers TRYAGAIN.
_TRYAGAIN = "TRYAGAIN "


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
        # Raft (the WATCH barrier): the last entry if this node has not applied it yet, else
        # None; and a wait until a position is applied
        self.log_last: Callable[[], Any] | None = None
        self.wait_applied: Callable[[Any, float], Awaitable[bool]] | None = None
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

    def _watch_changed(self, watch: dict[bytes, Any]) -> str | None:
        changed = [k for k, version in watch.items() if self._store.version(k) != version]
        return f"watched key '{changed[0].decode(errors='replace')}' changed" if changed else None

    async def _abort_local(self, txn: Txn, reason: str, category: str) -> dict[str, Any]:
        """Abort a transaction only this node prepared (no other participant was asked):
        the ABORT record, then its keys are released."""
        participant = self._participant
        try:
            record = participant.log("ABORT", txn, reason)
        except LedgerWriteError as exc:
            record, reason = None, f"{reason}; decision not persisted: {exc}"
        participant.finish(txn, ABORTED, reason)
        await participant.durable(record)
        self.abort_count(category)
        return {"txid": txn.txid, "decision": "ABORT", "reason": txn.reason, "results": None}

    async def _execute(self, txn: Txn, watch: dict[bytes, Any]) -> dict[str, Any]:
        participant = self._participant

        def outcome(results: list[int] | None = None, retry: bool = False) -> dict[str, Any]:
            return {
                "txid": txn.txid,
                "decision": "COMMIT" if txn.state == COMMITTED else "ABORT",
                "reason": txn.reason,
                "results": results,
                "retry": retry,  # aborted only because a committed one is not applied yet
            }

        changed = self._watch_changed(watch)
        if changed is not None:
            txn.state, txn.reason = ABORTED, changed
            txn.decided_ms = int(time.time() * 1000)
            participant.remember(txn)
            self.abort_count("watch")
            return outcome()

        # The log's unapplied end when PREPARE locks the keys (no await between this and the
        # lock); None in async mode, where the leader applies its writes at append.
        appended = self.log_last() if watch and self.log_last is not None else None
        yes, reason = await participant.handle_prepare(
            txn.txid, self.node_id, txn.epoch, txn.ops, txn.participants
        )
        if not yes:
            applying = reason.startswith(_TRYAGAIN)
            txn.state, txn.reason, txn.votes = (
                ABORTED,
                reason.removeprefix(_TRYAGAIN) if applying else f"{self.node_id} voted NO: {reason}",
                {self.node_id: f"NO: {reason}"},
            )
            txn.decided_ms = int(time.time() * 1000)
            if txn.txid not in participant.txns:
                participant.remember(txn)
            self.abort_count("applying" if applying else "participant_no")
            return outcome(retry=applying)
        txn = participant.txns[txn.txid]
        txn.votes[self.node_id] = "YES"
        await self._hook("local_prepared", txn)
        if appended is not None:
            assert self.wait_applied is not None
            if not await self.wait_applied(appended, self._peers.timeout_ms / 1000.0):
                return await self._abort_local(txn, "earlier writes not applied in time", "watch")
            changed = self._watch_changed(watch)
            if changed is not None:
                return await self._abort_local(txn, changed, "watch")

        deadline = time.monotonic() + self._peers.timeout_ms / 1000.0
        others = [p for p in txn.participants if p != self.node_id]
        replies = await asyncio.gather(*(self._peers.remote_prepare(p, txn, deadline) for p in others))
        failure: tuple[str, str] | None = None
        for node_id, vote_yes, vote_reason, category in replies:
            txn.votes[node_id] = "YES" if vote_yes else f"NO: {vote_reason}"
            if not vote_yes and failure is None:
                if category == "participant_no" and vote_reason.startswith(_TRYAGAIN):
                    failure = (vote_reason.removeprefix(_TRYAGAIN), "applying")
                else:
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
        return outcome(results, retry=failure is not None and failure[1] == "applying")
