"""This node's transaction table and its participant role in 2PC.

PREPARE: refuse a stale coordinator epoch and keys locked by another prepared
transaction; otherwise append a durable PREPARE record, lock the keys and vote
YES. Locked keys refuse every read and write, so a prepared-but-undecided value
is never visible. ABORT releases the keys. COMMIT keeps them locked until the
transaction's ``TXN`` replication entry is applied (or a state sync from a
primary that applied it), so the values appear all at once. Until then a PREPARE on
those keys votes NO with a ``TRYAGAIN`` reason (the coordinator answers TRYAGAIN, not
an abort for a conflict): the keys are about to be released.
"""

from __future__ import annotations

import logging
import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from miniredis.ledger import LedgerWriteError, unb64
from miniredis.redirect import not_applied_yet
from miniredis.txn.ops import decode_ops, encode_ops
from miniredis.txn.proto import txn_pb2
from miniredis.txn.types import (
    ABORTED,
    COMMITTED,
    DECIDED,
    LOGGER_NAME,
    MAX_HISTORY,
    PREPARED,
    UNKNOWN,
    Ops,
    Txn,
    ops_to_proto,
)

logger = logging.getLogger(LOGGER_NAME)


class Participant:
    """Known transactions, the 2PC key locks, and the participant handlers."""

    def __init__(self, node_id: str, ledger: Any, fence_epoch: Callable[[], int]) -> None:
        self.node_id = node_id
        self._ledger = ledger
        self._fence_epoch = fence_epoch  # highest leadership epoch this node accepted
        self.txns: OrderedDict[str, Txn] = OrderedDict()
        self.locks: dict[bytes, str] = {}

    # ── local state ──────────────────────────────────────────────────

    def lock_holder(self, key: bytes) -> str | None:
        return self.locks.get(key)

    def undecided_holder(self, key: bytes) -> str | None:
        """The PREPARED (undecided) transaction locking *key*, if any."""
        txid = self.locks.get(key)
        txn = self.txns.get(txid) if txid is not None else None
        return txid if txn is not None and txn.state == PREPARED else None

    def committed_holder(self, key: bytes) -> str | None:
        """The COMMITTED transaction still locking *key*: its TXN entry is not applied here
        yet (it will be; a refusal for it is TRYAGAIN, not a conflict)."""
        txid = self.locks.get(key)
        txn = self.txns.get(txid) if txid is not None else None
        return txid if txn is not None and txn.state == COMMITTED else None

    def get(self, txid: str) -> Txn | None:
        return self.txns.get(txid)

    def states(self) -> dict[str, str]:
        """txid -> COMMITTED/ABORTED/PREPARED on this node (invariant checks)."""
        return {txid: txn.state for txid, txn in self.txns.items()}

    def in_doubt(self) -> list[Txn]:
        return [t for t in self.txns.values() if t.state == PREPARED]

    def remember(self, txn: Txn) -> None:
        self.txns[txn.txid] = txn
        self.txns.move_to_end(txn.txid)
        while len(self.txns) > MAX_HISTORY:
            oldest = next(iter(self.txns.values()))
            if oldest.state not in DECIDED:
                break
            self.txns.popitem(last=False)

    def lock(self, txn: Txn) -> None:
        for key in txn.keys:
            self.locks[key] = txn.txid

    def release(self, txn: Txn) -> None:
        for key in txn.keys:
            if self.locks.get(key) == txn.txid:
                del self.locks[key]

    def finish(self, txn: Txn, state: str, reason: str = "") -> None:
        if txn.state in DECIDED and txn.state != state:
            logger.error(
                "INVARIANT VIOLATION: txn %s %s on %s, now %s", txn.txid, txn.state, self.node_id, state
            )
        txn.state = state
        txn.in_doubt = False
        txn.reason = reason or txn.reason
        txn.decided_ms = txn.decided_ms or int(time.time() * 1000)
        if state == ABORTED or txn.applied:
            self.release(txn)

    def log(self, phase: str, txn: Txn, reason: str = "") -> Any:
        if self._ledger is None:
            return None
        return self._ledger.append_txn(
            phase=phase,
            txid=txn.txid,
            coordinator=txn.coordinator,
            txepoch=txn.epoch,
            participants=txn.participants,
            ops=encode_ops(txn.ops) if phase == "PREPARE" else b"",
            reason=reason,
        )

    async def durable(self, record: Any) -> None:
        if record is not None and self._ledger is not None:
            await self._ledger.wait_durable(record)

    # ── ledger replay and state sync ─────────────────────────────────

    def restore(self, records: list[Any]) -> None:
        """Rebuild prepared/decided transactions from the ledger (after replay)."""
        for record in records:
            p = record.payload
            if p["kind"] == "txn":
                txid = p["txid"]
                if p["phase"] == "PREPARE":
                    txn = Txn(
                        txid,
                        p["coordinator"],
                        p["txepoch"],
                        decode_ops(unb64(p["ops"])),
                        list(p["participants"]),
                    )
                    self.remember(txn)
                    self.lock(txn)
                elif p["phase"] == "APPLIED":
                    self.on_applied(txid, [])
                else:
                    txn = self.txns.get(txid) or Txn(
                        txid, p["coordinator"], p["txepoch"], [], list(p["participants"])
                    )
                    self.remember(txn)
                    self.finish(txn, COMMITTED if p["phase"] == "COMMIT" else ABORTED, p["reason"])
            elif p["kind"] == "op" and p["op"] == "TXN":
                self.on_applied(unb64(p["key"]).decode(), decode_ops(unb64(p["value"])))
        prepared = [t.txid for t in self.txns.values() if t.state == PREPARED]
        if prepared:
            logger.warning(
                "Node %s restored %d in-doubt transaction(s), keys stay locked: %s",
                self.node_id,
                len(prepared),
                prepared,
            )

    def on_applied(self, txid: str, ops: Ops) -> None:
        """The transaction's TXN entry was applied here (replication, replay or commit)."""
        txn = self.txns.get(txid)
        if txn is None:
            txn = Txn(txid, "", 0, list(ops), [])
            self.remember(txn)
        if not txn.ops:
            txn.ops = list(ops)
        txn.applied = True
        self.finish(txn, COMMITTED)

    def snapshot_states(self) -> list[tuple[str, str, bool]]:
        """(txid, state, applied) for every known transaction — sent with a snapshot."""
        return [
            (t.txid, t.state, t.applied)
            for t in self.txns.values()
            if t.state in (PREPARED, COMMITTED, ABORTED)
        ]

    def merge_snapshot_states(self, states: list[tuple[str, str, bool]]) -> list[str]:
        """After installing a snapshot: merge, never replace. Local PREPARE records,
        locks and tombstones stay. A transaction the source had *applied* is part of
        the installed state, so it is committed and applied here too and its keys are
        released (its TXN entry will not be re-sent: the sequence is past it).
        Synchronous: call it in the same step as the install. Returns released txids."""
        released = []
        for txid, state, applied in states:
            local = self.txns.get(txid)
            if state != COMMITTED or not applied or local is None or local.applied:
                continue
            if local.state == ABORTED:
                logger.error("INVARIANT VIOLATION: txn %s ABORTED here but applied in a snapshot", txid)
                continue
            try:
                self.log("APPLIED", local, "committed state installed by snapshot")
            except LedgerWriteError as exc:
                logger.error("Could not record snapshot-applied txn %s: %s", txid, exc)
                continue
            self.on_applied(txid, local.ops)
            released.append(txid)
        if released:
            logger.info("Snapshot install released committed transaction(s) %s on %s", released, self.node_id)
        return released

    # ── participant handlers (TxnService) ────────────────────────────

    def _prepare_sync(
        self, txid: str, coordinator: str, epoch: int, ops: Ops, participants: list[str]
    ) -> tuple[bool, str, Any]:
        existing = self.txns.get(txid)
        if existing is not None:
            if existing.state == PREPARED:
                return True, "", None  # duplicate PREPARE
            return False, f"transaction already {existing.state}", None
        fence = self._fence_epoch()
        if epoch < fence:
            return False, f"stale coordinator epoch {epoch} < {fence}", None
        for _, key, _ in ops:
            holder = self.locks.get(key)
            if holder is not None and holder != txid:
                if self.committed_holder(key) is not None:
                    return False, not_applied_yet(key, holder, self.node_id), None
                return False, f"key '{key.decode(errors='replace')}' is locked by transaction {holder}", None
        txn = Txn(txid, coordinator, epoch, list(ops), list(participants))
        try:
            record = self.log("PREPARE", txn)  # durable PREPARE before voting YES
        except LedgerWriteError as exc:
            return False, f"PREPARE not persisted: {exc}", None
        self.remember(txn)
        self.lock(txn)
        return True, "", record

    async def handle_prepare(
        self, txid: str, coordinator: str, epoch: int, ops: Ops, participants: list[str]
    ) -> tuple[bool, str]:
        yes, reason, record = self._prepare_sync(txid, coordinator, epoch, ops, participants)
        if record is not None:
            try:
                await self.durable(record)
            except LedgerWriteError as exc:
                return False, f"PREPARE not durable: {exc}"
        return yes, reason

    async def handle_decide(
        self, txid: str, decision: str, epoch: int, reason: str, sender: str
    ) -> tuple[bool, str]:
        fence = self._fence_epoch()
        if epoch < fence:
            return False, f"stale epoch {epoch} < {fence}"
        target = COMMITTED if decision == "COMMIT" else ABORTED
        txn = self.txns.get(txid)
        if txn is None:
            txn = Txn(txid, sender, epoch, [], [])
            self.remember(txn)
        if txn.state in DECIDED:
            if txn.state != target:
                logger.error(
                    "Refusing %s for txn %s already %s on %s", decision, txid, txn.state, self.node_id
                )
                return False, txn.state
            return True, txn.state
        try:
            record = self.log(decision, txn, reason)
        except LedgerWriteError as exc:
            return False, f"decision not persisted: {exc}"
        self.finish(txn, target, reason)
        await self.durable(record)
        return True, target

    def handle_query(self, txid: str, epoch: int, resolve: bool) -> txn_pb2.TxnInfo:
        txn = self.txns.get(txid)
        if txn is None:
            if resolve:
                # Never prepared here: make sure it never will be.
                self.remember(
                    Txn(
                        txid,
                        "",
                        epoch,
                        [],
                        [],
                        state=ABORTED,
                        reason="not prepared here; aborted by recovery",
                    )
                )
            return txn_pb2.TxnInfo(txid=txid, state=UNKNOWN, node_id=self.node_id)
        if resolve and txn.state == PREPARED and epoch > txn.epoch:
            txn.fenced = True  # its coordinator (if this node) may no longer decide COMMIT
        return txn_pb2.TxnInfo(
            txid=txid,
            state=txn.state,
            coordinator_id=txn.coordinator,
            epoch=txn.epoch,
            ops=ops_to_proto(txn.ops),
            participants=txn.participants,
            reason=txn.reason,
            node_id=self.node_id,
            applied=txn.applied,
        )
