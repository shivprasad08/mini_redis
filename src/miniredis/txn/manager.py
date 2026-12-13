"""
Atomic multi-key transactions with two-phase commit (2PC).

The primary is the coordinator; the participants are every member of the
committed configuration (voters and learners), the coordinator included.

Coordinator (``execute``)
─────────────────────────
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

Participant
───────────
PREPARE: refuse a stale coordinator epoch and keys locked by another prepared
transaction; otherwise append a durable PREPARE record, lock the keys and vote
YES. Locked keys refuse every read and write, so a prepared-but-undecided value
is never visible. ABORT releases the keys. COMMIT keeps them locked until the
transaction's ``TXN`` replication entry is applied (or a state sync from a
primary that applied it), so the values appear all at once.

Cooperative termination (``resolve_once``, on the primary)
──────────────────────────────────────────────────────────
For every undecided transaction it can find (its own table plus every
participant's ``ListInDoubt``), the primary asks the coordinator and every
participant (``Query(resolve=True)``) and decides. A COMMIT decision can only
exist after the coordinator recorded it, and the coordinator is a participant:

* some participant COMMITTED                    → COMMIT everywhere;
* coordinator reachable and not COMMITTED      → it is fenced (it can no longer
  decide COMMIT) and the transaction is ABORTED everywhere — even if another
  participant is unreachable;
* coordinator unreachable, some participant ABORTED or never PREPARED → ABORT;
* coordinator unreachable, every reachable participant PREPARED → IN_DOUBT:
  keys stay locked (2PC's blocking problem) until the coordinator answers.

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
import logging
import time
from collections import Counter, OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import grpc

from miniredis.ledger import LedgerWriteError, unb64
from miniredis.logical_clock import LamportClock
from miniredis.peer_channel import open_peer_channel
from miniredis.txn.ops import decode_ops, encode_ops
from miniredis.txn.proto import txn_pb2, txn_pb2_grpc

logger = logging.getLogger(__name__)

PREPARING, PREPARED, COMMITTED, ABORTED, UNKNOWN, IN_DOUBT = (
    "PREPARING",
    "PREPARED",
    "COMMITTED",
    "ABORTED",
    "UNKNOWN",
    "IN_DOUBT",
)
DECIDED = (COMMITTED, ABORTED)
RESOLVE_INTERVAL_SECONDS = 0.3  # while undecided transactions are known
RESOLVE_IDLE_SECONDS = 3.0  # otherwise: poll the participants' in-doubt lists rarely
MAX_HISTORY = 500

Ops = list[tuple[str, bytes, bytes]]


class TxnUncertain(Exception):
    """COMMIT was decided durably but could not be applied by this node."""


class _CoordinatorStopped(Exception):
    pass


@dataclass
class Txn:
    txid: str
    coordinator: str
    epoch: int
    ops: Ops
    participants: list[str]
    state: str = PREPARED
    reason: str = ""
    votes: dict[str, str] = field(default_factory=dict)
    fenced: bool = False  # a newer primary asked: this coordinator may no longer COMMIT
    applied: bool = False  # the TXN entry is applied to this node's store
    in_doubt: bool = False  # recovery found it blocked on an unreachable participant
    started_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    decided_ms: int | None = None

    @property
    def keys(self) -> set[bytes]:
        return {key for _, key, _ in self.ops}

    @property
    def display_state(self) -> str:
        if self.state == PREPARED and self.in_doubt:
            return IN_DOUBT
        return self.state

    def summary(self) -> dict[str, Any]:
        return {
            "txid": self.txid,
            "state": self.display_state,
            "coordinator": self.coordinator,
            "epoch": self.epoch,
            "ops": [{"op": op, "key": key.decode(errors="replace")} for op, key, _ in self.ops],
            "participants": self.participants,
            "votes": dict(self.votes),
            "reason": self.reason,
            "applied": self.applied,
            "started_ms": self.started_ms,
            "decided_ms": self.decided_ms,
        }


def _ops_to_proto(ops: Ops) -> list[txn_pb2.TxnOp]:
    return [txn_pb2.TxnOp(op=op, key=key, value=value) for op, key, value in ops]


def _ops_from_proto(ops) -> Ops:
    return [(o.op, bytes(o.key), bytes(o.value)) for o in ops]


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
        self._store = store
        self._ledger = ledger
        self._fence_epoch = epoch_provider  # highest leadership epoch this node accepted
        self._leader_epoch = leader_epoch  # this node's election epoch
        self._is_primary = is_primary
        self._members = members
        self._lamport = lamport_clock or LamportClock()
        self._rpc_filter = rpc_filter
        self.timeout_ms = timeout_ms
        self._txns: OrderedDict[str, Txn] = OrderedDict()
        self._locks: dict[bytes, str] = {}
        self._active: set[str] = set()
        self._seq = 0
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._apply_commit: Callable[[Txn], Awaitable[list[int]]] | None = None
        self._resolver: asyncio.Task[None] | None = None
        self._busy = False  # undecided transactions were seen in the last recovery round
        self._last_full_poll = 0.0
        self._polled_epoch: int | None = None
        self._stopped = False
        self.stopped = asyncio.Event()
        self.metrics: dict[str, Any] = {"commits": 0, "aborts": Counter()}
        # Tests: awaited at "local_prepared", "votes_collected", "decided".
        self.test_hook: Callable[[str, Txn], Awaitable[None]] | None = None

    def set_committer(self, apply_commit: Callable[[Txn], Awaitable[list[int]]]) -> None:
        """Dispatcher hook that applies a COMMIT as one TXN replication entry."""
        self._apply_commit = apply_commit

    # ── local state ──────────────────────────────────────────────────

    def lock_holder(self, key: bytes) -> str | None:
        return self._locks.get(key)

    def undecided_holder(self, key: bytes) -> str | None:
        """The PREPARED (undecided) transaction locking *key*, if any."""
        txid = self._locks.get(key)
        txn = self._txns.get(txid) if txid is not None else None
        return txid if txn is not None and txn.state == PREPARED else None

    def get(self, txid: str) -> Txn | None:
        return self._txns.get(txid)

    def states(self) -> dict[str, str]:
        """txid -> COMMITTED/ABORTED/PREPARED on this node (invariant checks)."""
        return {txid: txn.state for txid, txn in self._txns.items()}

    def _remember(self, txn: Txn) -> None:
        self._txns[txn.txid] = txn
        self._txns.move_to_end(txn.txid)
        while len(self._txns) > MAX_HISTORY:
            oldest = next(iter(self._txns.values()))
            if oldest.state not in DECIDED:
                break
            self._txns.popitem(last=False)

    def _lock(self, txn: Txn) -> None:
        for key in txn.keys:
            self._locks[key] = txn.txid

    def _release(self, txn: Txn) -> None:
        for key in txn.keys:
            if self._locks.get(key) == txn.txid:
                del self._locks[key]

    def _finish(self, txn: Txn, state: str, reason: str = "") -> None:
        if txn.state in DECIDED and txn.state != state:
            logger.error(
                "INVARIANT VIOLATION: txn %s %s on %s, now %s", txn.txid, txn.state, self.node_id, state
            )
        txn.state = state
        txn.in_doubt = False
        txn.reason = reason or txn.reason
        txn.decided_ms = txn.decided_ms or int(time.time() * 1000)
        if state == ABORTED or txn.applied:
            self._release(txn)

    def _log(self, phase: str, txn: Txn, reason: str = "") -> Any:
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

    async def _durable(self, record: Any) -> None:
        if record is not None and self._ledger is not None:
            await self._ledger.wait_durable(record)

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
                    self._remember(txn)
                    self._lock(txn)
                elif p["phase"] == "APPLIED":
                    self.on_applied(txid, [])
                else:
                    txn = self._txns.get(txid) or Txn(
                        txid, p["coordinator"], p["txepoch"], [], list(p["participants"])
                    )
                    self._remember(txn)
                    self._finish(txn, COMMITTED if p["phase"] == "COMMIT" else ABORTED, p["reason"])
            elif p["kind"] == "op" and p["op"] == "TXN":
                self.on_applied(unb64(p["key"]).decode(), decode_ops(unb64(p["value"])))
        prepared = [t.txid for t in self._txns.values() if t.state == PREPARED]
        if prepared:
            logger.warning(
                "Node %s restored %d in-doubt transaction(s), keys stay locked: %s",
                self.node_id,
                len(prepared),
                prepared,
            )

    def on_applied(self, txid: str, ops: Ops) -> None:
        """The transaction's TXN entry was applied here (replication, replay or commit)."""
        txn = self._txns.get(txid)
        if txn is None:
            txn = Txn(txid, "", 0, list(ops), [])
            self._remember(txn)
        if not txn.ops:
            txn.ops = list(ops)
        txn.applied = True
        self._finish(txn, COMMITTED)

    def snapshot_states(self) -> list[tuple[str, str, bool]]:
        """(txid, state, applied) for every known transaction — sent with a snapshot."""
        return [
            (t.txid, t.state, t.applied)
            for t in self._txns.values()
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
            local = self._txns.get(txid)
            if state != COMMITTED or not applied or local is None or local.applied:
                continue
            if local.state == ABORTED:
                logger.error("INVARIANT VIOLATION: txn %s ABORTED here but applied in a snapshot", txid)
                continue
            try:
                self._log("APPLIED", local, "committed state installed by snapshot")
            except LedgerWriteError as exc:
                logger.error("Could not record snapshot-applied txn %s: %s", txid, exc)
                continue
            self.on_applied(txid, local.ops)
            released.append(txid)
        if released:
            logger.info("Snapshot install released committed transaction(s) %s on %s", released, self.node_id)
        return released

    async def on_synced(self, primary_address: str) -> None:
        """After installing a primary's snapshot: committed transactions that primary
        had applied are part of the installed state, so their keys can be released."""
        for txn in [t for t in self._txns.values() if t.state == COMMITTED and not t.applied]:
            info = await self._query(primary_address, txn.txid, resolve=False)
            if info is not None and info.state == COMMITTED and info.applied:
                txn.applied = True
                self._release(txn)

    # ── participant ──────────────────────────────────────────────────

    def _prepare_sync(
        self, txid: str, coordinator: str, epoch: int, ops: Ops, participants: list[str]
    ) -> tuple[bool, str, Any]:
        existing = self._txns.get(txid)
        if existing is not None:
            if existing.state == PREPARED:
                return True, "", None  # duplicate PREPARE
            return False, f"transaction already {existing.state}", None
        fence = self._fence_epoch()
        if epoch < fence:
            return False, f"stale coordinator epoch {epoch} < {fence}", None
        for _, key, _ in ops:
            holder = self._locks.get(key)
            if holder is not None and holder != txid:
                return False, f"key '{key.decode(errors='replace')}' is locked by transaction {holder}", None
        txn = Txn(txid, coordinator, epoch, list(ops), list(participants))
        try:
            record = self._log("PREPARE", txn)  # durable PREPARE before voting YES
        except LedgerWriteError as exc:
            return False, f"PREPARE not persisted: {exc}", None
        self._remember(txn)
        self._lock(txn)
        return True, "", record

    async def handle_prepare(
        self, txid: str, coordinator: str, epoch: int, ops: Ops, participants: list[str]
    ) -> tuple[bool, str]:
        yes, reason, record = self._prepare_sync(txid, coordinator, epoch, ops, participants)
        if record is not None:
            try:
                await self._durable(record)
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
        txn = self._txns.get(txid)
        if txn is None:
            txn = Txn(txid, sender, epoch, [], [])
            self._remember(txn)
        if txn.state in DECIDED:
            if txn.state != target:
                logger.error(
                    "Refusing %s for txn %s already %s on %s", decision, txid, txn.state, self.node_id
                )
                return False, txn.state
            return True, txn.state
        try:
            record = self._log(decision, txn, reason)
        except LedgerWriteError as exc:
            return False, f"decision not persisted: {exc}"
        self._finish(txn, target, reason)
        await self._durable(record)
        return True, target

    def handle_query(self, txid: str, epoch: int, resolve: bool) -> txn_pb2.TxnInfo:
        txn = self._txns.get(txid)
        if txn is None:
            if resolve:
                # Never prepared here: make sure it never will be.
                self._remember(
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
            ops=_ops_to_proto(txn.ops),
            participants=txn.participants,
            reason=txn.reason,
            node_id=self.node_id,
            applied=txn.applied,
        )

    def in_doubt(self) -> list[Txn]:
        return [t for t in self._txns.values() if t.state == PREPARED]

    # ── RPC plumbing ─────────────────────────────────────────────────

    def _stub(self, address: str) -> txn_pb2_grpc.TxnServiceStub:
        if address not in self._channels:
            self._channels[address] = open_peer_channel(address)
        return txn_pb2_grpc.TxnServiceStub(self._channels[address])

    def _allowed(self, method: str, address: str) -> bool:
        return self._rpc_filter is None or self._rpc_filter(method, address)

    def _address(self, node_id: str) -> str | None:
        member = self._members().get(node_id)
        return member.grpc_address if member is not None else None

    async def _query(self, address: str | None, txid: str, resolve: bool) -> txn_pb2.TxnInfo | None:
        if address is None or not self._allowed("Query", address):
            return None
        try:
            return await asyncio.wait_for(
                self._stub(address).Query(
                    txn_pb2.QueryRequest(
                        txid=txid,
                        epoch=self._leader_epoch(),
                        requester_id=self.node_id,
                        resolve=resolve,
                        lamport_timestamp=await self._lamport.tick(),
                    )
                ),
                timeout=self.timeout_ms / 1000.0,
            )
        except (TimeoutError, grpc.aio.AioRpcError, OSError, ConnectionError):
            return None

    async def _send_decide(self, node_id: str, txid: str, decision: str, reason: str) -> bool:
        address = self._address(node_id)
        if address is None or not self._allowed("Decide", address):
            return False
        try:
            ack = await asyncio.wait_for(
                self._stub(address).Decide(
                    txn_pb2.DecideRequest(
                        txid=txid,
                        decision=decision,
                        epoch=self._leader_epoch(),
                        reason=reason,
                        sender_id=self.node_id,
                        lamport_timestamp=await self._lamport.tick(),
                    )
                ),
                timeout=self.timeout_ms / 1000.0,
            )
            return ack.ok
        except (TimeoutError, grpc.aio.AioRpcError, OSError, ConnectionError):
            return False

    async def _broadcast_decision(self, txn: Txn, decision: str, reason: str) -> None:
        others = [p for p in txn.participants if p != self.node_id]
        await asyncio.gather(*(self._send_decide(p, txn.txid, decision, reason) for p in others))

    async def _remote_prepare(self, node_id: str, txn: Txn, deadline: float) -> tuple[str, bool, str, str]:
        address = self._address(node_id)
        if address is None or not self._allowed("Prepare", address):
            return node_id, False, f"{node_id} unreachable", "unreachable"
        while True:
            try:
                vote = await asyncio.wait_for(
                    self._stub(address).Prepare(
                        txn_pb2.PrepareRequest(
                            txid=txn.txid,
                            coordinator_id=self.node_id,
                            epoch=txn.epoch,
                            ops=_ops_to_proto(txn.ops),
                            participants=txn.participants,
                            lamport_timestamp=await self._lamport.tick(),
                        )
                    ),
                    timeout=max(0.01, deadline - time.monotonic()),
                )
            except TimeoutError:
                return node_id, False, f"no vote from {node_id} within {self.timeout_ms} ms", "timeout"
            except (grpc.aio.AioRpcError, OSError, ConnectionError) as exc:
                # A peer that just restarted may still sit in this channel's reconnect
                # backoff (<= 1 s): keep trying until the vote deadline, then abort.
                unavailable = (
                    isinstance(exc, grpc.aio.AioRpcError) and exc.code() == grpc.StatusCode.UNAVAILABLE
                )
                if unavailable and deadline - time.monotonic() > 0.2:
                    await asyncio.sleep(0.1)
                    continue
                return node_id, False, f"{node_id} unreachable", "unreachable"
            return node_id, vote.yes, vote.reason, "" if vote.yes else "participant_no"

    # ── coordinator ──────────────────────────────────────────────────

    async def _hook(self, stage: str, txn: Txn) -> None:
        if self.test_hook is not None:
            await self.test_hook(stage, txn)
        if self._stopped:
            raise _CoordinatorStopped(stage)

    def _abort_count(self, category: str) -> None:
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
        self._active.add(txid)
        try:
            return await self._execute(txn, watch)
        except _CoordinatorStopped:
            return {"txid": txid, "decision": "UNKNOWN", "reason": "coordinator stopped", "results": None}
        finally:
            self._active.discard(txid)

    async def _execute(self, txn: Txn, watch: dict[bytes, Any]) -> dict[str, Any]:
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
            self._remember(txn)
            self._abort_count("watch")
            return outcome()

        yes, reason = await self.handle_prepare(txn.txid, self.node_id, txn.epoch, txn.ops, txn.participants)
        if not yes:
            txn.state, txn.reason, txn.votes = (
                ABORTED,
                f"{self.node_id} voted NO: {reason}",
                {self.node_id: f"NO: {reason}"},
            )
            txn.decided_ms = int(time.time() * 1000)
            if txn.txid not in self._txns:
                self._remember(txn)
            self._abort_count("participant_no")
            return outcome()
        txn = self._txns[txn.txid]
        txn.votes[self.node_id] = "YES"
        await self._hook("local_prepared", txn)

        deadline = time.monotonic() + self.timeout_ms / 1000.0
        others = [p for p in txn.participants if p != self.node_id]
        replies = await asyncio.gather(*(self._remote_prepare(p, txn, deadline) for p in others))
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
            record = self._log(decision, txn, reason)
        except LedgerWriteError as exc:
            decision, reason, record = "ABORT", f"decision not persisted: {exc}", None
            failure = (reason, "ledger")
        self._finish(txn, COMMITTED if decision == "COMMIT" else ABORTED, reason)
        await self._durable(record)
        await self._hook("decided", txn)

        results = None
        if decision == "COMMIT":
            assert self._apply_commit is not None
            try:
                results = await self._apply_commit(txn)
            except TxnUncertain as exc:
                asyncio.ensure_future(self._broadcast_decision(txn, "COMMIT", ""))
                raise TxnUncertain(f"transaction {txn.txid} committed but not applied here: {exc}") from None
            self.metrics["commits"] += 1
        else:
            self._abort_count(failure[1] if failure else "other")
        await self._broadcast_decision(txn, decision, reason)
        return outcome(results)

    # ── cooperative termination (new primary) ────────────────────────

    async def resolve_once(self, poll_peers: bool = True) -> None:
        if not self._is_primary():
            self._busy = False
            return
        candidates: dict[str, tuple[str, list[str], Ops]] = {}
        for txn in list(self._txns.values()):
            if txn.txid in self._active:
                continue
            if txn.state == PREPARED or (txn.state == COMMITTED and not txn.applied and txn.ops):
                candidates[txn.txid] = (txn.coordinator, txn.participants, txn.ops)
        if poll_peers:
            members = self._members()
            lists = await asyncio.gather(
                *(self._list_in_doubt(m.grpc_address) for nid, m in members.items() if nid != self.node_id)
            )
            for txns in lists:
                for info in txns:
                    if info.txid not in candidates and info.txid not in self._active:
                        candidates[info.txid] = (
                            info.coordinator_id,
                            list(info.participants),
                            _ops_from_proto(info.ops),
                        )
            self._last_full_poll = time.monotonic()
            self._polled_epoch = self._leader_epoch()
        self._busy = bool(candidates)
        for txid, (coordinator, participants, ops) in candidates.items():
            if self._stopped or not self._is_primary():
                return
            await self._resolve(txid, coordinator, participants, ops)

    async def _list_in_doubt(self, address: str) -> list[txn_pb2.TxnInfo]:
        if not self._allowed("ListInDoubt", address):
            return []
        try:
            reply = await asyncio.wait_for(
                self._stub(address).ListInDoubt(
                    txn_pb2.ListRequest(
                        requester_id=self.node_id,
                        lamport_timestamp=await self._lamport.tick(),
                    )
                ),
                timeout=self.timeout_ms / 1000.0,
            )
            return list(reply.txns)
        except (TimeoutError, grpc.aio.AioRpcError, OSError, ConnectionError):
            return []

    async def _resolve(self, txid: str, coordinator: str, participants: list[str], ops: Ops) -> None:
        epoch = self._leader_epoch()
        # Only the transaction's own participants count: a primary that joined
        # after PREPARE never prepared it, which says nothing about the outcome.
        everyone = sorted(set(participants))
        if not everyone:
            return
        states: dict[str, str | None] = {}
        # The coordinator first: a resolving query fences it before anything is decided.
        for node_id in sorted(everyone, key=lambda n: n != coordinator):
            if node_id == self.node_id:
                states[node_id] = self.handle_query(txid, epoch, resolve=True).state
            else:
                info = await self._query(self._address(node_id), txid, resolve=True)
                states[node_id] = info.state if info is not None else None
        local = self._txns.get(txid)
        coordinator_state = states.get(coordinator) if coordinator in states else None
        if any(s == COMMITTED for s in states.values()):
            decision, reason = "COMMIT", "recovered: a participant had committed"
        elif coordinator_state is not None:
            # Only the coordinator can have decided COMMIT; it answered without it and
            # is now fenced, so the transaction can never commit.
            decision, reason = "ABORT", f"recovered: coordinator {coordinator} had not decided COMMIT"
        elif any(s in (ABORTED, UNKNOWN) for s in states.values()):
            decision, reason = "ABORT", "recovered: a participant had aborted or never prepared"
        else:
            if local is not None and local.state == PREPARED and not local.in_doubt:
                local.in_doubt = True
                local.reason = f"in doubt: coordinator {coordinator or '?'} unreachable and every reachable participant prepared"
                logger.warning("Txn %s is IN_DOUBT (coordinator %s unreachable)", txid, coordinator)
            return
        logger.info("Txn %s resolved by %s: %s (%s) states=%s", txid, self.node_id, decision, reason, states)
        if local is None:
            local = Txn(txid, "", epoch, list(ops), everyone)
            self._remember(local)
        if decision == "COMMIT":
            if local.state == PREPARED or (local.state == COMMITTED and not local.applied):
                if not local.ops:
                    local.ops = list(ops)
                if local.state == PREPARED:
                    record = self._log("COMMIT", local, reason)
                    self._finish(local, COMMITTED, reason)
                    await self._durable(record)
                assert self._apply_commit is not None
                try:
                    await self._apply_commit(local)
                except TxnUncertain:
                    return
                self.metrics["commits"] += 1
        else:
            if local.state == PREPARED:
                record = self._log("ABORT", local, reason)
                self._finish(local, ABORTED, reason)
                await self._durable(record)
            self._abort_count("recovery")
        local.participants = local.participants or everyone
        await asyncio.gather(
            *(self._send_decide(n, txid, decision, reason) for n in everyone if n != self.node_id)
        )

    async def _resolve_loop(self) -> None:
        while not self._stopped:
            try:
                # Idle unless there is work: poll the participants' in-doubt lists
                # right after becoming primary, often while undecided transactions
                # are known, and otherwise only every RESOLVE_IDLE_SECONDS.
                poll = (
                    self._busy
                    or self._polled_epoch != self._leader_epoch()
                    or time.monotonic() - self._last_full_poll >= RESOLVE_IDLE_SECONDS
                )
                await self.resolve_once(poll_peers=poll)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("transaction recovery round failed on %s", self.node_id)
            await asyncio.sleep(RESOLVE_INTERVAL_SECONDS)

    # ── status / lifecycle ───────────────────────────────────────────

    def report(self) -> dict[str, Any]:
        prepared = self.in_doubt()
        return {
            "node_id": self.node_id,
            "metrics": {
                "commits": self.metrics["commits"],
                "aborts": dict(self.metrics["aborts"]),
                "aborts_total": sum(self.metrics["aborts"].values()),
                "prepared": len(prepared),
                "in_doubt": sum(1 for t in prepared if t.in_doubt or t.txid not in self._active),
            },
            "locked_keys": {k.decode(errors="replace"): v for k, v in self._locks.items()},
            "recent": [self._summary(t) for t in reversed(list(self._txns.values())[-50:])],
        }

    def _summary(self, txn: Txn) -> dict[str, Any]:
        body = txn.summary()
        if txn.txid in self._active and txn.state in (PREPARED, PREPARING):
            body["state"] = PREPARING  # coordinator still collecting votes
        return body

    async def status(self, txid: str) -> dict[str, Any]:
        """TXSTATUS <txid>: this node's record plus every member's state."""
        local = self._txns.get(txid)
        nodes: dict[str, str] = {}
        info_any: txn_pb2.TxnInfo | None = None
        for node_id, member in sorted(self._members().items()):
            if node_id == self.node_id:
                nodes[node_id] = local.display_state if local is not None else UNKNOWN
                continue
            info = await self._query(member.grpc_address, txid, resolve=False)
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
        if self._resolver is None:
            self._resolver = asyncio.create_task(self._resolve_loop())

    async def stop(self) -> None:
        self._stopped = True
        self.stopped.set()
        if self._resolver is not None:
            from miniredis.membership.gossip import cancel_and_wait

            await cancel_and_wait(self._resolver)
            self._resolver = None
        channels, self._channels = list(self._channels.values()), {}
        await asyncio.gather(*(c.close(grace=None) for c in channels), return_exceptions=True)


class TxnServicer(txn_pb2_grpc.TxnServiceServicer):
    def __init__(self, manager: TxnManager, lamport_clock: LamportClock) -> None:
        self._manager = manager
        self._lamport = lamport_clock

    async def Prepare(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        yes, reason = await self._manager.handle_prepare(
            request.txid,
            request.coordinator_id,
            int(request.epoch),
            _ops_from_proto(request.ops),
            list(request.participants),
        )
        return txn_pb2.Vote(
            yes=yes,
            reason=reason,
            node_id=self._manager.node_id,
            lamport_timestamp=await self._lamport.tick(),
        )

    async def Decide(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        ok, state = await self._manager.handle_decide(
            request.txid, request.decision, int(request.epoch), request.reason, request.sender_id
        )
        return txn_pb2.DecideAck(ok=ok, state=state, lamport_timestamp=await self._lamport.tick())

    async def Query(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        info = self._manager.handle_query(request.txid, int(request.epoch), request.resolve)
        info.lamport_timestamp = await self._lamport.tick()
        return info

    async def ListInDoubt(self, request, context):
        del context
        await self._lamport.receive(request.lamport_timestamp)
        txns = [self._manager.handle_query(t.txid, 0, False) for t in self._manager.in_doubt()]
        return txn_pb2.TxnList(txns=txns, lamport_timestamp=await self._lamport.tick())
