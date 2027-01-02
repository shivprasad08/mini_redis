"""The one path every client write takes on this node.

``WritePath`` owns the commit sequence that SET, DEL, EXPIRE, FENCED_SET and
committed transactions (EXEC) share::

    commit_lock
      ├─ plan        leader-side checks: leadership / write gate, 2PC key locks,
      │              expiry deadline  → a WriteIntent (under Raft the checks on
      │              replicated state run at apply: replication/state_machine.py)
      ├─ replicate   Replicator.propagate_write (async or quorum), or the
      │              ordered Replicator.propagate for a committed transaction
      ├─ log         write-ahead ledger append (M20)
      ├─ apply       store mutation
      └─ progress    replication-progress record
    acknowledge      outside the lock: wait for the ledger's durability rule
    drain            a planned stop (``shutdown``) refuses new writes and waits, bounded,
                     for the Raft writes in flight to be answered (``drain``)

Holding ``commit_lock`` across these steps keeps local commits in sequence
order (and records the sequence that was actually allocated), and lets a
Chandy–Lamport recording take the same lock to observe a state that matches
exactly what was sent. ``Dispatcher.commit_lock`` is this lock.

Under Raft (P9 M2b) the lock covers only the plan and the append (``propose``):
the wait for the commit, the reply and the durability wait run outside it, so
many writes are in flight and share AppendEntries and fsyncs. Log order is
append order; every outcome is decided at apply, in log order, on every node.
A Chandy–Lamport recording still never splits a plan from its append, and an
appended entry is applied on no node before the commit, which the FIFO links
carry after the recording's markers.

Under Raft ``commit`` is the proposal path (propose the intent, wait for its
commit, reply with its result); the command handlers do not know the difference.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, TypeVar

from miniredis import sessions
from miniredis.cluster import WriteAdmissionGate
from miniredis.fail_stop import HALTED
from miniredis.ledger import LedgerRecord, LedgerWriteError
from miniredis.protocol import encode_error
from miniredis.redirect import BUSY, STOPPING
from miniredis.replication.log_replicator import LogReplicator, NotLeading, OutcomeUnknown
from miniredis.replication.node_log import Dropped, Write
from miniredis.replication.state_machine import Applied, WriteRejected, apply_write
from miniredis.write_drain import InFlight

if TYPE_CHECKING:
    from miniredis.redirect import LeaderHint
    from miniredis.replication.replicator import Replicator

T = TypeVar("T")


@dataclass(frozen=True)
class WriteIntent:
    """One write, as it is replicated, logged and recorded."""

    op: str
    key: bytes
    value: bytes = b""
    ttl_seconds: int = 0
    expiry_deadline_ms: int = 0
    fencing_token: str = ""


@dataclass(frozen=True)
class Proposed:
    """A Raft entry appended under the commit lock, waited for after it."""

    log: LogReplicator
    position: tuple[int, int]
    future: asyncio.Future[Any]
    record: LedgerRecord | None


def quorum_not_reached() -> bytes:
    return encode_error("ERR quorum not reached, write not applied")


def outcome_unknown(reason: object) -> bytes:
    """A write that may still be committed (P5): never "not applied", never retried."""
    return encode_error(f"ERR write outcome unknown ({reason})")


def _as_write(intent: WriteIntent) -> Write:
    return Write(
        intent.op,
        intent.key,
        intent.value,
        intent.ttl_seconds,
        intent.expiry_deadline_ms,
        intent.fencing_token,
    )


class WritePath:
    """Commit lock, write gate, replicator call, ledger append, progress and ack."""

    def __init__(
        self,
        replicator: Replicator | None = None,
        writes_enabled: bool = True,
        write_gate: WriteAdmissionGate | None = None,
        progress=None,  # ReplicationProgress | None
    ) -> None:
        self._replicator = replicator
        self._writes_enabled = writes_enabled
        self._write_gate = write_gate or WriteAdmissionGate(can_serve_writes=writes_enabled)
        self._progress = progress
        self._ledger = None  # WriteLedger | None (M20)
        self._lock = asyncio.Lock()
        self.store: Any = None  # the dispatcher's store: the non-Raft path applies to it
        self.leader_hint: LeaderHint | None = None  # Raft log nodes: redirect, not "not primary"
        self.wall_clock: Callable[[], float] = time.time  # session entries' at_ms (the dispatcher's clock)
        self.draining = False  # a planned stop: new writes are refused, in-flight ones finish
        self.in_flight = InFlight()

    # ── wiring ──────────────────────────────────────────────────────

    @property
    def lock(self) -> asyncio.Lock:
        """Held while a write is sequenced, sent, logged and applied."""
        return self._lock

    @property
    def replicator(self) -> Replicator | None:
        return self._replicator

    @replicator.setter
    def replicator(self, replicator: Replicator | None) -> None:
        self._replicator = replicator

    @property
    def writes_enabled(self) -> bool:
        return self._writes_enabled

    def set_writes_enabled(self, enabled: bool) -> None:
        self._writes_enabled = enabled
        if enabled:
            self._write_gate.allow_writes()
        else:
            self._write_gate.block_writes("node is not primary")

    @property
    def write_gate(self) -> WriteAdmissionGate:
        return self._write_gate

    @property
    def progress(self):  # ReplicationProgress | None
        return self._progress

    @progress.setter
    def progress(self, progress) -> None:
        self._progress = progress

    @property
    def ledger(self):  # WriteLedger | None
        return self._ledger

    @ledger.setter
    def ledger(self, ledger) -> None:
        self._ledger = ledger

    # ── the commit sequence ─────────────────────────────────────────

    def not_primary(self, default: str = "ERR node is not primary") -> bytes:
        """The refusal of a command only the leader serves: a redirect on a Raft log
        node (``miniredis.redirect``), else *default*."""
        return encode_error(self.leader_hint.reply() if self.leader_hint is not None else default)

    def refusal(self, decided: bool = False) -> bytes | None:
        """The error for a node that must not accept writes now, else None. A *decided*
        write (a 2PC decision every participant agreed to) is taken while draining or busy."""
        if self._ledger is not None and self._ledger.failed is not None:
            return encode_error(HALTED.format(reason=self._ledger.failed))  # before replicating
        gate = self._write_gate
        if not gate.can_serve_writes:
            if gate.leased:
                # Raft has no majority monitor: a closed gate means "not the leader". A leader
                # whose lease ended (e.g. while this write waited for the commit lock) has
                # just been stepped down by the gate's lease check, synchronously.
                return self.not_primary()
            return encode_error("ERR minority partition, refusing writes")  # Bully, Ring
        if not self._writes_enabled:
            return self.not_primary()
        if not decided and (self.draining or self.in_flight.full()):  # a decided write always goes
            return encode_error(STOPPING if self.draining else BUSY)  # busy: admission control
        return None

    async def drain(self, timeout_s: float) -> int:
        """A planned stop, before the step-down: refuse new writes, then wait at most
        *timeout_s* for the writes in flight to be answered. Returns how many were not."""
        self.draining = True
        return await self.in_flight.wait(timeout_s)

    def decides_at_apply(self) -> bool:
        """Raft log: a write's outcome is decided when its entry applies, by the code
        every replica runs (``state_machine``), so a plan does no checks on replicated
        state. The lab modes (no log) keep their plan-time checks."""
        return isinstance(self._replicator, LogReplicator)

    async def commit(
        self,
        plan: Callable[[], bytes | WriteIntent],
        apply: Callable[[WriteIntent], Applied] | None = None,
        quorum_failed: Callable[[], bytes] = quorum_not_reached,
    ) -> bytes:
        """Run one client write and return its reply.

        *plan* runs under the commit lock; it returns either the reply to send now
        (a refusal, or the answer when there is nothing to write) or the
        :class:`WriteIntent`. Under Raft the entry's result on this node is the reply:
        the same code every replica applies (*apply* is not used). Without the log,
        *apply* (default: ``state_machine.apply_write`` on :attr:`store`) mutates the
        store and may raise :class:`WriteRejected`. *quorum_failed* builds the reply
        when the replicator does not confirm the write; it runs after the attempt.
        """
        async with self._lock:
            request = sessions.CURRENT.get()  # a write wrapped in REQ (client sessions, P6)
            if request is not None:
                answered = self._session_check(request)
                if answered is not None:
                    return answered
            planned = plan()
            if isinstance(planned, bytes):
                return planned
            intent = planned
            proposed: Proposed | None = None
            if isinstance(self._replicator, LogReplicator):
                appended = self._propose_logged(self._replicator, intent, request)
                if isinstance(appended, bytes):
                    return appended
                proposed = appended
                self.in_flight.add(1)
            else:
                if self._replicator is not None:
                    # Decided before the store changes, so a failed quorum leaves
                    # the store unchanged and needs no rollback.
                    if not await self._replicator.propagate_write(
                        intent.op,
                        intent.key,
                        intent.value,
                        ttl_seconds=intent.ttl_seconds,
                        expiry_deadline_ms=intent.expiry_deadline_ms,
                        fencing_token=intent.fencing_token,
                    ):
                        return quorum_failed()
                try:
                    record = self.log(intent)
                except LedgerWriteError as exc:
                    return encode_error(f"ERR write not persisted: {exc}")
                try:
                    applied = apply(intent) if apply is not None else self._apply_to_store(intent)
                except WriteRejected as exc:
                    return exc.reply
                if applied.changed:
                    self.record_progress(record, intent)
                reply = applied.reply
        # Outside the lock (P9 M2b: under Raft the wait for the commit too): writes overlap
        # their quorum round trips, so they share AppendEntries and the ledger's fsyncs.
        if proposed is not None:
            try:
                return await self._finish_logged(proposed, quorum_failed)
            finally:
                self.in_flight.add(-1)
        return await self.acknowledge(record, reply)

    async def commit_ordered(
        self,
        intent: WriteIntent,
        apply: Callable[[], T],
        after_progress: Callable[[], None],
        uncertain: Callable[[str], Exception],
    ) -> T:
        """Commit a write every participant already agreed to (a 2PC decision).

        It is sent with the ordered ``Replicator.propagate`` (no quorum wait)
        and is ONE entry of the replication sequence. Failures raise
        ``uncertain(reason)`` instead of returning a reply. Under Raft the TXN
        entry's apply (the same on every node: the ops, then the transaction table)
        gives the result; *apply* and *after_progress* are the path without a log.
        """
        async with self._lock:
            refusal = self.refusal(decided=True)
            if refusal is not None:
                raise uncertain(refusal.decode(errors="replace").strip("-\r\n"))
            future: asyncio.Future[Any] | None = None
            if isinstance(self._replicator, LogReplicator):
                log = self._replicator
                try:
                    _, future, record = log.propose(_as_write(intent), None, log.speculative)
                except NotLeading:
                    raise uncertain("ERR node is not primary") from None  # as refusal() above
                except LedgerWriteError as exc:
                    raise uncertain(f"commit not persisted: {exc}") from None
                self.in_flight.add(1)
            else:
                if self._replicator is not None:
                    await self._replicator.propagate(intent.op, intent.key, intent.value)
                try:
                    record = self.log(intent)
                except LedgerWriteError as exc:
                    raise uncertain(f"commit not persisted: {exc}") from None
                result = apply()
                self.record_progress(record, intent)
                after_progress()
        if future is not None:  # Raft: the commit wait is outside the lock (P9 M2b)
            try:
                result = await log.outcome(future, log.write_timeout_s)
            except (OutcomeUnknown, Dropped) as exc:
                raise uncertain(f"commit outcome unknown: {exc}") from None
            finally:
                self.in_flight.add(-1)
        if record is not None and self._ledger is not None:
            try:
                await self._ledger.wait_durable(record)
            except LedgerWriteError as exc:
                raise uncertain(f"commit applied but not durable: {exc}") from None
        return result

    def _apply_to_store(self, intent: WriteIntent) -> Applied:
        i = intent
        return apply_write(
            self.store, i.op, i.key, i.value, i.ttl_seconds, i.expiry_deadline_ms, i.fencing_token
        )

    def now_ms(self) -> int:
        return int(self.wall_clock() * 1000)

    def _session_check(self, request: sessions.Request) -> bytes | None:
        """Before the command's own checks: the reply that needs no new entry (a reply
        already in the replicated session table is final, so answering it here is the
        same as answering it at apply). Every other request becomes a REQ entry, a DEL
        or EXPIRE of a missing key included (P9 M2a: its ":0" comes from apply)."""
        refusal = self.refusal()
        if refusal is not None:
            return refusal
        if not isinstance(self._replicator, LogReplicator):
            return self.not_primary()
        return self._replicator.node_log.store.sessions.check(request, self.now_ms())

    def _propose_logged(
        self, log: LogReplicator, intent: WriteIntent, request: sessions.Request | None = None
    ) -> bytes | Proposed:
        """Raft, under the commit lock: append the entry (the lock orders appends: log
        order). A *request* (REQ) is proposed as a REQ entry: the session table applies
        it at most once. Returns the reply to send now, or what ``_finish_logged``
        waits for outside the lock."""
        write = _as_write(intent)
        if request is not None:
            value = sessions.req_value(
                request,
                self.now_ms(),
                intent.op,
                intent.key,
                intent.value,
                intent.ttl_seconds,
                intent.expiry_deadline_ms,
            )
            write = Write(sessions.REQ_OP, request.client_id.encode(), value)
        try:
            entry, future, record = log.propose(write, None, log.speculative)
        except NotLeading:
            return self.not_primary()
        except LedgerWriteError as exc:
            return encode_error(f"ERR write not persisted: {exc}")
        return Proposed(log, entry.position, future, record)

    async def _finish_logged(self, proposed: Proposed, quorum_failed: Callable[[], bytes]) -> bytes:
        """Raft, outside the commit lock (P9 M2b): reply once the entry is committed
        and applied, with its result on this node (``NodeLog``: the code every replica
        runs), a refusal (WriteRejected) included. A write that missed its deadline is
        "not applied" only if it never left this node (it is dropped first, with every
        later entry, none of which was sent either); else its outcome is unknown. Async
        mode applied it at append: the reply waits for this node's durable copy."""
        log = proposed.log
        try:
            reply: bytes = await log.outcome(proposed.future, log.write_timeout_s)
        except WriteRejected as exc:
            return exc.reply
        except (OutcomeUnknown, Dropped) as exc:
            if isinstance(exc, Dropped) or log.drop_unsent(proposed.position):  # once it is durable:
                return quorum_failed() if await log.node_log.dropped_durable() else outcome_unknown(exc)
            return outcome_unknown(exc)
        # Quorum: the commit counted the leader's copy only once durable: no wait here.
        return await self.acknowledge(proposed.record, reply)

    # ── steps ───────────────────────────────────────────────────────

    def log(self, intent: WriteIntent) -> LedgerRecord | None:
        """Append the write about to be applied (raises LedgerWriteError)."""
        if self._ledger is None:
            return None
        if self._replicator is not None:
            epoch, seq = self._replicator.epoch, self._replicator.last_sequence()
        else:
            # No replicas: the ledger itself provides the per-epoch sequence.
            epoch = self._progress.epoch if self._progress is not None else 0
            seq = self._ledger.next_local_sequence(epoch)
        return self._ledger.append_op(
            epoch=epoch,
            seq=seq,
            op=intent.op,
            key=intent.key,
            value=intent.value,
            ttl_seconds=intent.ttl_seconds,
            deadline_ms=intent.expiry_deadline_ms,
            token=intent.fencing_token,
        )

    def record_progress(self, record: LedgerRecord | None, intent: WriteIntent) -> None:
        if self._progress is None:
            return
        if self._replicator is not None:
            self._replicator.record_primary_applied(
                epoch=self._replicator.epoch,
                sequence=self._replicator.last_sequence(),
                op_type=intent.op,
                key=intent.key,
                value=intent.value,
                ttl_seconds=intent.ttl_seconds,
                expiry_deadline_ms=intent.expiry_deadline_ms,
            )
        elif record is not None:
            self._progress.record_applied(
                epoch=record.epoch,
                sequence=record.seq,
                op_type=intent.op,
                key=intent.key.decode("utf-8", errors="replace"),
                value=intent.value,
                ttl_seconds=intent.ttl_seconds,
                expiry_deadline_ms=intent.expiry_deadline_ms,
            )

    async def acknowledge(self, record: LedgerRecord | None, reply: bytes) -> bytes:
        """Return *reply* only once the ledger's durability rule is satisfied."""
        if record is not None and self._ledger is not None:
            try:
                await self._ledger.wait_durable(record)
            except LedgerWriteError as exc:
                return encode_error(f"ERR write applied but not durable: {exc}")
        return reply
