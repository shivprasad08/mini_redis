"""The one path every client write takes on this node.

``WritePath`` owns the commit sequence that SET, DEL, EXPIRE, FENCED_SET and
committed transactions (EXEC) share::

    commit_lock
      ├─ plan        command-specific checks: authorization, 2PC key locks,
      │              fencing watermark, expiry deadline  → a WriteIntent
      ├─ replicate   Replicator.propagate_write (async or quorum), or the
      │              ordered Replicator.propagate for a committed transaction
      ├─ log         write-ahead ledger append (M20)
      ├─ apply       store mutation
      └─ progress    replication-progress record
    acknowledge      outside the lock: wait for the ledger's durability rule

Holding ``commit_lock`` across these steps keeps local commits in sequence
order (and records the sequence that was actually allocated), and lets a
Chandy–Lamport recording take the same lock to observe a state that matches
exactly what was sent. ``Dispatcher.commit_lock`` is this lock.

This class is where a consensus protocol plugs in: when replication moves to
Raft, ``commit`` becomes the Raft proposal path (propose the intent, wait for
it to be committed in the log, then apply), and the command handlers do not
change.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, TypeVar

from miniredis import sessions
from miniredis.cluster import WriteAdmissionGate
from miniredis.fail_stop import HALTED
from miniredis.ledger import LedgerRecord, LedgerWriteError
from miniredis.protocol import encode_error
from miniredis.replication.log_replicator import LogReplicator, NotLeading, OutcomeUnknown
from miniredis.replication.node_log import Dropped, Write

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
class Applied:
    """What the store did: the client reply, and whether anything changed
    (only a change is recorded as replication progress)."""

    reply: bytes
    changed: bool = True


class WriteRejected(Exception):
    """Raised by an ``apply`` step that refuses the write after it was logged
    and replicated (replay and replicas reach the same refusal). The reply is
    returned as is: no progress record and no durability wait."""

    def __init__(self, reply: bytes) -> None:
        super().__init__(reply)
        self.reply = reply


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
        self.leader_hint: LeaderHint | None = None  # Raft log nodes: redirect, not "not primary"
        self.wall_clock: Callable[[], float] = time.time  # session entries' at_ms (the dispatcher's clock)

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

    def refusal(self) -> bytes | None:
        """The error for a node that must not accept writes now, else None."""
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
        return None

    async def commit(
        self,
        plan: Callable[[], bytes | WriteIntent],
        apply: Callable[[WriteIntent], Applied],
        quorum_failed: Callable[[], bytes] = quorum_not_reached,
    ) -> bytes:
        """Run one client write and return its reply.

        *plan* runs under the commit lock, so its checks see the state the
        write will be applied to; it returns either the reply to send now
        (a refusal, or the answer when there is nothing to write) or the
        :class:`WriteIntent`. *apply* mutates the store and may raise
        :class:`WriteRejected`. *quorum_failed* builds the reply when the
        replicator does not confirm the write; it runs after the attempt.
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
            if isinstance(self._replicator, LogReplicator):
                logged = await self._commit_logged(self._replicator, intent, apply, quorum_failed, request)
                if isinstance(logged, bytes):
                    return logged
                record, reply = logged  # async mode: appended and applied, not yet durable here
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
                    applied = apply(intent)
                except WriteRejected as exc:
                    return exc.reply
                if applied.changed:
                    self.record_progress(record, intent)
                reply = applied.reply
        # Outside the lock: concurrent writes share the ledger's fsyncs (group commit).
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
        ``uncertain(reason)`` instead of returning a reply.
        """
        async with self._lock:
            refusal = self.refusal()
            if refusal is not None:
                raise uncertain(refusal.decode(errors="replace").strip("-\r\n"))
            if isinstance(self._replicator, LogReplicator):
                log = self._replicator

                def apply_logged(_entry: object) -> T:
                    result = apply()
                    after_progress()
                    return result

                try:
                    _, future, record = log.propose(_as_write(intent), apply_logged, log.speculative)
                except NotLeading:
                    raise uncertain("ERR node is not primary") from None  # as refusal() above
                except LedgerWriteError as exc:
                    raise uncertain(f"commit not persisted: {exc}") from None
                try:
                    result: T = await log.outcome(future, log.write_timeout_s)
                except (OutcomeUnknown, Dropped) as exc:
                    raise uncertain(f"commit outcome unknown: {exc}") from None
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
        if record is not None and self._ledger is not None:
            try:
                await self._ledger.wait_durable(record)
            except LedgerWriteError as exc:
                raise uncertain(f"commit applied but not durable: {exc}") from None
        return result

    def now_ms(self) -> int:
        return int(self.wall_clock() * 1000)

    def _session_check(self, request: sessions.Request) -> bytes | None:
        """Before the command's own checks (a retried DEL must get its cached reply, not
        ":0" because its first copy deleted the key): the reply that needs no new entry.

        A request the command answers without a log entry (DEL or EXPIRE of a missing
        key: ":0") is not recorded in the session table, and that is correct: nothing was
        applied by that attempt, and if the client retries it, the client never received
        that reply, so the request is still pending and a retry may take effect at any
        point before its final reply (still linearizable). Only an entry that may be
        applied needs the table to keep it from being applied twice."""
        refusal = self.refusal()
        if refusal is not None:
            return refusal
        if not isinstance(self._replicator, LogReplicator):
            return self.not_primary()
        return self._replicator.node_log.store.sessions.check(request, self.now_ms())

    async def _commit_logged(
        self,
        log: LogReplicator,
        intent: WriteIntent,
        apply: Callable[[WriteIntent], Applied],
        quorum_failed: Callable[[], bytes],
        request: sessions.Request | None = None,
    ) -> bytes | tuple[LedgerRecord | None, bytes]:
        """Raft (P5), under the commit lock: append, then reply once the entry is
        committed and applied. A write that missed its deadline is "not applied"
        only if it never left this node (it is dropped first); else its outcome
        is unknown. Async mode applies at append and returns (record, reply): the
        caller waits for this node's durable copy after releasing the lock, so the
        lock orders appends (log order) without serializing fsyncs. A *request* (REQ)
        is proposed as a REQ entry: the session table applies it at most once."""

        def run(_entry: object) -> Applied | bytes:  # REQ: only a new request; its reply is cached
            return apply(intent).reply if request is not None else apply(intent)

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
            entry, future, record = log.propose(write, run, log.speculative)
        except NotLeading:
            return self.not_primary()
        except LedgerWriteError as exc:
            return encode_error(f"ERR write not persisted: {exc}")
        try:  # async mode: already applied, replied to once durable here
            applied: Applied | bytes = await log.outcome(future, log.write_timeout_s)
        except WriteRejected as exc:
            return exc.reply
        except (OutcomeUnknown, Dropped) as exc:
            if isinstance(exc, Dropped) or log.drop_unsent(entry.position):
                return quorum_failed()
            return outcome_unknown(exc)
        if isinstance(applied, bytes):  # a session entry: the session table's reply
            applied = Applied(applied)
        if log.speculative:
            return record, applied.reply
        # Quorum: the commit already counted the leader's copy only once durable, so this
        # does not wait; moving the commit wait itself out of the lock is P9 (item (f)).
        return await self.acknowledge(record, applied.reply)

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
