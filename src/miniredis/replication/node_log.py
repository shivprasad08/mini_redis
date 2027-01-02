"""One node's Raft log with its storage and its state machine (P5).

``NodeLog`` wraps the pure ``RaftLog`` (``raft_log.py``) with what the node adds:

* storage: every entry is a version 2 ledger record, written before it is
  acknowledged (``ledger_log.py``); a follower's conflicting suffix becomes a
  ``truncate`` record; applying writes a ``commit`` record;
* the state machine: committed entries are applied in order to the store, the
  progress tracker (its position is the last applied entry, whatever the current
  term) and the transaction table. Every entry is applied by the same code on every
  node (``_apply``, with ``state_machine.apply_write`` for single-key writes): the
  leader's client gets the result its own copy produced, which is the result every
  replica and a replay produce (P9 M2a; ``on_result`` observes them). A TXN entry is
  applied once per transaction: a re-proposed one (2PC recovery after an unknown
  outcome) is skipped;
* async mode (option A): the leader applies its own writes when it appends them
  (``speculative``), ahead of the commit; they are skipped when they commit. If such
  an entry is later truncated (the leader was deposed), the store holds a write the
  log no longer has: the node sets ``needs_snapshot`` and the leader sends one.
  P7: a snapshot captures committed state only, so the compactor may *hold* early
  applies (new writes apply at commit) until the commit catches up; the hold is
  bounded, and ``release_hold`` applies the held writes at once;
* restart: ``load`` takes the ledger's replay result: the applied position becomes
  the log's base and the uncommitted tail its entries;
* the truncate invariant: a log is truncated only by a leader's AppendEntries
  conflict (``accept``), or by the leader of the entry's term dropping entries it
  never sent (``drop_unsent``, while ``leader_term`` is that term). A truncate from
  any other path, e.g. after a step-down, is refused and halts the node
  (``on_safety_violation``, fail-stop); so does an AppendEntries conflict at or below
  the commit position (divergent committed histories), with nothing truncated.

The leader driver (``log_replicator.py``) and the follower's ``AppendEntries``
servicer (``append_service.py``) are the callers; both run on the event loop, and
every method here is synchronous, so an append and the state change it implies are
never separated by an await.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from typing import Any

from miniredis import sessions
from miniredis.ledger import LedgerRecord, LedgerWriteError, unb64
from miniredis.ledger_log import NOOP
from miniredis.replication.raft_log import ORIGIN, Accepted, Entry, LogSafetyError, Position, RaftLog
from miniredis.replication.state_machine import WriteRejected, apply_write

logger = logging.getLogger(__name__)

SESSION_OPS = (sessions.SESSION_OP, sessions.REQ_OP)


@dataclass(frozen=True)
class Write:
    """What an entry does: one write, a committed transaction (TXN) or nothing (NOOP)."""

    op: str
    key: bytes = b""
    value: bytes = b""
    ttl_seconds: int = 0
    expiry_deadline_ms: int = 0
    fencing_token: str = ""
    ts_ms: int = 0  # P9: the leader's timestamp, the time every node applies it at (0: none)


def entry_from_record(payload: dict[str, Any]) -> Entry:
    write = Write(
        payload["op"],
        unb64(payload["key"]),
        unb64(payload["value"]),
        int(payload["ttl"]),
        int(payload["deadline_ms"]),
        payload["token"],
        int(payload.get("ts_ms", 0)),  # a version 2 record has none
    )
    return Entry(int(payload["epoch"]), int(payload["seq"]), write)


ApplyFn = Callable[[Entry], Any]


class NodeLog:
    def __init__(self, store: Any, progress: Any = None, ledger: Any = None, node_id: str = "") -> None:
        self.log = RaftLog()
        self.store = store
        self.progress = progress
        self.ledger = ledger
        self.node_id = node_id
        self.txn_manager: Any = None
        self.on_applied: Callable[[Entry], None] | None = None  # e.g. snapshot channel recording
        # The leader's own entries: an optional hook run after the entry applied, and the
        # future that gets the entry's result (the client's reply).
        self._own: dict[Position, tuple[ApplyFn | None, asyncio.Future[Any]]] = {}
        self.on_result: Callable[[Entry, Any], None] | None = None  # every entry's result (tests)
        self.ahead: Position = ORIGIN  # async leader: applied at append up to here, maybe uncommitted
        # P7: while set, an async leader applies new writes at commit, so its applied state
        # catches up with the commit and a snapshot can capture committed state only
        # (bounded by the compactor, which calls release_hold when the time is up)
        self.hold_speculative = False
        # P7: this node's store holds entries its log lost (it led in async mode and its
        # early-applied entries were truncated): only a leader's snapshot repairs it
        self.needs_snapshot = False
        self.installing = False  # a leader's snapshot is being installed: AppendEntries wait
        self.leader_term: int | None = None  # the term this node leads (set by its LogReplicator)
        self.on_safety_violation: Callable[[str], None] | None = None  # halts the node
        self.halted = ""  # fail-stop (fail_stop.halt): refuse AppendEntries until restart
        self.after_apply: Callable[[], None] | None = None  # the applied position moved (P6 reads)
        # P7: compaction.Compactor; called with the entries newly applied (committed or early)
        self.on_applied_entries: Callable[[int], None] | None = None
        # P6 stale reads: when this node last had applied everything its leader had
        # committed, as of a message (AppendEntries or heartbeat) received then.
        self.caught_up_at: float | None = None
        self._heard: tuple[Position, float] | None = None  # a leader commit not applied yet, and when

    # ── state ────────────────────────────────────────────────────────

    def last(self) -> Position:
        return self.log.last()

    @property
    def commit(self) -> Position:
        return self.log.commit

    @property
    def applied(self) -> Position:
        return self.log.applied

    def unapplied_end(self) -> Position | None:
        """The last entry if this node has not applied it yet (an async leader's entries
        applied at append count as applied), else None."""
        last = self.log.last()
        return last if last > max(self.applied, self.ahead) else None

    def load(self, position: Position, uncommitted: Iterable[LedgerRecord]) -> None:
        """After replay: entries up to *position* are applied; the rest wait for a leader."""
        self.log = RaftLog(base=position, entries=[entry_from_record(r.payload) for r in uncommitted])

    # ── leader ───────────────────────────────────────────────────────

    def append(
        self, term: int, write: Write, apply: ApplyFn | None = None, speculative: bool = False
    ) -> tuple[Entry, LedgerRecord | None, asyncio.Future[Any]]:
        """Append the leader's next entry (raises LedgerWriteError, leaving the log as it
        was). The future gets the entry's result (or its exception, e.g. WriteRejected)
        once the entry is committed and applied; *apply*, if given, runs after that with
        the entry. *speculative* (async mode) applies it now if every earlier entry is
        applied. The entry's timestamp is this node's clock, never below the previous
        entry's or the log clock (P9: a leader with a slower clock never goes back)."""
        previous = self.log.entries[-1].data.ts_ms if self.log.entries else 0
        ts_ms = max(self.store.clock_ms(), previous, self.store.log_clock_ms)
        entry = Entry(*self.log.next_position(term), replace(write, ts_ms=ts_ms))
        record = self._persist(entry)
        self.log.append(entry)
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._own[entry.position] = (apply, future)
        early = speculative and not self.hold_speculative
        if early and self.log.before(entry.position) <= max(self.applied, self.ahead):
            self.ahead = entry.position
            self._apply_own(entry)
            if self.on_applied_entries is not None:
                self.on_applied_entries(1)
        return entry, record, future

    def release_hold(self) -> int:
        """End a hold: apply at once the leader's writes appended while it lasted (their
        clients are answered now, not at commit). Returns how many were applied."""
        self.hold_speculative = False
        count = 0
        for entry in self.log.after(max(self.applied, self.ahead), len(self.log.entries)):
            if entry.position not in self._own:
                break  # not this leader's write: only the commit applies it
            self.ahead = entry.position
            self._apply_own(entry)
            count += 1
        return count

    def drop_unsent(self, position: Position) -> list[Entry]:
        """The leader drops its entry at *position* and every later one (none was sent to
        any peer): they can never be committed. Their results fail with ``Dropped``.
        Only the leader of the entry's term may: otherwise nothing is dropped and the
        node halts (the truncate invariant)."""
        if self.leader_term is None or position[0] != self.leader_term:
            self._safety_violation(f"truncate at {position} outside AppendEntries while not leading its term")
            return []
        dropped = self.log.truncate_after(self.log.before(position))
        if dropped and self.ledger is not None:
            self.ledger.append_truncate(self.log.last())
        for entry in dropped:
            self._fail(entry.position, Dropped(entry.position))
        return dropped

    async def dropped_durable(self) -> bool:
        """Once the truncate record of ``drop_unsent`` is durable: True, and its entries
        are "not applied"; False if the ledger failed (their outcome is unknown). A crash
        before it is durable brings them back, and a leader elected with them commits them
        (P9 b: the record is written by the writer thread, not by ``drop_unsent``)."""
        if self.ledger is None:
            return True
        try:
            await self.ledger.wait_log_durable()
        except LedgerWriteError:
            return False
        return True

    def _safety_violation(self, reason: str) -> None:
        logger.error("Node %s: log safety invariant broken: %s", self.node_id, reason)
        if self.on_safety_violation is not None:
            self.on_safety_violation(reason)

    def abandon(self, exc: BaseException) -> None:
        """Leadership ended: pending client writes get *exc* (their outcome is unknown)."""
        self.hold_speculative = False
        for position in list(self._own):
            self._fail(position, exc)

    def _fail(self, position: Position, exc: BaseException) -> None:
        own = self._own.pop(position, None)
        if own is not None and not own[1].done():
            own[1].set_exception(exc)
            own[1].exception()  # retrieved here: a write nobody awaits any more logs nothing

    # ── follower ─────────────────────────────────────────────────────

    def accept(
        self, prev: Position, entries: list[Entry], leader_commit: Position
    ) -> tuple[Accepted, LedgerRecord | None]:
        """The consistency check and log repair; the new entries are written to the ledger
        (the caller waits for the returned record's durability before acknowledging).

        Disk before memory: a node never acknowledges or acts on state it has not made
        durable. The truncation and the entries go to the ledger first; only then do the
        log and its commit point change. With the ledger's writer thread (P9 b) a failed
        write surfaces later, on the loop: the node halts (fail-stop) before the caller's
        durability wait returns, so nothing is acknowledged and every later request is
        refused. Without it (inline) the append raises (``LedgerWriteError``, which also
        halts the node), memory is left exactly as it was, and the caller refuses."""
        try:
            result = self.log.plan_accept(prev, entries, leader_commit)
        except LogSafetyError as exc:  # raised before anything changed: nothing is truncated
            self._safety_violation(f"AppendEntries conflict at or below the commit: {exc}")
            raise
        if not result.success:
            return result, None
        record = None
        if self.ledger is not None:
            if result.truncated_to is not None:
                self.ledger.append_truncate(result.truncated_to)
            for entry in result.appended:
                record = self._persist(entry)
        self.log.apply_accept(result)
        if result.truncated_to is not None and result.truncated_to < self.ahead:
            # Entries this node applied as an async leader are gone from the log, not
            # from the store: only a snapshot of the leader's state repairs that.
            logger.warning(
                "Node %s: entries after %s it applied as leader were truncated; it needs a snapshot",
                self.node_id,
                result.truncated_to,
            )
            self.ahead = result.truncated_to
            self.needs_snapshot = True
        return result, record

    def reset(self, base: Position) -> None:
        """A snapshot taken at *base* was installed."""
        self.abandon(OutcomeUnknown(f"a snapshot at {base} replaced the log"))
        self.log.reset(base)
        self.ahead = ORIGIN
        self._caught_up()
        if self.after_apply is not None:
            self.after_apply()

    # ── the state machine ────────────────────────────────────────────

    def advance_commit(self, position: Position) -> None:
        """The leader's commit moved (``raft_log.commit_position``)."""
        if self.log.advance_commit(position):
            self.apply_committed()

    def apply_committed(self) -> list[Entry]:
        """Apply every committed entry not applied yet, then record the commit."""
        applied = self.log.take_committed()
        fresh = 0
        for entry in applied:
            if entry.position <= self.ahead:
                continue  # applied when it was appended (async leader)
            fresh += 1
            if entry.position in self._own:
                self._apply_own(entry)
            else:
                try:
                    self._apply(entry)
                except WriteRejected as exc:  # the leader's client got this same refusal
                    logger.info(
                        "Entry %s refused: %s", entry.position, exc.reply.decode(errors="replace").strip()
                    )
        if applied:
            if self.ledger is not None and self.ledger.failed is None:
                self.ledger.append_commit(self.log.commit)
            if self.on_applied_entries is not None:  # P7: the compactor's snapshot trigger
                self.on_applied_entries(fresh)
            self._caught_up()
            if self.after_apply is not None:
                self.after_apply()
        return applied

    def heard(self, leader_commit: Position, at: float) -> None:
        """A message from the current leader (received at *at*, monotonic) carried its
        commit position: once this node has applied that far it was caught up at *at*."""
        self._heard = (leader_commit, at)
        self._caught_up()

    def _caught_up(self) -> None:
        if self._heard is not None and self.applied >= self._heard[0]:
            self.caught_up_at = self._heard[1]
            self._heard = None

    def _apply_own(self, entry: Entry) -> None:
        """Apply the leader's own entry like any other; its result (or exception, e.g.
        WriteRejected: the client's reply) goes to its future, after the entry's hook."""
        fn, future = self._own.pop(entry.position)
        outcome: Any = None
        error: Exception | None = None
        try:
            outcome = self._apply(entry)
            if fn is not None:
                fn(entry)
        except Exception as exc:
            error = exc
        if not future.done():
            if error is not None:
                future.set_exception(error)
            else:
                future.set_result(outcome)

    def _txn_applied(self, entry: Entry) -> bool:
        write: Write = entry.data
        if write.op != "TXN" or self.txn_manager is None:
            return False
        txn = self.txn_manager.get(write.key.decode())
        return txn is not None and txn.applied

    def _apply(self, entry: Entry) -> Any:
        """Apply *entry* (every node, every entry: the leader's own, a follower's, a
        previous leader's) and return its result: the reply for a single-key write or a
        session entry, the per-op results of a TXN, None for a NOOP. A refused write
        raises WriteRejected, after the entry is recorded as applied."""
        try:
            result = self._result(entry)
        except WriteRejected as exc:
            self._record(entry)
            if self.on_result is not None:
                self.on_result(entry, exc.reply)
            raise
        self._record(entry)
        if self.on_result is not None:
            self.on_result(entry, result)
        return result

    def _result(self, entry: Entry) -> Any:
        write: Write = entry.data
        now = self.store.advance_log_clock(write.ts_ms)  # the entry's time (P9), on every node
        if write.op in ("SET", "DEL", "EXPIRE"):
            w = write
            return apply_write(
                self.store, w.op, w.key, w.value, w.ttl_seconds, w.expiry_deadline_ms, w.fencing_token, now
            ).reply
        if write.op == "TXN":
            if self._txn_applied(entry):
                return None  # a re-proposed transaction: applied once already
            from miniredis.txn.ops import decode_ops

            ops = decode_ops(write.value)
            results = self.store.apply_ops(ops, now)
            if self.txn_manager is not None:
                self.txn_manager.on_applied(write.key.decode(), ops)
            return results
        if write.op in SESSION_OPS:
            return sessions.apply_entry(self.store, entry.position, write.op, write.key, write.value, now)
        if write.op != NOOP:
            logger.error("Entry %s has an unknown operation %r; skipped", entry.position, write.op)
        return None

    def _record(self, entry: Entry) -> None:
        write: Write = entry.data
        if self.progress is not None:
            self.progress.record_applied(
                epoch=entry.term,
                sequence=entry.seq,
                op_type=write.op,
                key=write.key.decode("utf-8", errors="replace"),
                value=write.value,
                ttl_seconds=write.ttl_seconds,
                expiry_deadline_ms=write.expiry_deadline_ms,
            )
        if self.on_applied is not None:
            self.on_applied(entry)

    def _persist(self, entry: Entry) -> LedgerRecord | None:
        if self.ledger is None:
            return None
        write: Write = entry.data
        return self.ledger.append_op(
            epoch=entry.term,
            seq=entry.seq,
            op=write.op,
            key=write.key,
            value=write.value,
            ttl_seconds=write.ttl_seconds,
            deadline_ms=write.expiry_deadline_ms,
            token=write.fencing_token,
            entry=True,
            ts_ms=write.ts_ms,
        )


class OutcomeUnknown(Exception):
    """The write was not committed within the deadline, or its leader stepped down;
    it may still be committed later."""


class Dropped(Exception):
    """The leader dropped this entry before sending it anywhere: it is not applied."""

    def __init__(self, position: Position) -> None:
        super().__init__(f"entry {position} dropped before it was sent")
        self.position = position


__all__ = ["ORIGIN", "Dropped", "NodeLog", "OutcomeUnknown", "Write", "entry_from_record"]
