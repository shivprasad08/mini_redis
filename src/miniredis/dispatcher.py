"""
Command dispatcher for mini-redis.

This is the thin middleware layer between the wire protocol (Module 1)
and the in-memory store (Module 3) / PubSub (Module 4). It validates
argument counts, parses command-specific options, calls into the backend
services, and encodes the result into RESP wire bytes.

Supported commands
──────────────────
* ``PING``                     → ``+PONG``
* ``GET key``                  → bulk string (or null)
* ``SET key value [EX secs]``  → ``+OK``
* ``DEL key``                  → integer (0 or 1)
* ``EXPIRE key seconds``       → integer (0 or 1)
* ``EXISTS key``               → integer (0 or 1)
* ``SUBSCRIBE channel``        → array ``["subscribe", channel, count]``
* ``PUBLISH channel message``  → integer (delivered count)
* ``STALENESS``                → bulk string (JSON cluster report) — M15
* ``SNAPSHOT``                 → bulk string (JSON Chandy–Lamport global snapshot) — M17
* ``SNAPSHOT GET id``          → bulk string (JSON result of a recent snapshot) — M17
* ``VERIFY``                   → bulk string (JSON ledger verification) or error — M20
* ``ROLE``                     → bulk string (JSON role / epoch / primary / progress) — M24
* ``MEMBERS``                  → bulk string (JSON gossip members + voter configuration)
* ``LEAVE``                    → ``+OK`` once the primary removed this node as a voter
* ``LEAVE <node-id>``          → ``+OK`` once the primary removed that member (e.g. a dead node)
* ``WATCH key...`` / ``UNWATCH`` → ``+OK`` (optimistic concurrency for the next EXEC)
* ``MULTI``                    → ``+OK``; then SET/DEL reply ``+QUEUED``
* ``EXEC``                     → array of results (2PC committed) or an error naming the abort reason
* ``DISCARD``                  → ``+OK``, drops the queued transaction
* ``TXSTATUS [txid]``          → bulk string (JSON transaction metrics / one transaction's state per node)
* ``MERKLE``                   → bulk string (JSON: Merkle root, bucket count, last repair)
* ``REPAIR``                   → bulk string (JSON repair statistics); replicas only
* ``DEBUG CORRUPT key value`` / ``DEBUG DROP key`` → change only the local store (no replication,
  no ledger record); only with ``--enable-debug-commands`` (demo of anti-entropy repair)

Keys locked by a prepared, undecided transaction refuse GET/EXISTS and every
write with ``-ERR key ... is locked by transaction <txid>``.
* anything else                → ``-ERR unknown command '<name>'``

Commit path (M17/M20)
─────────────────────
Every mutating command runs its critical section under ``commit_lock``:
authorization re-check → sequence allocation and send to replicas →
write-ahead ledger append → store mutation → progress record. Holding the
lock across these steps keeps local commits in sequence order (and records the
sequence that was actually allocated), and lets a Chandy–Lamport recording
take the lock to observe a state that matches exactly what was sent. The
acknowledgement waits (outside the lock) for the ledger's durability rule.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

from miniredis.cluster import WriteAdmissionGate
from miniredis.commands import TXN_CONTROL_COMMANDS, lookup
from miniredis.commands.txn import TxnSession, queue_command
from miniredis.ledger import LedgerRecord, LedgerWriteError
from miniredis.protocol import (
    Command,
    encode_array,
    encode_bulk_string,
    encode_error,
)
from miniredis.pubsub import PubSub
from miniredis.replication.replicator import Replicator
from miniredis.storage import Store

logger = logging.getLogger(__name__)


def pubsub_message_framer(channel: str, message: bytes) -> bytes:
    """Builds the RESP array for a published message.
    Format: *3\\r\\n$7\\r\\nmessage\\r\\n$<len>\\r\\n<channel>\\r\\n$<len>\\r\\n<payload>\\r\\n
    """
    return encode_array(
        [
            encode_bulk_string(b"message"),
            encode_bulk_string(channel.encode("utf-8")),
            encode_bulk_string(message),
        ]
    )


class Dispatcher:
    """Route parsed client commands to the storage and pubsub backends."""

    def __init__(
        self,
        store: Store,
        pubsub: PubSub,
        replicator: Replicator | None = None,
        writes_enabled: bool = True,
        write_gate: WriteAdmissionGate | None = None,
        clock: Callable[[], float] | None = None,
        progress=None,  # Optional[ReplicationProgress] — avoid circular import at module level
        lock_manager=None,  # Optional[BaseLockManager] — M16 mutual exclusion
    ) -> None:
        self._store = store
        self._pubsub = pubsub
        self._replicator = replicator
        self._writes_enabled = writes_enabled
        self._write_gate = write_gate or WriteAdmissionGate(can_serve_writes=writes_enabled)
        self._clock = clock
        self._progress = progress  # ReplicationProgress | None
        self._lock_manager = lock_manager
        self._commit_lock = asyncio.Lock()
        self._ledger = None  # WriteLedger | None (M20)
        self._snapshot_manager = None  # SnapshotManager | None (M17)
        self._status_provider = None  # Callable[[], dict] | None (M24 ROLE)
        self._members_provider = None  # Callable[[], dict] | None (gossip membership)
        self._leave_handler = None  # async Callable[[], (ok, error)] | None
        self._txn: Any = None  # TxnManager | None (2PC transactions)
        self._merkle_report = None  # Callable[[], dict] | None
        self._repair_runner = None  # async Callable[[], (ok, dict)] | None
        self._debug_commands = False
        self._sessions: dict[object, TxnSession] = {}

    def set_replicator(self, replicator: Replicator | None) -> None:
        """Swap the replication backend at runtime."""
        self._replicator = replicator

    @property
    def replicator(self) -> Replicator | None:
        return self._replicator

    def set_writes_enabled(self, enabled: bool) -> None:
        """Toggle whether client write commands are accepted."""
        self._writes_enabled = enabled
        if enabled:
            self._write_gate.allow_writes()
        else:
            self._write_gate.block_writes("node is not primary")

    @property
    def writes_enabled(self) -> bool:
        """Return whether client write commands are currently permitted."""
        return self._writes_enabled

    def set_progress(self, progress) -> None:
        """Attach or replace the shared progress tracker."""
        self._progress = progress

    def set_lock_manager(self, lock_manager) -> None:
        """Attach or replace the lock manager for M16."""
        self._lock_manager = lock_manager

    @property
    def write_gate(self) -> WriteAdmissionGate:
        return self._write_gate

    @property
    def commit_lock(self) -> asyncio.Lock:
        """Held while a write is sequenced, sent, logged and applied."""
        return self._commit_lock

    def set_ledger(self, ledger) -> None:
        self._ledger = ledger

    def set_snapshot_manager(self, manager) -> None:
        self._snapshot_manager = manager

    def set_membership(self, members_provider, leave_handler) -> None:
        """MEMBERS report and LEAVE action (gossip membership)."""
        self._members_provider = members_provider
        self._leave_handler = leave_handler

    def set_repair(self, merkle_report, repair_runner, debug_commands: bool = False) -> None:
        """MERKLE / REPAIR, and the demo-only DEBUG commands."""
        self._merkle_report = merkle_report
        self._repair_runner = repair_runner
        self._debug_commands = debug_commands

    def set_txn_manager(self, manager) -> None:
        """2PC: lock checks, EXEC coordination and TXSTATUS."""
        self._txn = manager
        if manager is not None:
            manager.set_committer(self.apply_transaction)

    def locked(self, *keys: bytes) -> bytes | None:
        if self._txn is None:
            return None
        for key in keys:
            holder = self._txn.lock_holder(key)
            if holder is not None:
                return encode_error(
                    f"ERR key '{key.decode('utf-8', errors='replace')}' is locked by transaction {holder} "
                    "(prepared, waiting for its decision)"
                )
        return None

    async def apply_transaction(self, txn) -> list[int]:
        """Apply a committed transaction as ONE entry of the replication sequence."""
        from miniredis.txn.manager import TxnUncertain
        from miniredis.txn.ops import encode_ops

        key, value = txn.txid.encode("utf-8"), encode_ops(txn.ops)
        async with self._commit_lock:
            refusal = self.write_refusal()
            if refusal is not None:
                raise TxnUncertain(refusal.decode(errors="replace").strip("-\r\n"))
            if self._replicator is not None:
                # Every participant already voted YES: replicate in order, no quorum wait.
                await self._replicator.propagate("TXN", key, value)
            try:
                record = self.log_write("TXN", key, value)
            except LedgerWriteError as exc:
                raise TxnUncertain(f"commit not persisted: {exc}") from None
            results = self._store.apply_ops(txn.ops)
            self.record_progress(record, "TXN", key, value)
            self._txn.on_applied(txn.txid, txn.ops)
        if record is not None and self._ledger is not None:
            try:
                await self._ledger.wait_durable(record)
            except LedgerWriteError as exc:
                raise TxnUncertain(f"commit applied but not durable: {exc}") from None
        return results

    def set_status_provider(self, provider) -> None:
        """M24: callable returning this node's role/epoch/progress for ROLE."""
        self._status_provider = provider

    # ── read-only views for miniredis.commands ──────────────────────

    @property
    def store(self) -> Store:
        return self._store

    @property
    def pubsub(self) -> PubSub:
        return self._pubsub

    @property
    def clock(self) -> Callable[[], float] | None:
        return self._clock

    @property
    def progress(self):  # ReplicationProgress | None
        return self._progress

    @property
    def ledger(self):  # WriteLedger | None
        return self._ledger

    @property
    def lock_manager(self):  # BaseLockManager | None
        return self._lock_manager

    @property
    def snapshot_manager(self):  # SnapshotManager | None
        return self._snapshot_manager

    @property
    def status_provider(self):  # Callable[[], dict] | None
        return self._status_provider

    @property
    def members_provider(self):  # Callable[[], dict] | None
        return self._members_provider

    @property
    def leave_handler(self):  # async Callable[[str | None], (ok, error)] | None
        return self._leave_handler

    @property
    def txn(self) -> Any:  # TxnManager | None
        return self._txn

    @property
    def merkle_report(self):  # Callable[[], dict] | None
        return self._merkle_report

    @property
    def repair_runner(self):  # async Callable[[], (ok, dict)] | None
        return self._repair_runner

    @property
    def debug_commands(self) -> bool:
        return self._debug_commands

    @property
    def sessions(self) -> dict[object, TxnSession]:
        """Per-connection MULTI/WATCH state, keyed by the connection's writer."""
        return self._sessions

    # ── commit helpers ──────────────────────────────────────────────

    def write_refusal(self) -> bytes | None:
        if not self._write_gate.can_serve_writes:
            return encode_error("ERR minority partition, refusing writes")
        if not self._writes_enabled:
            return encode_error("ERR node is not primary")
        return None

    def log_write(
        self,
        op: str,
        key: bytes,
        value: bytes = b"",
        ttl_seconds: int = 0,
        expiry_deadline_ms: int = 0,
        fencing_token: str = "",
    ) -> LedgerRecord | None:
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
            op=op,
            key=key,
            value=value,
            ttl_seconds=ttl_seconds,
            deadline_ms=expiry_deadline_ms,
            token=fencing_token,
        )

    def record_progress(
        self,
        record: LedgerRecord | None,
        op: str,
        key: bytes,
        value: bytes = b"",
        ttl_seconds: int = 0,
        expiry_deadline_ms: int = 0,
    ) -> None:
        if self._progress is None:
            return
        if self._replicator is not None:
            self._replicator.record_primary_applied(
                epoch=self._replicator.epoch,
                sequence=self._replicator.last_sequence(),
                op_type=op,
                key=key,
                value=value,
                ttl_seconds=ttl_seconds,
                expiry_deadline_ms=expiry_deadline_ms,
            )
        elif record is not None:
            self._progress.record_applied(
                epoch=record.epoch,
                sequence=record.seq,
                op_type=op,
                key=key.decode("utf-8", errors="replace"),
                value=value,
                ttl_seconds=ttl_seconds,
                expiry_deadline_ms=expiry_deadline_ms,
            )

    async def acknowledge(self, record: LedgerRecord | None, reply: bytes) -> bytes:
        """Return *reply* only once the ledger's durability rule is satisfied."""
        if record is not None and self._ledger is not None:
            try:
                await self._ledger.wait_durable(record)
            except LedgerWriteError as exc:
                return encode_error(f"ERR write applied but not durable: {exc}")
        return reply

    # ── public entry points ─────────────────────────────────────────

    async def handle_command(self, command: Command, writer: asyncio.StreamWriter) -> bytes:
        """Execute *command* and return the RESP-encoded response bytes.
        Takes the connection's *writer* to register subscriptions.
        """
        session = self._sessions.get(writer)
        if session is not None and session.queue is not None and command.name not in TXN_CONTROL_COMMANDS:
            return queue_command(session, session.queue, command)

        spec = lookup(command.name)
        if spec is None:
            return encode_error(f"ERR unknown command '{command.name}'")
        if not spec.accepts(len(command.args)):
            return encode_error(f"ERR wrong number of arguments for '{command.name}' command")

        res = spec.handler(self, command, writer)
        if asyncio.iscoroutine(res):
            return await res
        return res  # type: ignore[return-value]  # a handler returns bytes or a coroutine of bytes

    def handle_disconnect(self, writer: asyncio.StreamWriter) -> None:
        """Clean up state associated with a disconnected client."""
        self._pubsub.unsubscribe_all(writer)
        self._sessions.pop(writer, None)
