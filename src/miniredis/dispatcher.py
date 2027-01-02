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
* ``SESSION OPEN``             → bulk string client id (P6 client sessions, Raft log only)
* ``REQ id seq ack SET|DEL|EXPIRE ...`` → the wrapped command's reply, applied at most once
* ``DEBUG CORRUPT key value`` / ``DEBUG DROP key`` → change only the local store (no replication,
  no ledger record); only with ``--enable-debug-commands`` (demo of anti-entropy repair)

Keys locked by a prepared, undecided transaction refuse GET/EXISTS and every
write with ``-ERR key ... is locked by transaction <txid>``; keys a committed
transaction locks until it is applied here, with ``-TRYAGAIN key ... is committed by
transaction <txid> and not applied on this node yet``.
* anything else                → ``-ERR unknown command '<name>'``

Commit path (M17/M20)
─────────────────────
Every mutating command goes through :class:`miniredis.write_path.WritePath`,
which runs the critical section under ``commit_lock``: authorization re-check →
sequence allocation and send to replicas → write-ahead ledger append → store
mutation → progress record, then waits (outside the lock) for the ledger's
durability rule. Command handlers live in :mod:`miniredis.commands`.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

from miniredis.cluster import WriteAdmissionGate
from miniredis.commands import TXN_CONTROL_COMMANDS, lookup
from miniredis.commands.txn import TxnSession, queue_command
from miniredis.protocol import (
    Command,
    encode_array,
    encode_bulk_string,
    encode_error,
)
from miniredis.pubsub import PubSub
from miniredis.redirect import not_applied_yet
from miniredis.replication.replicator import Replicator
from miniredis.storage import Store
from miniredis.write_path import WriteIntent, WritePath

logger = logging.getLogger(__name__)

# P6: the data reads that wait for the read barrier (linearizable unless READMODE STALE);
# their arguments are keys.
READ_BARRIER_COMMANDS = frozenset({"GET", "EXISTS"})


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
        self._write_path = WritePath(replicator, writes_enabled, write_gate, progress)
        self._write_path.store = store
        if clock is not None:
            self._write_path.wall_clock = clock  # client session entries' at_ms (P6)
        self._clock = clock
        self._lock_manager = lock_manager
        self._snapshot_manager = None  # SnapshotManager | None (M17)
        self._status_provider = None  # Callable[[], dict] | None (M24 ROLE)
        self._members_provider = None  # Callable[[], dict] | None (gossip membership)
        self._leave_handler = None  # async Callable[[], (ok, error)] | None
        self._txn: Any = None  # TxnManager | None (2PC transactions)
        self._merkle_report = None  # Callable[[], dict] | None
        self._repair_runner = None  # async Callable[[], (ok, dict)] | None
        self._debug_commands = False
        self._sessions: dict[object, TxnSession] = {}
        self._disabled: frozenset[str] = frozenset()  # see miniredis.lab_mode
        self._reads: Any = None  # RaftReads | None (P6): the barrier before a linearizable read
        self._stale: dict[object, float] = {}  # P6 READMODE STALE: connection -> bound in ms
        self.halted: str | None = None  # fail-stop: the error for every command (miniredis.fail_stop)

    def set_replicator(self, replicator: Replicator | None) -> None:
        """Swap the replication backend at runtime."""
        self._write_path.replicator = replicator

    @property
    def replicator(self) -> Replicator | None:
        return self._write_path.replicator

    def detach_replicator(self) -> Replicator | None:
        """Give up the write path in one synchronous step (step-down, lost majority,
        shutdown): no write is accepted after this, nothing new reaches the replicator.
        Returns it for the caller to close."""
        self._write_path.set_writes_enabled(False)
        replicator = self._write_path.replicator
        self._write_path.replicator = None
        return replicator

    def halt(self, error: str) -> None:
        """Refuse every later command with *error* (ROLE excepted) until restart."""
        self.halted = error

    def set_writes_enabled(self, enabled: bool) -> None:
        """Toggle whether client write commands are accepted."""
        self._write_path.set_writes_enabled(enabled)

    @property
    def writes_enabled(self) -> bool:
        """Return whether client write commands are currently permitted."""
        return self._write_path.writes_enabled

    def set_progress(self, progress) -> None:
        """Attach or replace the shared progress tracker."""
        self._write_path.progress = progress

    def set_lock_manager(self, lock_manager) -> None:
        """Attach or replace the lock manager for M16."""
        self._lock_manager = lock_manager

    @property
    def write_gate(self) -> WriteAdmissionGate:
        return self._write_path.write_gate

    @property
    def commit_lock(self) -> asyncio.Lock:
        """Held while a write is sequenced, sent, logged and applied (the WritePath lock)."""
        return self._write_path.lock

    @property
    def write_path(self) -> WritePath:
        return self._write_path

    def set_ledger(self, ledger) -> None:
        self._write_path.ledger = ledger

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
                if self._txn.committed_holder(key) is not None:
                    return encode_error(not_applied_yet(key, holder, "this node"))
                return encode_error(
                    f"ERR key '{key.decode('utf-8', errors='replace')}' is locked by transaction {holder} "
                    "(prepared, waiting for its decision)"
                )
        return None

    async def apply_transaction(self, txn) -> list[int]:
        """Apply a committed transaction as ONE entry of the replication sequence."""
        from miniredis.txn.manager import TxnUncertain
        from miniredis.txn.ops import encode_ops

        intent = WriteIntent("TXN", txn.txid.encode("utf-8"), encode_ops(txn.ops))
        return await self._write_path.commit_ordered(
            intent,
            apply=lambda: self._store.apply_ops(txn.ops),
            after_progress=lambda: self._txn.on_applied(txn.txid, txn.ops),
            uncertain=TxnUncertain,
        )

    def set_disabled_commands(self, names: frozenset[str]) -> None:
        """Commands that answer ``-ERR command disabled (enable lab_mode)``."""
        self._disabled = names

    def set_read_guard(self, guard) -> None:
        """Called before every command (Raft: a leader whose lease ended steps down first)."""
        self._read_guard = guard

    def set_reads(self, reads) -> None:
        """P6: GET and EXISTS wait for ``reads.barrier`` (linearizable reads)."""
        self._reads = reads

    @property
    def reads(self):  # RaftReads | None
        return self._reads

    def read_mode(self, writer: object) -> float | None:
        """This connection's stale-read bound in ms; None: linearizable (the default)."""
        return self._stale.get(writer)

    def set_read_mode(self, writer: object, stale_max_ms: float | None) -> None:
        if stale_max_ms is None:
            self._stale.pop(writer, None)
        else:
            self._stale[writer] = stale_max_ms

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
        return self._write_path.progress

    @property
    def ledger(self):  # WriteLedger | None
        return self._write_path.ledger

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

    # ── public entry points ─────────────────────────────────────────

    async def handle_command(self, command: Command, writer: asyncio.StreamWriter) -> bytes:
        """Execute *command* and return the RESP-encoded response bytes.
        Takes the connection's *writer* to register subscriptions.
        """
        if self.halted is not None and command.name.upper() != "ROLE":
            return encode_error(self.halted)
        session = self._sessions.get(writer)
        if session is not None and session.queue is not None and command.name not in TXN_CONTROL_COMMANDS:
            return queue_command(session, session.queue, command)

        guard = getattr(self, "_read_guard", None)
        if guard is not None:
            guard()
        spec = lookup(command.name)
        if spec is None:
            return encode_error(f"ERR unknown command '{command.name}'")
        if spec.name in self._disabled:
            from miniredis.lab_mode import DISABLED_ERROR

            return encode_error(DISABLED_ERROR)
        if not spec.accepts(len(command.args)):
            return encode_error(f"ERR wrong number of arguments for '{command.name}' command")
        # A read of a key a prepared transaction locks returns only that error: no data,
        # so it needs no barrier (and a participant answers it during an election too).
        if self._reads is not None and spec.name in READ_BARRIER_COMMANDS and not self.locked(*command.args):
            refusal = await self._reads.barrier(self._stale.get(writer))
            if refusal is not None:
                return encode_error(refusal)

        res = spec.handler(self, command, writer)
        if asyncio.iscoroutine(res):
            return await res
        return res  # type: ignore[return-value]  # a handler returns bytes or a coroutine of bytes

    def handle_disconnect(self, writer: asyncio.StreamWriter) -> None:
        """Clean up state associated with a disconnected client."""
        self._pubsub.unsubscribe_all(writer)
        self._sessions.pop(writer, None)
        self._stale.pop(writer, None)
