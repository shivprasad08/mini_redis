"""The follower side of InstallSnapshot (P7, Raft section 7).

A leader streams its snapshot file's content (``state_snapshot_codec`` layout) in
chunks when a follower needs entries it compacted, or when the follower's store holds
entries its log lost (``NodeLog.needs_snapshot``). The first chunk carries the header.
The follower:

1. applies the term rule on the first chunk, and refuses while it is primary or
   halted, or while a global (Chandy-Lamport) snapshot records (``busy``: the leader
   retries: a whole new state now would change state outside any recorded channel);
2. collects the chunks in order (offsets must be contiguous; a broken stream is
   refused and the leader starts again from offset 0);
3. decides, under one lock (one install at a time): a snapshot whose last entry is
   already in its log is acknowledged and its later entries kept (Raft section 7); one at
   or below its applied position is refused with its commit position (never install
   older state over newer), unless its store needs a snapshot;
4. checks the content (checksum, decode) off the event loop, then installs:

   a. memory, in one synchronous step: the state machine (its own transactions
      merged in, ``StateMachine.restore(install=True)``) and the log, which restarts
      after the snapshot (``NodeLog.reset``); AppendEntries are refused until 4d;
   b. the merged state is written as this node's own snapshot (temp, fsync, rename,
      read back), anchored at the ledger's current record count N;
   c. in the same synchronous step as checking that nothing was appended since N (a
      transaction record, say: otherwise b is repeated), the ledger starts a new
      segment with a *reset* header at the snapshot's position and chain head; once
      it is durable, the older segments and snapshots are deleted;
   d. acknowledged with the snapshot's position.

A crash before the reset header is durable leaves the old ledger: the new snapshot
does not anchor in it (restart moves it aside) and the node restarts with its old
state; the leader sends the snapshot again. After it, restart restores the snapshot.
Nothing is acknowledged before both are durable. A failed write after step a halts
the node (fail-stop): memory would be ahead of a ledger that cannot follow it.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

import grpc

from miniredis import gc_freeze
from miniredis.ledger import ChainState, LedgerWriteError
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import Position
from miniredis.state_snapshot import SnapshotState
from miniredis.state_snapshot_codec import SnapshotFormatError, decode, split

logger = logging.getLogger(__name__)

CAPTURE_ATTEMPTS = 5  # step b is repeated if the ledger moved meanwhile, at most this often


def _decode(content: bytes) -> SnapshotState:
    checked, _ = split(content)  # the checksum (raises SnapshotFormatError)
    return decode(checked)


class Installer:
    """Installs a leader's snapshot into one node (its compactor's parts)."""

    def __init__(
        self,
        compactor: Any,
        reset_state: Callable[[Position], None],
        may_apply: Callable[[], bool],
        halt: Callable[[str], None],
    ) -> None:
        self.compactor = compactor
        self._reset_state = reset_state  # the servicer's position and the log (NodeLog.reset)
        self._may_apply = may_apply  # False while a global snapshot records
        self._halt = halt
        self._lock = asyncio.Lock()
        self.installed = 0

    def busy(self) -> bool:
        return not self._may_apply()

    async def install(self, position: Position, chain_head: str, content: bytes) -> tuple[bool, Position]:
        """(True, match) once installed or already held; (False, hint) if refused."""
        log = self.compactor.node_log
        async with self._lock:
            if self._stale(position):
                return self._answer(position)
            try:
                snap = await asyncio.to_thread(_decode, content)
            except SnapshotFormatError as exc:
                logger.warning(
                    "Node %s: refusing a snapshot at %s: %s", self.compactor.node_id, position, exc
                )
                return False, log.commit
            if snap.position != position or snap.chain_head != chain_head:
                return False, log.commit
            log.installing = True  # from here AppendEntries and this node's own snapshots wait
            try:
                await self.compactor.idle()  # its own snapshot finishes (and cuts) first
                if self._stale(position):  # the log may have moved during the awaits
                    return self._answer(position)
                self.compactor.machine.restore(snap, install=True)  # 4a: one synchronous step
                self._reset_state(position)
                log.needs_snapshot = False
                await self._persist(snap)
            finally:
                log.installing = False
            self.installed += 1
            logger.info("Node %s installed the leader's snapshot at %s", self.compactor.node_id, position)
            gc_freeze.after_load("a snapshot install", collect=False)  # P9 M2f: freeze only
            return True, position

    def _stale(self, position: Position) -> bool:
        log = self.compactor.node_log
        if log.needs_snapshot:
            return False
        return position <= log.applied or (log.log.contains(position) and position <= log.last())

    def _answer(self, position: Position) -> tuple[bool, Position]:
        log = self.compactor.node_log
        if log.log.contains(position) and position <= log.last():
            return True, position  # already held: the entries after it stay (Raft section 7)
        return False, log.commit  # older than this node's state: never installed

    async def _persist(self, snap: SnapshotState) -> None:
        """Steps 4b and 4c; halts the node on failure (memory is already installed)."""
        compactor, position = self.compactor, snap.position
        ledger, files = compactor.ledger, compactor.files
        try:
            for _ in range(CAPTURE_ATTEMPTS):
                records = ledger.chain_state.records if ledger is not None else 0
                merged = compactor.machine.capture(position, snap.chain_head, position, position)
                info = await files.write(merged, {"records": records, "keep_from": records + 1})
                if ledger is None:
                    break
                if ledger.chain_state.records == records:  # no await from here to the rotation
                    ledger.rotate(
                        reset=ChainState(
                            snap.chain_head, position[0], position[1], records, position, snap.chain_head
                        )
                    )
                    break
            else:
                raise OSError(f"the ledger kept moving during {CAPTURE_ATTEMPTS} attempts")
            if ledger is not None:
                await ledger.wait_written()  # the reset header is durable: the install is
                ledger.compact(records + 1)
        except (OSError, LedgerWriteError, SnapshotFormatError) as exc:
            reason = f"snapshot install at {position} not persisted: {exc}"
            self._halt(reason)
            raise LedgerWriteError(reason) from exc
        files.drop_others(position)
        compactor.adopt_installed(info)


class InstallSnapshotService:
    """The ``InstallSnapshot`` handler; mixed into ``ReplicaServicer`` (Raft only)."""

    _installer: Installer | None = None
    # Provided by ReplicaServicer:
    _lamport_clock: Any
    _role_provider: Any
    _node_id: str
    _node_log: Any

    def attach_installer(self, installer: Installer | None) -> None:
        self._installer = installer

    def _fence_epoch(self) -> int:  # pragma: no cover - ReplicaServicer's
        raise NotImplementedError

    def _notify_newer_epoch(self, epoch: int) -> None:  # pragma: no cover - ReplicaServicer's
        raise NotImplementedError

    async def _install_reply(
        self, success: bool, position: Position = (0, 0), busy: bool = False
    ) -> replication_pb2.InstallSnapshotReply:
        match, hint = (position, (0, 0)) if success else ((0, 0), position)
        return replication_pb2.InstallSnapshotReply(
            term=self._fence_epoch(),
            success=success,
            match_term=match[0],
            match_seq=match[1],
            hint_term=hint[0],
            hint_seq=hint[1],
            busy=busy,
            lamport_timestamp=await self._lamport_clock.tick(),
        )

    async def InstallSnapshot(
        self, request_iterator: Any, context: grpc.aio.ServicerContext
    ) -> replication_pb2.InstallSnapshotReply:
        del context
        installer, node_log = self._installer, self._node_log
        first: replication_pb2.InstallSnapshotChunk | None = None
        content = bytearray()
        async for chunk in request_iterator:
            if first is None:
                first = chunk
                await self._lamport_clock.receive(chunk.lamport_timestamp)
                if installer is None or node_log is None or node_log.halted:
                    return await self._install_reply(False)
                hint = node_log.commit
                if chunk.term < self._fence_epoch():
                    return await self._install_reply(False, hint)  # a deposed leader: it sees our term
                if chunk.term > self._fence_epoch():
                    self._notify_newer_epoch(chunk.term)
                if self._role_provider is not None and self._role_provider() == "primary":
                    self._notify_newer_epoch(chunk.term)
                    return await self._install_reply(False, hint)
                if installer.busy():
                    return await self._install_reply(False, hint, busy=True)
            elif (chunk.term, chunk.last_term, chunk.last_seq) != (
                first.term,
                first.last_term,
                first.last_seq,
            ):
                return await self._install_reply(False, node_log.commit)
            if chunk.offset != len(content) or len(content) + len(chunk.data) > first.content_bytes:
                return await self._install_reply(False, node_log.commit)  # out of order: start again
            content += chunk.data
        if first is None or installer is None or len(content) != first.content_bytes:
            return await self._install_reply(False, node_log.commit if node_log is not None else (0, 0))
        if first.term != self._fence_epoch():
            return await self._install_reply(False, node_log.commit)  # a newer term arrived meanwhile
        position = (first.last_term, first.last_seq)
        try:
            ok, at = await installer.install(position, first.chain_head, bytes(content))
        except LedgerWriteError:
            return await self._install_reply(False, node_log.commit)
        return await self._install_reply(ok, at)


__all__ = ["InstallSnapshotService", "Installer"]
