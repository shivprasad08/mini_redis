"""The follower side of Raft log replication (P5): the ``AppendEntries`` RPC.

A request carries the leader's term, the position its entries follow (``prev``),
the entries and the leader's commit position. A halted follower (fail-stop) refuses
it at once, as a crashed one would not answer. Otherwise the follower:

1. applies the term rule: a lower term is refused with this node's term (the
   sender steps down), a higher one is adopted (``on_newer_epoch``);
2. refuses while it is itself primary (two leaders: whichever is stale is fenced);
3. runs the consistency check and log repair (``NodeLog.accept``): if ``prev`` is
   not in its log the reply carries a hint (its commit position) for the leader's
   next try, otherwise the truncation of a conflicting suffix and the new entries are
   written to the ledger first, and only then does the log change: the commit moves
   to min(leader commit, last entry matched) and newly committed entries are
   applied, all in one synchronous step;
4. acknowledges only once its new entries are durable, with the position matched.

P7: entries the leader compacted come as a snapshot instead (``InstallSnapshot``,
``install_service``); while one is installed AppendEntries are refused. A follower
whose store holds entries its log lost (``NodeLog.needs_snapshot``: it led in async
mode and its early-applied entries were truncated) refuses them and says so in every
reply, so the leader sends it a snapshot. Heartbeats (``election/raft.py``) stay
separate: an empty AppendEntries only carries a commit advance.

Mixed into ``ReplicaServicer``; uses its clock, link guard, role and term hooks.
"""

from __future__ import annotations

import logging
import time
from typing import Any

import grpc

from miniredis.ledger import LedgerWriteError
from miniredis.replication.node_log import NodeLog, Write
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import Entry, LogSafetyError, Position

logger = logging.getLogger(__name__)


def entry_to_proto(entry: Entry) -> replication_pb2.LogEntry:
    write: Write = entry.data
    return replication_pb2.LogEntry(
        term=entry.term,
        seq=entry.seq,
        op_type=write.op,
        key=write.key,
        value=write.value,
        ttl_seconds=write.ttl_seconds,
        expiry_deadline_ms=write.expiry_deadline_ms,
        fencing_token=write.fencing_token,
        ts_ms=write.ts_ms,
    )


def entry_from_proto(message: replication_pb2.LogEntry) -> Entry:
    write = Write(
        message.op_type,
        bytes(message.key),
        bytes(message.value),
        message.ttl_seconds,
        message.expiry_deadline_ms,
        message.fencing_token,
        message.ts_ms,
    )
    return Entry(message.term, message.seq, write)


class AppendEntriesService:
    """The ``AppendEntries`` handler; needs ``attach_node_log`` (Raft mode only)."""

    _node_log: NodeLog | None = None
    # Provided by ReplicaServicer:
    _lamport_clock: Any
    _link_guard: Any
    _role_provider: Any
    _snapshot_manager: Any
    _node_id: str

    def attach_node_log(self, node_log: NodeLog | None) -> None:
        self._node_log = node_log

    def _fence_epoch(self) -> int:  # pragma: no cover - ReplicaServicer's
        raise NotImplementedError

    def _notify_newer_epoch(self, epoch: int) -> None:  # pragma: no cover - ReplicaServicer's
        raise NotImplementedError

    async def _append_reply(
        self, success: bool, match: Position = (0, 0), hint: Position = (0, 0)
    ) -> replication_pb2.AppendEntriesReply:
        return replication_pb2.AppendEntriesReply(
            term=self._fence_epoch(),
            success=success,
            match_term=match[0],
            match_seq=match[1],
            hint_term=hint[0],
            hint_seq=hint[1],
            lamport_timestamp=await self._lamport_clock.tick(),
            needs_snapshot=self._node_log is not None and self._node_log.needs_snapshot,
        )

    async def AppendEntries(
        self,
        request: replication_pb2.AppendEntriesRequest,
        context: grpc.aio.ServicerContext,
    ) -> replication_pb2.AppendEntriesReply:
        del context
        await self._lamport_clock.receive(request.lamport_timestamp)
        node_log = self._node_log
        if node_log is None:
            return await self._append_reply(False)  # not replicating through the log
        hint = node_log.commit
        if node_log.halted:
            # Fail-stop: behaves as crashed. Its log may be ahead of its disk, so it
            # must not match (or count toward) anything until a restart replays the disk.
            return await self._append_reply(False, hint=hint)
        if self._link_guard is not None and not self._link_guard.accept(
            request.sender_id, request.link_incarnation, request.link_seq
        ):
            return await self._append_reply(False, hint=hint)  # a late delivery its sender gave up on
        if request.term < self._fence_epoch():
            return await self._append_reply(False, hint=hint)  # a deposed leader: it sees our term
        if request.term > self._fence_epoch():
            self._notify_newer_epoch(request.term)
        if self._role_provider is not None and self._role_provider() == "primary":
            logger.warning(
                "Primary %s refusing AppendEntries from %s (term %s)",
                self._node_id,
                request.leader_id,
                request.term,
            )
            self._notify_newer_epoch(request.term)
            return await self._append_reply(False, hint=hint)
        if node_log.needs_snapshot or node_log.installing:
            # P7: a snapshot will replace this log (and the store). Refused, not a term
            # change: the leader sends the snapshot, then AppendEntries again.
            return await self._append_reply(False, hint=hint)

        prev = (request.prev_term, request.prev_seq)
        entries = [entry_from_proto(e) for e in request.entries]
        try:
            result, _record = node_log.accept(prev, entries, (request.commit_term, request.commit_seq))
            applied = node_log.apply_committed()
            if result.success:  # P6 stale reads: caught up once the leader's commit is applied
                node_log.heard((request.commit_term, request.commit_seq), time.monotonic())
        except LogSafetyError:
            logger.exception("Node %s refusing AppendEntries from %s", self._node_id, request.leader_id)
            return await self._append_reply(False, hint=node_log.commit)
        except LedgerWriteError as exc:
            logger.error(
                "Node %s could not persist entries from %s: %s", self._node_id, request.leader_id, exc
            )
            return await self._append_reply(False, hint=node_log.commit)
        if self._snapshot_manager is not None:
            # M17: the entries this message caused to be applied (its commit), recorded
            # in the same synchronous step as the apply: the state change it delivered.
            self._snapshot_manager.on_channel_delivery(request.sender_id or "unknown", request.link_seq)
            for entry in applied:
                write = entry.data
                self._snapshot_manager.on_channel_message(
                    request.sender_id or "unknown",
                    {
                        "type": "AppendEntries",
                        "link_seq": request.link_seq,
                        "epoch": entry.term,
                        "sequence": entry.seq,
                        "op": write.op,
                        "key": write.key.decode("utf-8", errors="replace"),
                        "value": write.value.decode("utf-8", errors="replace"),
                        "deadline_ms": write.expiry_deadline_ms,
                        "fencing_token": write.fencing_token,
                    },
                )
        if not result.success:
            return await self._append_reply(False, hint=result.hint)
        ledger = getattr(self, "_ledger", None)
        if ledger is not None:
            try:
                # An acknowledged log survives a crash: every record that changed it (this
                # request's entries or truncation, and those of entries it only matched, e.g.
                # a resent request) is durable first (P9 b). A truncation acknowledged before
                # its record is durable could bring deleted entries back after a crash. Commit
                # markers are not waited for.
                await ledger.wait_log_durable()
            except LedgerWriteError as exc:
                logger.error(
                    "Node %s: entries from %s not durable: %s", self._node_id, request.leader_id, exc
                )
                return await self._append_reply(False, hint=node_log.commit)
        return await self._append_reply(True, match=result.match)


__all__ = ["AppendEntriesService", "entry_from_proto", "entry_to_proto"]
