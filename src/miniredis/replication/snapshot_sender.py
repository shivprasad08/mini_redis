"""The leader side of InstallSnapshot (P7, Raft section 7): mixed into ``LogReplicator``.

A follower's sender streams a snapshot instead of AppendEntries when the follower's
next position is no longer in the leader's log (compacted, or before the base a
restart left), or when the follower answered ``needs_snapshot`` (its store holds
entries its log lost). The snapshot is the compactor's latest confirmed one, if it
covers the log's base; otherwise the compactor takes one and the sender retries.

The snapshot is pinned for the whole stream: compaction deletes it only once the
stream ended (``SnapshotFiles.pin``). Chunks are read off the event loop, 1 MiB each
(gRPC's message limit is 4 MB). Any failure ends the stream: the next attempt starts
again from offset 0 (no resume). Before streaming, the follower's match drops to at
most the snapshot's position (an install drops the entries after it).
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable
from typing import Any

from miniredis.links import NotSent
from miniredis.logical_clock import LamportClock
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import ORIGIN, Position

logger = logging.getLogger(__name__)

STREAM_BASE_TIMEOUT_S = 10.0
STREAM_BYTES_PER_S = 8 * 1024 * 1024  # the slowest rate a stream may take before it times out


class SnapshotSender:
    # Provided by LogReplicator / Replicator:
    node_log: Any
    snapshots: Any  # compaction.Compactor | None
    _epoch: int
    _node_id: str
    _closed: bool
    _lamport_clock: LamportClock
    _rpc_filter: Callable[[str, str], bool] | None
    _stubs: list[Any]
    _targets: list[str]
    _senders: dict[str, Any]
    _next: dict[str, Position]
    _match: dict[str, Position]
    _target_to_node_id: dict[str, str]
    _on_higher_epoch: Callable[[int], object] | None
    _snapshot_needed: set[str]
    snapshots_sent: int

    def _advance(self) -> None:  # pragma: no cover - LogReplicator's
        raise NotImplementedError

    def _needs_snapshot(self, target: str, prev: Position) -> bool:
        return target in self._snapshot_needed or not self.node_log.log.contains(prev)

    async def _send_snapshot(self, target: str) -> bool:
        """One InstallSnapshot stream to *target*; False after a failure (retry later)."""
        source = self.snapshots
        info = source.snapshot_for_follower() if source is not None else None
        if info is None:
            return False  # none covers the log's base yet: the compactor is taking one
        node = self._target_to_node_id.get(target, target)
        self._match[node] = min(self._match.get(node, ORIGIN), info.position)
        source.files.pin(info.position)
        try:
            reply = await self._stream(target, info)
        except NotSent as exc:
            logger.debug("InstallSnapshot to %s not sent: %s", target, exc)
            return False
        except Exception as exc:  # broken stream, timeout, unreadable file: start again later
            logger.warning("InstallSnapshot to %s failed: %s", target, exc)
            return False
        finally:
            source.files.unpin(info.position)
        await self._lamport_clock.receive(reply.lamport_timestamp)
        if reply.term > self._epoch:
            if self._on_higher_epoch is not None:
                self._on_higher_epoch(reply.term)
            self._closed = True
            return False
        if self._closed or target not in self._senders:
            return False
        if reply.success:
            match = (reply.match_term, reply.match_seq)
            self._snapshot_needed.discard(target)
            self._next[target] = match
            self._match[node] = match
            self.snapshots_sent += 1
            logger.info("Node %s installed its snapshot at %s on %s", self._node_id, match, target)
            self._advance()
            return True
        if reply.busy:
            return False  # a global snapshot is recording there: retry
        hint = (reply.hint_term, reply.hint_seq)  # it already holds newer state: continue from it
        self._next[target] = hint
        return self.node_log.log.contains(hint)

    async def _stream(self, target: str, info: Any) -> replication_pb2.InstallSnapshotReply:
        if self._rpc_filter is not None and not self._rpc_filter("InstallSnapshot", target):
            raise NotSent("partitioned")
        stub = self._stubs[self._targets.index(target)]
        term, leader, files = self._epoch, self._node_id, self.snapshots.files
        timestamp = await self._lamport_clock.tick()

        async def chunks() -> AsyncIterator[replication_pb2.InstallSnapshotChunk]:
            offset = 0
            async for piece in files.chunks(info):
                yield replication_pb2.InstallSnapshotChunk(
                    term=term,
                    leader_id=leader,
                    last_term=info.position[0],
                    last_seq=info.position[1],
                    chain_head=info.chain_head,
                    content_bytes=info.content_bytes,
                    offset=offset,
                    data=piece,
                    lamport_timestamp=timestamp,
                )
                offset += len(piece)

        timeout = STREAM_BASE_TIMEOUT_S + info.content_bytes / STREAM_BYTES_PER_S
        reply: replication_pb2.InstallSnapshotReply = await stub.InstallSnapshot(chunks(), timeout=timeout)
        return reply


__all__ = ["SnapshotSender"]
