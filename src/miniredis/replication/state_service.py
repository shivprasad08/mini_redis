"""The replica's state RPCs: catch-up snapshots, Merkle anti-entropy sessions and
Chandy-Lamport markers (``ReplicaStateService``, a mixin of ``ReplicaServicer``). Moved out
of ``replicator.py`` (P5), unchanged."""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, NoReturn, Protocol

import grpc

from miniredis.logical_clock import LamportClock, log_lamport_event
from miniredis.merkle import bucket_of as merkle_bucket_of
from miniredis.merkle import expiry_ms as merkle_expiry_ms
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2
from miniredis.storage import Store

logger = logging.getLogger("miniredis.replication.replicator")  # same logger name as before the split


class _AbortingContext(Protocol):
    """Typing only: grpc.aio.ServicerContext.abort() always raises (grpcio has no type hints)."""

    async def abort(self, code: Any, details: str = ...) -> NoReturn: ...


# Merkle sessions served by ReplicaServicer (the repair client is in replication/sync.py).
MERKLE_SESSION_TTL_SECONDS = 30.0
MERKLE_MAX_SESSIONS = 8


class ReplicaStateService:
    """The state-transfer half of ``ReplicaServicer`` (which sets every attribute below)."""

    _store: Store
    _node_id: str
    _lamport_clock: LamportClock
    _progress: ReplicationProgress | None
    _ledger: Any
    _link_guard: Any
    _snapshot_manager: Any
    _txn_manager: Any
    _merkle_sessions: dict[str, dict[str, Any]]
    _role_provider: Callable[[], str] | None
    _current_epoch: int
    _applied_sequence: int

    if TYPE_CHECKING:

        def _fence_epoch(self) -> int: ...

        def _observe_term(self, term: int) -> None: ...

    async def SyncSnapshot(
        self,
        request: replication_pb2.SyncSnapshotRequest,
        context: grpc.aio.ServicerContext,
    ) -> replication_pb2.SyncSnapshotResponse:
        """Serve a point-in-time state snapshot to a catching-up replica."""
        del context
        recv_ts = await self._lamport_clock.receive(request.lamport_timestamp)
        log_lamport_event(
            timestamp=recv_ts,
            node_id=self._node_id,
            event_type="sync_snapshot_recv",
            message_id=request.requester_node_id or "unknown",
            description="received SyncSnapshot request",
        )
        self._observe_term(request.term)
        # Store contents and progress are read without an intervening await,
        # so the snapshot is a consistent (state, epoch, sequence) triple.
        snap = self._progress.snapshot() if self._progress is not None else None
        epoch = snap.epoch if snap is not None else self._current_epoch
        seq = snap.last_applied_sequence if snap is not None else self._applied_sequence
        digest = snap.history_digest if snap is not None else ""
        if self._role_provider is not None:
            role = self._role_provider()
        else:
            role = snap.role if snap is not None else "replica"
        term = self._fence_epoch()

        items = [
            replication_pb2.SnapshotItem(
                key=key.decode("utf-8", errors="replace"),
                value=value,
                expiry_deadline_ms=int(expires_at * 1000) if expires_at is not None else 0,
            )
            for key, value, expires_at in self._store.snapshot_items()
        ]
        watermarks = {
            key.decode("utf-8", errors="replace"): token
            for key, token in self._store.fencing_watermarks().items()
        }
        txn_states = self._txn_snapshot_states()  # same synchronous step as the state
        sessions = self._store.sessions.messages(replication_pb2)  # P6: and the session table
        session_clock_ms = self._store.sessions.clock_ms

        resp_ts = await self._lamport_clock.tick()
        log_lamport_event(
            timestamp=resp_ts,
            node_id=self._node_id,
            event_type="sync_snapshot_send",
            message_id=request.requester_node_id or "unknown",
            description="sent SyncSnapshot response",
        )
        return replication_pb2.SyncSnapshotResponse(
            node_id=self._node_id,
            epoch=epoch,
            sequence=seq,
            history_digest=digest,
            items=items,
            lamport_timestamp=resp_ts,
            role=role,
            fencing_watermarks=watermarks,
            ledger_head=self._ledger.head_hash if self._ledger is not None else "",
            txn_states=txn_states,
            log_epoch=snap.log_epoch if snap is not None else 0,
            log_sequence=snap.log_sequence if snap is not None else 0,
            term=term,
            sessions=sessions,
            session_clock_ms=session_clock_ms,
        )

    # ── Merkle anti-entropy (primary side) ───────────────────────────

    def _txn_snapshot_states(self) -> list:
        if self._txn_manager is None:
            return []
        return [
            replication_pb2.TxnSnapshotState(txid=txid, state=state, applied=applied)
            for txid, state, applied in self._txn_manager.snapshot_states()
        ]

    def _merkle_session(self, session_id: str) -> dict[str, Any] | None:
        now = time.monotonic()
        for sid in [
            s for s, v in self._merkle_sessions.items() if now - v["created"] > MERKLE_SESSION_TTL_SECONDS
        ]:
            self._merkle_sessions.pop(sid, None)
        return self._merkle_sessions.get(session_id)

    async def MerkleBegin(self, request, context) -> replication_pb2.MerkleBeginResponse:
        """Freeze this node's tree and keyspace at its current replication sequence."""
        del context
        await self._lamport_clock.receive(request.lamport_timestamp)
        self._observe_term(request.term)
        # No await from here to the end of the capture: tree hashes, keyspace copy,
        # epoch/sequence/digest and ledger head all describe the same sequence S.
        self._store.purge_expired()
        snap = self._progress.snapshot() if self._progress is not None else None
        role = (
            self._role_provider() if self._role_provider is not None else (snap.role if snap else "replica")
        )
        term = self._fence_epoch()
        hashes = self._store.merkle.hashes()
        data = {key: (value, merkle_expiry_ms(exp)) for key, value, exp in self._store.snapshot_items()}
        txn_states = self._txn_snapshot_states()
        sessions = self._store.sessions.messages(replication_pb2)
        session_id = uuid.uuid4().hex
        while len(self._merkle_sessions) >= MERKLE_MAX_SESSIONS:
            self._merkle_sessions.pop(next(iter(self._merkle_sessions)))
        self._merkle_sessions[session_id] = {
            "created": time.monotonic(),
            "hashes": hashes,
            "data": data,
            "buckets": None,
        }
        return replication_pb2.MerkleBeginResponse(
            session_id=session_id,
            node_id=self._node_id,
            role=role,
            epoch=snap.epoch if snap else self._current_epoch,
            sequence=snap.last_applied_sequence if snap else self._applied_sequence,
            history_digest=snap.history_digest if snap else "",
            ledger_head=self._ledger.head_hash if self._ledger is not None else "",
            root=hashes[0][0],
            fencing_watermarks={
                k.decode("utf-8", errors="replace"): t for k, t in self._store.fencing_watermarks().items()
            },
            lamport_timestamp=await self._lamport_clock.tick(),
            txn_states=txn_states,
            keyspace_bytes=sum(len(k) + len(v) for k, (v, _) in data.items()),
            key_count=len(data),
            log_epoch=snap.log_epoch if snap else 0,
            log_sequence=snap.log_sequence if snap else 0,
            term=term,
            sessions=sessions,
            session_clock_ms=self._store.sessions.clock_ms,
        )

    async def MerkleNodes(self, request, context: _AbortingContext) -> replication_pb2.MerkleNodesResponse:
        session = self._merkle_session(request.session_id)
        if session is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, "unknown or expired Merkle session")
        level = session["hashes"][request.level] if 0 <= request.level < len(session["hashes"]) else None
        if level is None or any(not 0 <= i < len(level) for i in request.indexes):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid tree level or index")
        return replication_pb2.MerkleNodesResponse(
            raw_hashes=[bytes.fromhex(level[i]) for i in request.indexes]
        )

    async def MerkleBucket(self, request, context: _AbortingContext) -> replication_pb2.MerkleBucketResponse:
        session = self._merkle_session(request.session_id)
        if session is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, "unknown or expired Merkle session")
        if session["buckets"] is None:
            grouped: dict[int, list] = {}
            for key, (value, deadline) in session["data"].items():
                grouped.setdefault(merkle_bucket_of(key), []).append((key, value, deadline))
            session["buckets"] = grouped
        out = []
        for bucket in request.buckets:
            items = [
                replication_pb2.SnapshotItem(raw_key=key, value=value, expiry_deadline_ms=deadline)
                for key, value, deadline in sorted(session["buckets"].get(bucket, []))
            ]
            out.append(replication_pb2.MerkleBucketEntries(bucket=bucket, items=items))
        return replication_pb2.MerkleBucketResponse(buckets=out)

    async def MerkleEnd(self, request, context) -> replication_pb2.MerkleEndAck:
        del context
        return replication_pb2.MerkleEndAck(
            ok=self._merkle_sessions.pop(request.session_id, None) is not None
        )

    # ── M17 Chandy-Lamport snapshot RPCs ─────────────────────────────

    async def SnapshotMarker(
        self,
        request: replication_pb2.SnapshotMarkerRequest,
        context: grpc.aio.ServicerContext,
    ) -> replication_pb2.SnapshotMarkerAck:
        del context
        recv_ts = await self._lamport_clock.receive(request.lamport_timestamp)
        log_lamport_event(
            timestamp=recv_ts,
            node_id=self._node_id,
            event_type="snapshot_marker_recv",
            message_id=f"{request.snapshot_id}:{request.sender_id}",
            description="received snapshot marker",
        )
        if self._link_guard is not None and not self._link_guard.accept(
            request.sender_id, request.link_incarnation, request.link_seq
        ):
            status = "out_of_order"
        elif self._snapshot_manager is None:
            status = "unsupported"
        else:
            status = await self._snapshot_manager.handle_marker(
                request.snapshot_id, request.initiator_id, request.sender_id, request.link_seq
            )
        return replication_pb2.SnapshotMarkerAck(
            status=status, lamport_timestamp=await self._lamport_clock.tick()
        )

    async def CollectSnapshot(
        self,
        request: replication_pb2.CollectSnapshotRequest,
        context: grpc.aio.ServicerContext,
    ) -> replication_pb2.CollectSnapshotResponse:
        del context
        await self._lamport_clock.receive(request.lamport_timestamp)
        if self._snapshot_manager is None:
            report = {"node_id": self._node_id, "status": "UNSUPPORTED", "errors": ["snapshots not enabled"]}
        else:
            from miniredis.snapshot import valid_snapshot_id

            if not valid_snapshot_id(request.snapshot_id):
                report = {"node_id": self._node_id, "status": "INVALID", "errors": ["invalid snapshot id"]}
            else:
                report = await self._snapshot_manager.collect_local(request.snapshot_id, int(request.wait_ms))
        return replication_pb2.CollectSnapshotResponse(
            snapshot_id=request.snapshot_id,
            node_id=self._node_id,
            status=report["status"],
            report_json=json.dumps(report),
            lamport_timestamp=await self._lamport_clock.tick(),
        )

    async def ReleaseSnapshot(
        self,
        request: replication_pb2.ReleaseSnapshotRequest,
        context: grpc.aio.ServicerContext,
    ) -> replication_pb2.ReleaseSnapshotAck:
        del context
        released = False
        if self._snapshot_manager is not None:
            released = self._snapshot_manager.release(request.snapshot_id)
        return replication_pb2.ReleaseSnapshotAck(released=released)
