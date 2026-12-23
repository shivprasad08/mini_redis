"""
Internal node-to-node replication module for mini-redis.

This module uses gRPC for propagating writes from a primary node to
its replicas. This is distinct from the client-facing TCP protocol.

Roles:
- ReplicaServicer: Runs on a replica node, receiving writes and applying
    them to the local Store.
- Replicator: Runs on a primary node, holding gRPC channels to all
    replicas and fanning out writes either asynchronously or with a
    quorum requirement.

Async Mode Thesis Note:
The Replicator's legacy ``propagate`` path remains fire-and-forget.
Quorum mode adds a synchronous write path that waits for enough
replica acknowledgements before the primary is allowed to apply the
write locally.

M15 additions:
- ReplicaServicer accepts an optional ReplicationProgress tracker and
  records every successfully applied write into it.
- Replicator accepts an optional ReplicationProgress tracker for the
  primary node and records applied writes after quorum/async success.
- A new GetProgress RPC is handled by ReplicaServicer so the primary
  can query each replica's progress.
- Replicator.collect_progress() queries all replicas concurrently and
  returns their ProgressResponse objects.

Leadership fencing (safe rejoin):
- ReplicaServicer fences writes against the highest epoch this node has
  accepted (from replicated writes *or* a coordinator announcement), so a
  deposed primary cannot keep mutating replicas that already follow a newer
  leader. A node that is itself primary never applies replicated writes.
- Rejections carry the newer epoch back in the Ack; Replicator reports it
  through ``on_higher_epoch`` so the election layer can step down.
- sync_state_from_primary() restores a full leader snapshot, used when a
  node rejoins, after a sequence gap, or before a new leader starts serving.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
import uuid
from collections.abc import Callable
from typing import Any, Literal, NoReturn, Protocol

import grpc

from miniredis.cluster import WriteAdmissionGate, majority_count
from miniredis.ledger import LedgerWriteError
from miniredis.logical_clock import LamportClock, log_lamport_event
from miniredis.merkle import bucket_of as merkle_bucket_of
from miniredis.merkle import expiry_ms as merkle_expiry_ms
from miniredis.peer_channel import close_peer_channels, dropped_closes, open_peer_channel
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc
from miniredis.storage import Store

logger = logging.getLogger(__name__)


class _AbortingContext(Protocol):
    """Typing only: grpc.aio.ServicerContext.abort() always raises (grpcio has no type hints)."""

    async def abort(self, code: Any, details: str = ...) -> NoReturn: ...


# Default timeout for GetProgress RPCs (seconds).
_PROGRESS_RPC_TIMEOUT = 2.0


class ReplicaServicer(replication_pb2_grpc.ReplicationServiceServicer):
    """gRPC Servicer for the replica role."""

    def __init__(
        self,
        store: Store,
        node_id: str = "",
        lamport_clock: LamportClock | None = None,
        progress: ReplicationProgress | None = None,
        primary_id_provider: Callable[[], str] | None = None,
        role_provider: Callable[[], str] | None = None,
        on_newer_epoch: Callable[[int], object] | None = None,
        ledger: Any | None = None,
        link_guard: Any | None = None,
        term_provider: Callable[[], int] | None = None,
    ) -> None:
        self._store = store
        self._term_provider = term_provider  # the node's current term (P4 term rule)
        self._ledger = ledger  # WriteLedger | None (M20)
        self._link_guard = link_guard  # LinkGuard | None (M17 FIFO links)
        self._snapshot_manager: Any | None = None  # SnapshotManager | None (M17)
        self._txn_manager: Any | None = None  # TxnManager | None (2PC)
        self._merkle_sessions: dict[str, dict[str, Any]] = {}  # frozen views for anti-entropy
        self._current_epoch = 0
        self._applied_sequence = 0
        self._node_id = node_id or "replica"
        self._lamport_clock = lamport_clock or LamportClock()
        self._progress = progress
        self._primary_id_provider = primary_id_provider
        self._role_provider = role_provider
        self._on_newer_epoch = on_newer_epoch

    def attach_snapshot_manager(self, manager: Any | None) -> None:
        self._snapshot_manager = manager

    def attach_txn_manager(self, manager: Any | None) -> None:
        self._txn_manager = manager

    def reset_state(self, epoch: int, sequence: int) -> None:
        """Reset servicer epoch and sequence after catching up state."""
        self._current_epoch = epoch
        self._applied_sequence = sequence

    def _fence_epoch(self) -> int:
        """Highest leadership epoch this node has accepted.

        A coordinator announcement advances the progress tracker before the
        new leader's first write arrives, so both sources are consulted.
        """
        progress_epoch = self._progress.epoch if self._progress is not None else 0
        term = self._term_provider() if self._term_provider is not None else 0
        return max(self._current_epoch, progress_epoch, term)

    def _observe_term(self, term: int) -> None:
        """The term rule (P4): every request carries its sender's term; a higher one
        is adopted (and persisted) and a leader seeing it steps down."""
        if term > self._fence_epoch():
            self._notify_newer_epoch(term)

    def _history_continues(self, request: replication_pb2.WriteOp) -> bool:
        """A Raft leader's first write of its term names the log position its term
        continues (``prev_*``). A replica whose last applied write is elsewhere must
        not apply it on top: its history differs, so it re-syncs from the leader.
        (term, 0) is a snapshot of that leader taken before its first write."""
        if not request.history_check or request.sequence != 1 or self._progress is None:
            return True
        local = self._progress.log_position()
        return local in ((request.prev_epoch, request.prev_sequence), (request.epoch, 0))

    def _notify_newer_epoch(self, epoch: int) -> None:
        if self._on_newer_epoch is None:
            return
        try:
            self._on_newer_epoch(epoch)
        except Exception:
            logger.exception("on_newer_epoch callback failed")

    async def ReplicateWrite(
        self,
        request: replication_pb2.WriteOp,
        context: grpc.aio.ServicerContext,
    ) -> replication_pb2.Ack:
        logger.info(
            f"[gRPC IN] ReplicateWrite received — op={request.op_type} "
            f"key={request.key!r} seq={request.sequence} from peer={context.peer()}"
        )
        recv_ts = await self._lamport_clock.receive(request.lamport_timestamp)
        log_lamport_event(
            timestamp=recv_ts,
            node_id=self._node_id,
            event_type="replication_recv",
            message_id=f"{request.epoch}:{request.sequence}",
            description=f"received {request.op_type}",
        )

        if self._link_guard is not None and not self._link_guard.accept(
            request.sender_id, request.link_incarnation, request.link_seq
        ):
            # Late delivery of a message its sender already gave up on: applying
            # it now would break per-channel FIFO order.
            return replication_pb2.Ack(
                success=False,
                applied_sequence=self._applied_sequence,
                epoch=self._fence_epoch(),
                lamport_timestamp=await self._lamport_clock.tick(),
            )

        if self._role_provider is not None and self._role_provider() == "primary":
            # A primary's store is only mutated by its own client writes. Being
            # replicated to means another node also believes it leads; report
            # the sender's epoch so whichever side is stale gets fenced.
            logger.warning(
                "Primary %s rejecting replicated write from a competing leader (epoch %s)",
                self._node_id,
                request.epoch,
            )
            self._notify_newer_epoch(request.epoch)
            return replication_pb2.Ack(
                success=False,
                applied_sequence=self._applied_sequence,
                epoch=self._fence_epoch(),
                lamport_timestamp=await self._lamport_clock.tick(),
            )

        fence_epoch = self._fence_epoch()
        if request.epoch < fence_epoch:
            logger.warning(
                "Rejecting obsolete replication epoch %s; current epoch is %s",
                request.epoch,
                fence_epoch,
            )
            return replication_pb2.Ack(
                success=False,
                applied_sequence=self._applied_sequence,
                epoch=fence_epoch,
                lamport_timestamp=await self._lamport_clock.tick(),
            )

        if request.epoch > fence_epoch:
            # Writes from a leader we have not been told about yet: the epoch
            # is newer, so the sender is not stale. Ask the leadership layer
            # to confirm and formally follow that leader.
            self._notify_newer_epoch(request.epoch)

        if request.epoch > self._current_epoch and not self._history_continues(request):
            logger.warning(
                "Replica %s refusing the first write of term %s: it continues (%s, %s), this node is at %s",
                self._node_id,
                request.epoch,
                request.prev_epoch,
                request.prev_sequence,
                self._progress.log_position() if self._progress is not None else None,
            )
            if self._progress is not None:
                self._progress.record_history_mismatch()
            return replication_pb2.Ack(
                success=False,
                applied_sequence=self._applied_sequence,
                epoch=self._fence_epoch(),
                lamport_timestamp=await self._lamport_clock.tick(),
            )

        if request.epoch > self._current_epoch:
            # A coordinator announcement establishes the new epoch before
            # writes arrive. Reset only the per-epoch sequence, never the epoch.
            self._current_epoch = request.epoch
            self._applied_sequence = 0
            if self._progress is not None:
                self._progress.advance_epoch(request.epoch)

        if request.sequence <= self._applied_sequence:
            logger.warning(
                "Rejecting duplicate replication write: epoch=%s sequence=%s; "
                "already applied through sequence %s",
                request.epoch,
                request.sequence,
                self._applied_sequence,
            )
            return replication_pb2.Ack(
                success=False,
                applied_sequence=self._applied_sequence,
                epoch=self._current_epoch,
                lamport_timestamp=await self._lamport_clock.tick(),
            )

        if request.sequence != self._applied_sequence + 1:
            logger.warning(
                "Rejecting replication sequence gap: epoch=%s got=%s expected=%s",
                request.epoch,
                request.sequence,
                self._applied_sequence + 1,
            )
            # Record the gap in the progress tracker.
            if self._progress is not None:
                self._progress.record_gap(
                    epoch=request.epoch,
                    expected_sequence=self._applied_sequence + 1,
                    observed_sequence=request.sequence,
                )
            return replication_pb2.Ack(
                success=False,
                applied_sequence=self._applied_sequence,
                epoch=self._current_epoch,
                lamport_timestamp=await self._lamport_clock.tick(),
            )

        op_type = request.op_type.upper()
        key = request.key.encode("utf-8")

        expires_at = request.expiry_deadline_ms / 1000.0 if request.expiry_deadline_ms > 0 else None
        fencing_tok = getattr(request, "fencing_token", "")

        record = None
        if self._ledger is not None and op_type in ("SET", "DEL", "EXPIRE", "TXN"):
            # Write-ahead: persist before mutating the store, with no await in
            # between, so the log and the store never disagree.
            try:
                record = self._ledger.append_op(
                    epoch=request.epoch,
                    seq=request.sequence,
                    op=op_type,
                    key=key,
                    value=request.value,
                    ttl_seconds=request.ttl_seconds,
                    deadline_ms=request.expiry_deadline_ms,
                    token=fencing_tok,
                )
            except LedgerWriteError as exc:
                logger.error("Replica %s could not persist seq %s: %s", self._node_id, request.sequence, exc)
                return replication_pb2.Ack(
                    success=False,
                    applied_sequence=self._applied_sequence,
                    epoch=self._current_epoch,
                    lamport_timestamp=await self._lamport_clock.tick(),
                )

        if op_type == "SET":
            ttl = request.ttl_seconds if request.ttl_seconds > 0 else None
            if fencing_tok:
                try:
                    self._store.fenced_set(
                        key, request.value, fencing_tok, ttl_seconds=ttl, expires_at=expires_at
                    )
                except Exception as exc:
                    logger.warning("Replica rejected stale fencing token %s: %s", fencing_tok, exc)
            else:
                self._store.set(key, request.value, ttl_seconds=ttl, expires_at=expires_at)
        elif op_type == "DEL":
            self._store.delete(key)
        elif op_type == "EXPIRE":
            if expires_at is not None:
                self._store.expire_at(key, expires_at)
            else:
                self._store.expire(key, request.ttl_seconds)
        elif op_type == "TXN":
            # A committed 2PC transaction: all of its operations in one step.
            from miniredis.txn.ops import decode_ops

            txn_ops = decode_ops(request.value)
            self._store.apply_ops(txn_ops)
            if self._txn_manager is not None:
                self._txn_manager.on_applied(request.key, txn_ops)
        else:
            logger.error(f"Unknown operation type received: {op_type}")
            # Unknown operations do not advance progress.
            return replication_pb2.Ack(
                success=False,
                applied_sequence=self._applied_sequence,
                epoch=self._current_epoch,
                lamport_timestamp=await self._lamport_clock.tick(),
            )

        self._applied_sequence = request.sequence

        # Record the applied write in the shared progress tracker.
        if self._progress is not None:
            self._progress.record_applied(
                epoch=request.epoch,
                sequence=request.sequence,
                op_type=request.op_type,
                key=request.key,
                value=request.value,
                ttl_seconds=request.ttl_seconds,
                expiry_deadline_ms=request.expiry_deadline_ms,
            )

        # M17: an applied message on channel sender -> this node, recorded in the
        # same synchronous step as the apply.
        if self._snapshot_manager is not None:
            self._snapshot_manager.on_channel_message(
                request.sender_id or "unknown",
                {
                    "type": "ReplicateWrite",
                    "link_seq": request.link_seq,
                    "epoch": request.epoch,
                    "sequence": request.sequence,
                    "op": op_type,
                    "key": request.key,
                    "value": request.value.decode("utf-8", errors="replace"),
                    "deadline_ms": request.expiry_deadline_ms,
                    "fencing_token": fencing_tok,
                },
            )

        if record is not None and self._ledger is not None:
            # Acknowledge only once the configured durability rule is met.
            try:
                await self._ledger.wait_durable(record)
            except LedgerWriteError as exc:
                logger.error(
                    "Replica %s: seq %s applied but not durable: %s", self._node_id, request.sequence, exc
                )
                return replication_pb2.Ack(
                    success=False,
                    applied_sequence=self._applied_sequence,
                    epoch=self._current_epoch,
                    lamport_timestamp=await self._lamport_clock.tick(),
                )

        logger.info(
            f"[gRPC OUT] Sending Ack — success=True epoch={self._current_epoch} "
            f"applied_sequence={self._applied_sequence}"
        )

        ack_ts = await self._lamport_clock.tick()
        log_lamport_event(
            timestamp=ack_ts,
            node_id=self._node_id,
            event_type="replication_ack_send",
            message_id=f"{self._current_epoch}:{self._applied_sequence}",
            description="sent replication ack",
        )
        return replication_pb2.Ack(
            success=True,
            applied_sequence=self._applied_sequence,
            epoch=self._current_epoch,
            lamport_timestamp=ack_ts,
        )

    async def GetProgress(
        self,
        request: replication_pb2.ProgressRequest,
        context: grpc.aio.ServicerContext,
    ) -> replication_pb2.ProgressResponse:
        """Return a snapshot of this node's replication progress."""
        recv_ts = await self._lamport_clock.receive(request.lamport_timestamp)
        log_lamport_event(
            timestamp=recv_ts,
            node_id=self._node_id,
            event_type="progress_request_recv",
            message_id=request.requester_node_id,
            description="received GetProgress request",
        )

        if self._progress is not None:
            snap = self._progress.snapshot()
        else:
            # No tracker — return what the servicer itself knows.
            snap = None

        resp_ts = await self._lamport_clock.tick()
        log_lamport_event(
            timestamp=resp_ts,
            node_id=self._node_id,
            event_type="progress_response_send",
            message_id=request.requester_node_id,
            description="sent GetProgress response",
        )

        primary_id = ""
        if self._primary_id_provider is not None:
            primary_id = self._primary_id_provider()
        elif snap is not None and snap.role == "primary":
            primary_id = snap.node_id

        if snap is not None:
            return replication_pb2.ProgressResponse(
                node_id=snap.node_id,
                role=snap.role,
                epoch=snap.epoch,
                last_applied_sequence=snap.last_applied_sequence,
                history_digest=snap.history_digest,
                gap_detected=snap.gap_detected,
                gap_expected_sequence=snap.gap_expected_sequence,
                gap_observed_sequence=snap.gap_observed_sequence,
                lamport_timestamp=resp_ts,
                primary_node_id=primary_id,
                log_epoch=snap.log_epoch,
                log_sequence=snap.log_sequence,
                term=self._fence_epoch(),
            )
        else:
            return replication_pb2.ProgressResponse(
                node_id=self._node_id,
                role="replica",
                epoch=self._current_epoch,
                last_applied_sequence=self._applied_sequence,
                history_digest="",
                gap_detected=False,
                gap_expected_sequence=0,
                gap_observed_sequence=0,
                lamport_timestamp=resp_ts,
                primary_node_id=primary_id,
            )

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
                request.snapshot_id, request.initiator_id, request.sender_id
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


# Max writes queued on one healthy replica link before an async write waits.
ASYNC_LINK_BACKLOG_LIMIT = 64

# Outcome of one quorum replication call.
_APPLIED = "applied"
_REJECTED = "rejected"  # replica answered success=False, or nothing was ever sent
_UNKNOWN = "unknown"  # sent, but no answer: the replica may have applied it


def _classify_failure(exc: BaseException) -> str:
    """Whether a failed call definitely did not reach the replica."""
    if isinstance(exc, ConnectionError):  # filtered / link closed / backlog full: never sent
        return _REJECTED
    if (
        isinstance(exc, grpc.aio.AioRpcError)
        and exc.code() == grpc.StatusCode.UNAVAILABLE
        and "failed to connect" in (exc.details() or "").lower()
    ):
        return _REJECTED  # connection refused: the request never left this node
    return _UNKNOWN


class Replicator:
    """Primary node replicator that propagates writes to replicas."""

    def __init__(
        self,
        targets: list[str],
        total_cluster_size: int,
        write_mode: Literal["async", "quorum"] = "async",
        write_timeout_seconds: float = 2.0,
        simulate_latency_ms: float = 0.0,
        write_gate: WriteAdmissionGate | None = None,
        rpc_filter: Callable[[str, str], bool] | None = None,
        epoch: int = 0,
        node_id: str = "",
        lamport_clock: LamportClock | None = None,
        progress: ReplicationProgress | None = None,
        target_to_node_id: dict[str, str] | None = None,
        on_higher_epoch: Callable[[int], object] | None = None,
        links: Any | None = None,
        voter_targets: set[str] | None = None,
        prev_position: tuple[int, int] | None = None,
    ) -> None:
        """
        targets: list of "host:port" strings for replica gRPC servers.
        progress: shared progress tracker for this node (primary side).
        on_higher_epoch: called when a replica rejects a write because it
            already follows a newer leadership epoch (this primary is stale).
        links: LinkManager; writes to a target with a link are sent over that
            ordered (FIFO) link instead of as independent concurrent RPCs.
        """
        if write_mode not in {"async", "quorum"}:
            raise ValueError(f"Unsupported write mode: {write_mode}")
        if not math.isfinite(simulate_latency_ms) or simulate_latency_ms < 0:
            raise ValueError("simulate_latency_ms must be a finite non-negative value")

        self._sequence = 0
        self._epoch = epoch
        # Raft (P4): the leader's log position when its term began; sent with
        # sequence 1 so replicas check that this term continues their history.
        self._prev_position = prev_position
        self._targets = targets
        self._total_cluster_size = total_cluster_size
        self._write_mode = write_mode
        self._write_timeout_seconds = write_timeout_seconds
        self._simulate_latency_seconds = simulate_latency_ms / 1000.0
        self._write_gate = write_gate
        self._rpc_filter = rpc_filter
        self._node_id = node_id or "primary"
        self._lamport_clock = lamport_clock or LamportClock()
        self._progress = progress
        self._target_to_node_id = dict(target_to_node_id or {})
        self._on_higher_epoch = on_higher_epoch
        self._channels: list[grpc.aio.Channel] = []
        self._stubs: list[replication_pb2_grpc.ReplicationServiceStub] = []

        for target in targets:
            channel = open_peer_channel(target)
            self._channels.append(channel)
            self._stubs.append(replication_pb2_grpc.ReplicationServiceStub(channel))
        # Writes use the node's FIFO links when available; progress queries keep
        # their own channels so they never wait behind queued writes.
        self._links = {target: links.for_address(target) for target in targets} if links is not None else {}
        # Only voters' acks count towards quorum; learners receive every write
        # but never vote. None: every target is a voter (static membership).
        self._voter_targets = set(targets) if voter_targets is None else set(voter_targets)

    def update_targets(
        self,
        targets: list[str],
        voter_targets: set[str],
        total_cluster_size: int,
        target_to_node_id: dict[str, str],
        links: Any | None = None,
    ) -> None:
        """Adopt a committed membership change without resetting the sequence."""
        for index in [i for i, t in enumerate(self._targets) if t not in targets][::-1]:
            channel = self._channels.pop(index)
            self._stubs.pop(index)
            self._links.pop(self._targets.pop(index), None)
            dropped_closes(self).close(channel)
        for target in targets:
            if target not in self._targets:
                channel = open_peer_channel(target)
                self._channels.append(channel)
                self._stubs.append(replication_pb2_grpc.ReplicationServiceStub(channel))
                self._targets.append(target)
                if links is not None:
                    self._links[target] = links.for_address(target)
        self._voter_targets = set(voter_targets)
        self._total_cluster_size = total_cluster_size
        self._target_to_node_id = dict(target_to_node_id)

    @property
    def target_to_node_id(self) -> dict[str, str]:
        """Mapping from replica target gRPC addresses to logical node IDs."""
        return dict(self._target_to_node_id)

    @property
    def targets(self) -> list[str]:
        """Return replica target addresses."""
        return list(self._targets)

    @property
    def epoch(self) -> int:
        return self._epoch

    async def propagate(
        self,
        op_type: str,
        key: bytes,
        value: bytes = b"",
        ttl_seconds: int = 0,
        expiry_deadline_ms: int = 0,
        fencing_token: str = "",
    ) -> None:
        """
        Increment sequence and push this write to all replicas.
        Fire-and-forget: doesn't block the caller waiting for acks.
        """
        if not self._stubs:
            return

        self._sequence += 1
        req = await self._build_write_op(op_type, key, value, ttl_seconds, expiry_deadline_ms, fencing_token)

        logger.info(
            f"[gRPC OUT] ReplicateWrite (async, fire-and-forget) — "
            f"op={op_type} key={key.decode(errors='replace')!r} seq={self._sequence} "
            f"→ {len(self._stubs)} replica(s): {self._targets}"
        )

        for index, stub in enumerate(self._stubs):
            target = self._targets[index]
            if self._links.get(target) is not None:
                # Enqueued synchronously: per-replica order == sequence order.
                future = self._submit_via_link(target, req)
                asyncio.create_task(self._await_link_ack(future, req, target))
            else:
                asyncio.create_task(self._send_to_replica(stub, req, target))
        # Flow control: async writes are acknowledged before delivery, so bound
        # each healthy link's backlog instead of letting replica lag grow.
        for link in self._links.values():
            if link is not None and link.backlog > ASYNC_LINK_BACKLOG_LIMIT:
                await link.wait_for_capacity(ASYNC_LINK_BACKLOG_LIMIT, self._write_timeout_seconds)

    async def propagate_quorum(
        self,
        op_type: str,
        key: bytes,
        value: bytes = b"",
        ttl_seconds: int = 0,
        expiry_deadline_ms: int = 0,
        fencing_token: str = "",
    ) -> bool:
        """Replicate a write and wait for a cluster majority.

        Semantics:
        - The primary sends the write to every replica concurrently.
        - A replica response counts only when it returns Ack(success=True)
          before the per-call timeout expires.
        - The primary's own local apply is intentionally deferred until after
          this method returns True, so a failed quorum leaves the local Store
          unchanged and avoids rollback bookkeeping.

        Majority choice:
        - We treat the cluster size as ``len(replicas) + 1`` to include the
          primary node.
        - The primary's local apply supplies one vote, so this method waits
          for ``floor(cluster_size / 2)`` replica ACKs before returning True.
        """
        if self._write_gate is not None and not self._write_gate.can_serve_writes:
            return False

        self._sequence += 1
        seq = self._sequence
        req = await self._build_write_op(op_type, key, value, ttl_seconds, expiry_deadline_ms, fencing_token)

        if not self._stubs:
            return True

        required_replica_acks = majority_count(self._total_cluster_size) - 1
        if required_replica_acks <= 0:
            return True

        logger.info(
            f"[gRPC OUT] ReplicateWrite (quorum) — op={op_type} "
            f"key={key.decode(errors='replace')!r} seq={self._sequence} "
            f"→ {len(self._stubs)} replica(s), need {required_replica_acks} ack(s) for majority"
        )

        tasks = []
        voter_tasks = set()
        for index, stub in enumerate(self._stubs):
            target = self._targets[index]
            if self._links.get(target) is not None:
                future = self._submit_via_link(target, req)
                task = asyncio.create_task(self._link_replica_ack(future, req, target))
            else:
                task = asyncio.create_task(self._replica_ack(stub, req, target))
            tasks.append(task)
            if target in self._voter_targets:
                voter_tasks.add(task)

        # Each task resolves to APPLIED, REJECTED (definitely not applied) or
        # UNKNOWN (timed out / transport error after sending).
        successes = 0
        consumed = 0
        for done in asyncio.as_completed(list(voter_tasks)):  # learners never vote
            consumed += 1
            if await done == _APPLIED:
                successes += 1
                if successes >= required_replica_acks:
                    # Quorum reached: return at once (no slower than before), but
                    # leave the remaining sends running. Cancelling them could
                    # leave a slower replica without this write, i.e. with a
                    # sequence gap it must later repair by re-sync.
                    return True
            # Count results not yet *consumed*, not tasks not yet *done*: a
            # finished task may hold an ack that as_completed has not yielded.
            if successes + (len(voter_tasks) - consumed) < required_replica_acks:
                break

        # Quorum is impossible. Report failure, but never cancel sends already
        # in flight: a cancelled RPC may still have been applied by a replica.
        # Each remaining send is bounded by write_timeout_seconds.
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        if all(outcome == _REJECTED for outcome in outcomes) and self._sequence == seq:
            # No replica applied this sequence, so the next write may reuse it.
            # Anything applied or unknown keeps it consumed: reusing it could
            # make a replica that did apply it diverge.
            self._sequence -= 1
        return False

    async def propagate_write(
        self,
        op_type: str,
        key: bytes,
        value: bytes = b"",
        ttl_seconds: int = 0,
        expiry_deadline_ms: int = 0,
        fencing_token: str = "",
    ) -> bool:
        """Dispatch the write path selected at construction time.

        Dispatcher code calls this single entry point and does not need to know
        whether the primary is running in async or quorum mode.
        """
        if self._write_mode == "quorum":
            return await self.propagate_quorum(
                op_type, key, value, ttl_seconds, expiry_deadline_ms, fencing_token
            )

        await self.propagate(op_type, key, value, ttl_seconds, expiry_deadline_ms, fencing_token)
        return True

    def record_primary_applied(
        self,
        epoch: int,
        sequence: int,
        op_type: str,
        key: bytes,
        value: bytes,
        ttl_seconds: int = 0,
        expiry_deadline_ms: int = 0,
    ) -> None:
        """Record a write that the primary has locally applied.

        Called by the Dispatcher after a successful local mutation, using
        the epoch and sequence returned from the replication path.
        This ensures the primary's own progress tracker stays current.
        """
        if self._progress is not None:
            self._progress.record_applied(
                epoch=epoch,
                sequence=sequence,
                op_type=op_type,
                key=key.decode("utf-8", errors="replace"),
                value=value,
                ttl_seconds=ttl_seconds,
                expiry_deadline_ms=expiry_deadline_ms,
            )

    def last_sequence(self) -> int:
        """Return the highest sequence number allocated so far."""
        return self._sequence

    async def collect_progress(
        self, timeout_seconds: float = _PROGRESS_RPC_TIMEOUT
    ) -> list[replication_pb2.ProgressResponse | None]:
        """Query every replica's progress concurrently.

        Returns a list parallel to ``self._targets``.  Each element is
        either a ProgressResponse or ``None`` (unreachable).
        """
        tasks = [
            asyncio.create_task(self._query_replica_progress(stub, target, timeout_seconds))
            for stub, target in zip(self._stubs, self._targets, strict=False)
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        return [r if isinstance(r, replication_pb2.ProgressResponse) else None for r in results]

    async def _query_replica_progress(
        self,
        stub: replication_pb2_grpc.ReplicationServiceStub,
        target: str,
        timeout_seconds: float,
    ) -> replication_pb2.ProgressResponse:
        """Send a GetProgress RPC to a single replica."""
        if self._rpc_filter is not None and not self._rpc_filter("GetProgress", target):
            raise ConnectionError("partitioned")

        req_ts = await self._lamport_clock.tick()
        log_lamport_event(
            timestamp=req_ts,
            node_id=self._node_id,
            event_type="progress_request_send",
            message_id=target,
            description="sent GetProgress request",
        )
        req = replication_pb2.ProgressRequest(
            requester_node_id=self._node_id,
            lamport_timestamp=req_ts,
        )
        # wait_for_ready: a peer that just restarted may sit in gRPC reconnect
        # backoff for up to ~1 s; wait (bounded by the deadline) instead of
        # failing fast with UNAVAILABLE and reporting a live replica UNREACHABLE.
        resp = await asyncio.wait_for(
            stub.GetProgress(req, timeout=timeout_seconds, wait_for_ready=True), timeout=timeout_seconds
        )
        resp_ts = await self._lamport_clock.receive(resp.lamport_timestamp)
        log_lamport_event(
            timestamp=resp_ts,
            node_id=self._node_id,
            event_type="progress_response_recv",
            message_id=target,
            description="received GetProgress response",
        )
        return resp

    async def _build_write_op(
        self,
        op_type: str,
        key: bytes,
        value: bytes,
        ttl_seconds: int,
        expiry_deadline_ms: int,
        fencing_token: str = "",
    ) -> replication_pb2.WriteOp:
        ts = await self._lamport_clock.tick()
        log_lamport_event(
            timestamp=ts,
            node_id=self._node_id,
            event_type="replication_send",
            message_id=f"{self._epoch}:{self._sequence}",
            description=f"sent {op_type}",
        )
        return replication_pb2.WriteOp(
            op_type=op_type,
            key=key.decode("utf-8", errors="replace"),
            value=value,
            ttl_seconds=ttl_seconds,
            sequence=self._sequence,
            epoch=self._epoch,
            lamport_timestamp=ts,
            expiry_deadline_ms=expiry_deadline_ms,
            fencing_token=fencing_token,
            history_check=self._prev_position is not None,
            prev_epoch=self._prev_position[0] if self._prev_position else 0,
            prev_sequence=self._prev_position[1] if self._prev_position else 0,
        )

    async def _send_to_replica(
        self,
        stub: replication_pb2_grpc.ReplicationServiceStub,
        req: replication_pb2.WriteOp,
        target: str,
    ) -> None:
        try:
            if self._rpc_filter is not None and not self._rpc_filter("ReplicateWrite", target):
                raise ConnectionError("partitioned")
            ack = await asyncio.wait_for(
                self._replicate_with_simulated_latency(stub, req),
                timeout=self._write_timeout_seconds,
            )
            logger.info(f"[gRPC IN] Ack received from {target} — seq={ack.applied_sequence}")
            self._check_ack_epoch(ack, target)
        except TimeoutError:
            logger.warning(f"Failed to replicate sequence {req.sequence} to {target}: timed out")
        except grpc.aio.AioRpcError as e:
            logger.warning(f"Failed to replicate sequence {req.sequence} to {target}: {e.details()}")
        except Exception as e:
            logger.warning(f"Unexpected error replicating to {target}: {e}")

    def _submit_via_link(self, target: str, req: replication_pb2.WriteOp) -> asyncio.Future[Any]:
        copy = replication_pb2.WriteOp()
        copy.CopyFrom(req)  # each link stamps its own sender/link_seq fields
        return self._links[target].submit(
            "ReplicateWrite",
            copy,
            timeout_seconds=self._write_timeout_seconds,
            delay_seconds=self._simulate_latency_seconds,
        )

    async def _await_link_ack(
        self, future: asyncio.Future[Any], req: replication_pb2.WriteOp, target: str
    ) -> None:
        try:
            ack = await future
            await self._record_ack(ack)
            logger.info(f"[gRPC IN] Ack received from {target} — seq={ack.applied_sequence}")
            self._check_ack_epoch(ack, target)
        except Exception as e:
            logger.warning(f"Failed to replicate sequence {req.sequence} to {target}: {_describe_error(e)}")

    async def _link_replica_ack(
        self, future: asyncio.Future[Any], req: replication_pb2.WriteOp, target: str
    ) -> str:
        try:
            # shield: abandoning the wait must not withdraw the write from the
            # link; it is still delivered in order.
            ack = await asyncio.wait_for(asyncio.shield(future), timeout=self._write_timeout_seconds)
            await self._record_ack(ack)
            self._check_ack_epoch(ack, target)
            return _APPLIED if ack.success else _REJECTED
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"Failed to replicate sequence {req.sequence} to {target}: {_describe_error(e)}")
            return _classify_failure(e)

    def _check_ack_epoch(self, ack: replication_pb2.Ack, target: str) -> None:
        """Report a rejection proving that a newer leadership epoch exists."""
        if ack.success or ack.epoch <= self._epoch:
            return
        logger.warning(
            "Replica %s rejected write: it follows epoch %s, newer than this primary's epoch %s",
            target,
            ack.epoch,
            self._epoch,
        )
        if self._on_higher_epoch is not None:
            try:
                self._on_higher_epoch(int(ack.epoch))
            except Exception:
                logger.exception("on_higher_epoch callback failed")

    async def _record_ack(self, ack: replication_pb2.Ack) -> None:
        ts = await self._lamport_clock.receive(ack.lamport_timestamp)
        log_lamport_event(
            timestamp=ts,
            node_id=self._node_id,
            event_type="replication_ack_recv",
            message_id=f"{ack.epoch}:{ack.applied_sequence}",
            description="received replication ack",
        )

    async def _replica_ack(
        self,
        stub: replication_pb2_grpc.ReplicationServiceStub,
        req: replication_pb2.WriteOp,
        target: str,
    ) -> str:
        try:
            if self._rpc_filter is not None and not self._rpc_filter("ReplicateWrite", target):
                raise ConnectionError("partitioned")
            ack = await asyncio.wait_for(
                self._replicate_with_simulated_latency(stub, req),
                timeout=self._write_timeout_seconds,
            )
            logger.debug(f"Replica {target} acked sequence {ack.applied_sequence}")
            self._check_ack_epoch(ack, target)
            return _APPLIED if ack.success else _REJECTED
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"Failed to replicate sequence {req.sequence} to {target}: {_describe_error(e)}")
            return _classify_failure(e)

    async def _replicate_with_simulated_latency(
        self,
        stub: replication_pb2_grpc.ReplicationServiceStub,
        req: replication_pb2.WriteOp,
    ) -> replication_pb2.Ack:
        if self._simulate_latency_seconds > 0:
            await asyncio.sleep(self._simulate_latency_seconds)
        ack = await stub.ReplicateWrite(req)
        await self._record_ack(ack)
        return ack

    async def aclose(self) -> None:
        """Close every replica channel this Replicator opened."""
        channels = list(self._channels)
        self._channels.clear()
        self._stubs.clear()
        await close_peer_channels(channels)
        await dropped_closes(self).wait()


def _describe_error(exc: BaseException) -> str:
    """Render an RPC failure for logging without retaining the exception.

    Passing the exception object itself as a log argument keeps its traceback
    (and every frame's locals, i.e. the whole node) alive for as long as a
    handler retains the record.
    """
    if isinstance(exc, grpc.aio.AioRpcError):
        return f"{exc.code().name}: {exc.details()}"
    return repr(exc)


# Merkle sessions served by ReplicaServicer (the repair client is in replication/sync.py).
MERKLE_SESSION_TTL_SECONDS = 30.0
MERKLE_MAX_SESSIONS = 8
