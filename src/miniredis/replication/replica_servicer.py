"""The replica side of replication: ``ReplicaServicer`` applies replicated writes and
answers progress queries; its state RPCs are in ``state_service.py``. Moved out of
``replicator.py`` (P5), unchanged; see that module's docstring for the design."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

import grpc

from miniredis.ledger import LedgerWriteError
from miniredis.logical_clock import LamportClock, log_lamport_event
from miniredis.replication.append_service import AppendEntriesService
from miniredis.replication.install_service import InstallSnapshotService
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc
from miniredis.replication.state_service import ReplicaStateService
from miniredis.storage import Store

logger = logging.getLogger("miniredis.replication.replicator")  # same logger name as before the split


class ReplicaServicer(
    ReplicaStateService,
    AppendEntriesService,
    InstallSnapshotService,
    replication_pb2_grpc.ReplicationServiceServicer,
):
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

    def reset_state(self, epoch: int, sequence: int, log: bool = True) -> None:
        """Reset servicer epoch and sequence after catching up state; with *log* (a
        snapshot install, P5) the Raft log restarts after the installed state. Startup
        passes False: the log was just loaded, with its uncommitted tail."""
        self._current_epoch = epoch
        self._applied_sequence = sequence
        if log and self._node_log is not None:
            self._node_log.reset((epoch, sequence))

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
