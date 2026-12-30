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
import logging
import math
from collections.abc import Callable
from typing import Any, Literal

import grpc

from miniredis.cluster import WriteAdmissionGate, majority_count
from miniredis.logical_clock import LamportClock, log_lamport_event
from miniredis.peer_channel import close_peer_channels, dropped_closes, open_peer_channel
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc

logger = logging.getLogger(__name__)


# Default timeout for GetProgress RPCs (seconds).
_PROGRESS_RPC_TIMEOUT = 2.0

# Max writes queued on one healthy replica link before an async write waits.
ASYNC_LINK_BACKLOG_LIMIT = 64
WRITE_TIMEOUT_SECONDS = 2.0  # how long a write waits for replication before its outcome is unknown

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
        write_timeout_seconds: float = WRITE_TIMEOUT_SECONDS,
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
