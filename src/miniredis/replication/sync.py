"""Catching a replica up with the leader: a full snapshot (``sync_state_from_primary``)
or a Merkle anti-entropy repair of only the keys that differ
(``merkle_repair_from_primary``). Moved out of ``replicator.py`` (P4); both refuse
state that ``adoption.adoption_refusal`` rules out."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from typing import Any

import grpc

from miniredis.ledger import LedgerWriteError
from miniredis.logical_clock import LamportClock, log_lamport_event
from miniredis.merkle import children as merkle_children
from miniredis.peer_channel import close_peer_channels, open_peer_channel
from miniredis.replication.adoption import Leadership, adoption_refusal
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc
from miniredis.replication.replica_servicer import ReplicaServicer
from miniredis.replication.replicator import _describe_error
from miniredis.storage import Store

logger = logging.getLogger("miniredis.replication.replicator")  # same logger name as before the move


async def sync_state_from_primary(
    primary_grpc_address: str,
    store: Store,
    replica_servicer: ReplicaServicer,
    progress: ReplicationProgress | None,
    lamport_clock: LamportClock,
    node_id: str = "",
    timeout_seconds: float = 3.0,
    require_primary: bool = True,
    rpc_filter: Callable[[str, str], bool] | None = None,
    ledger: Any | None = None,
    apply_guard: Callable[[], bool] | None = None,
    txn_merge: Callable[[list[tuple[str, str, bool]]], Any] | None = None,
    leadership: Leadership | None = None,
) -> bool:
    """Pull a point-in-time snapshot from *primary_grpc_address* and adopt it.

    The source's keyspace, epoch, sequence and history digest replace the
    local ones, so afterwards the next contiguous replicated write applies
    cleanly and the fingerprint keeps matching the leader's.

    Safety rules:
    - With ``require_primary`` (the default) the snapshot is only adopted if
      the serving node still reports itself as primary.
    - A snapshot from an older epoch than this node has already accepted is
      refused; adopting it could roll back newer leadership state.

    Returns True when local state matches the source afterwards.
    """
    channel = open_peer_channel(primary_grpc_address)
    try:
        if rpc_filter is not None and not rpc_filter("SyncSnapshot", primary_grpc_address):
            raise ConnectionError("partitioned")
        stub = replication_pb2_grpc.ReplicationServiceStub(channel)
        req_ts = await lamport_clock.tick()
        log_lamport_event(
            timestamp=req_ts,
            node_id=node_id or "replica",
            event_type="sync_snapshot_request_send",
            message_id=primary_grpc_address,
            description="requested SyncSnapshot",
        )
        req = replication_pb2.SyncSnapshotRequest(
            requester_node_id=node_id,
            lamport_timestamp=req_ts,
            term=leadership.term() if leadership is not None else 0,
        )
        resp = await asyncio.wait_for(stub.SyncSnapshot(req), timeout=timeout_seconds)
        await lamport_clock.receive(resp.lamport_timestamp)
    except Exception as exc:
        logger.warning("Failed to sync snapshot from %s: %s", primary_grpc_address, _describe_error(exc))
        return False
    finally:
        await close_peer_channels([channel])

    if require_primary and resp.role != "primary":
        logger.warning(
            "Refusing snapshot from %s: it reports role %r, not primary", primary_grpc_address, resp.role
        )
        return False

    if progress is not None:
        local = progress.snapshot()
        if resp.epoch < local.epoch:
            logger.warning(
                "Refusing snapshot from %s at epoch %s; this node already accepted epoch %s",
                primary_grpc_address,
                resp.epoch,
                local.epoch,
            )
            return False

    refusal = adoption_refusal(
        leadership, progress, resp.node_id, resp.term, (resp.log_epoch, resp.log_sequence)
    )
    if refusal is not None:
        logger.warning("Refusing snapshot from %s: %s", primary_grpc_address, refusal)
        return False

    if apply_guard is not None and not apply_guard():
        # e.g. a Chandy-Lamport snapshot is recording: installing a whole new
        # state now would change state outside any recorded channel.
        logger.info("Deferring snapshot install from %s", primary_grpc_address)
        return False

    items = [
        (
            item.key.encode("utf-8"),
            item.value,
            item.expiry_deadline_ms / 1000.0 if item.expiry_deadline_ms > 0 else None,
        )
        for item in resp.items
    ]
    watermarks = {key.encode("utf-8"): token for key, token in resp.fencing_watermarks.items()}
    record = None
    if ledger is not None:
        # Write-ahead checkpoint (it continues the leader's chain); it replaces a Raft log's uncommitted tail.
        try:
            ledger.append_truncate(ledger.committed)
            record = ledger.append_checkpoint(
                epoch=resp.epoch,
                seq=resp.sequence,
                digest=resp.history_digest,
                adopt_head=resp.ledger_head,
                items=items,
                watermarks=watermarks,
            )
        except LedgerWriteError as exc:
            logger.error("Not installing snapshot from %s: %s", primary_grpc_address, exc)
            return False

    # No await between replacing the keyspace and resetting progress, so a
    # concurrent ReplicateWrite never observes a half-restored node.
    store.replace_all(items, watermarks)
    replica_servicer.reset_state(resp.epoch, resp.sequence)
    if progress is not None:
        progress.restore_from_snapshot(
            log_position=(resp.log_epoch, resp.log_sequence),
            epoch=resp.epoch,
            sequence=resp.sequence,
            history_digest=resp.history_digest,
            role="replica",
        )
    if txn_merge is not None:
        # 2PC state is merged, never replaced: local PREPAREs, locks and tombstones
        # stay; transactions the source had applied are released.
        txn_merge([(t.txid, t.state, t.applied) for t in resp.txn_states])
    if record is not None and ledger is not None:
        try:
            await ledger.wait_durable(record)
        except LedgerWriteError as exc:
            logger.error(
                "Snapshot from %s installed but checkpoint not durable: %s", primary_grpc_address, exc
            )
            return False
    logger.info(
        "Synchronized snapshot from %s (%s): epoch=%s, seq=%s, %d keys",
        primary_grpc_address,
        resp.node_id,
        resp.epoch,
        resp.sequence,
        len(resp.items),
    )
    return True


# ── Merkle anti-entropy repair (replica side) ─────────────────────────


@dataclass
class RepairResult:
    ok: bool
    method: str = "merkle"
    reason: str = ""
    epoch: int = 0
    sequence: int = 0
    hashes_compared: int = 0  # tree hashes compared (root + middle + leaves)
    buckets_compared: int = 0  # leaf buckets whose hashes were compared
    buckets_fetched: int = 0  # = buckets that differed
    keys_transferred: int = 0  # entries received for the differing buckets
    bytes_transferred: int = 0  # serialized size of every response received
    full_snapshot_estimate_bytes: int = 0  # key + value bytes of the primary's keyspace at S
    source_keys: int = 0
    duration_ms: float = 0.0
    changed_keys: list[str] = field(default_factory=list)
    attempts: int = 0

    def as_dict(self) -> dict[str, Any]:
        body = asdict(self)
        body["changed_keys"] = body["changed_keys"][:50]
        body["changed"] = len(self.changed_keys)
        body["buckets_differing"] = self.buckets_fetched
        return body


async def merkle_repair_from_primary(
    primary_grpc_address: str,
    store: Store,
    replica_servicer: ReplicaServicer,
    progress: ReplicationProgress | None,
    lamport_clock: LamportClock,
    node_id: str = "",
    timeout_seconds: float = 3.0,
    rpc_filter: Callable[[str, str], bool] | None = None,
    ledger: Any | None = None,
    apply_guard: Callable[[], bool] | None = None,
    undecided_holder: Callable[[bytes], str | None] | None = None,
    max_attempts: int = 3,
    txn_merge: Callable[[list[tuple[str, str, bool]]], Any] | None = None,
    leadership: Leadership | None = None,
) -> RepairResult:
    """Repair this replica from the primary by comparing Merkle trees.

    The primary freezes its tree and keyspace at one sequence S (MerkleBegin);
    the replica descends only into differing subtrees, fetches only differing
    buckets, and then — in one synchronous step — logs a ``repair`` record,
    applies exactly the differing keys (deletions included) and adopts the
    primary's (epoch, S, history digest). The replica ends at exactly the
    primary's state at S and continues with normal replication from S+1.
    If the local keyspace changed while comparing, the comparison is retried;
    a differing key locked by an undecided 2PC transaction makes the repair fail
    (the caller falls back to a full snapshot).
    """
    result = RepairResult(ok=False)
    started = time.perf_counter()
    try:
        return await _merkle_repair(
            result,
            primary_grpc_address,
            store,
            replica_servicer,
            progress,
            lamport_clock,
            node_id,
            timeout_seconds,
            rpc_filter,
            ledger,
            apply_guard,
            undecided_holder,
            max_attempts,
            txn_merge,
            leadership,
        )
    finally:
        result.duration_ms = round((time.perf_counter() - started) * 1000, 2)


async def _merkle_repair(
    result: RepairResult,
    primary_grpc_address: str,
    store: Store,
    replica_servicer: ReplicaServicer,
    progress: ReplicationProgress | None,
    lamport_clock: LamportClock,
    node_id: str,
    timeout_seconds: float,
    rpc_filter: Callable[[str, str], bool] | None,
    ledger: Any | None,
    apply_guard: Callable[[], bool] | None,
    undecided_holder: Callable[[bytes], str | None] | None,
    max_attempts: int,
    txn_merge: Callable[[list[tuple[str, str, bool]]], Any] | None,
    leadership: Leadership | None = None,
) -> RepairResult:
    if rpc_filter is not None and not rpc_filter("MerkleBegin", primary_grpc_address):
        result.reason = "primary unreachable (partitioned)"
        return result
    channel = open_peer_channel(primary_grpc_address)
    stub = replication_pb2_grpc.ReplicationServiceStub(channel)
    session_id = ""

    async def call(method: str, request: Any) -> Any:
        reply = await asyncio.wait_for(
            getattr(stub, method)(request, wait_for_ready=True), timeout=timeout_seconds
        )
        result.bytes_transferred += reply.ByteSize()
        return reply

    try:
        for attempt in range(1, max_attempts + 1):
            result.attempts = attempt
            if session_id:
                await call("MerkleEnd", replication_pb2.MerkleEndRequest(session_id=session_id))
            begin = await call(
                "MerkleBegin",
                replication_pb2.MerkleBeginRequest(
                    term=leadership.term() if leadership is not None else 0,
                    requester_node_id=node_id,
                    lamport_timestamp=await lamport_clock.tick(),
                ),
            )
            await lamport_clock.receive(begin.lamport_timestamp)
            session_id = begin.session_id
            result.epoch, result.sequence = begin.epoch, begin.sequence
            result.full_snapshot_estimate_bytes, result.source_keys = begin.keyspace_bytes, begin.key_count
            result.buckets_compared = 0
            if begin.role != "primary":
                result.reason = f"source reports role {begin.role!r}, not primary"
                return result
            if progress is not None and begin.epoch < progress.snapshot().epoch:
                result.reason = f"source epoch {begin.epoch} is older than this node's"
                return result
            refusal = adoption_refusal(
                leadership, progress, begin.node_id, begin.term, (begin.log_epoch, begin.log_sequence)
            )
            if refusal is not None:
                result.reason = refusal
                return result

            store.purge_expired()
            marker = store.mutation_count
            local = store.merkle.hashes()
            result.hashes_compared = 1
            differing: list[int] = []
            if local[0][0] != begin.root:
                frontier = [0]
                for level in (1, 2):
                    indexes = [c for parent in frontier for c in merkle_children(level - 1, parent)]
                    reply = await call(
                        "MerkleNodes",
                        replication_pb2.MerkleNodesRequest(
                            session_id=session_id, level=level, indexes=indexes
                        ),
                    )
                    result.hashes_compared += len(indexes)
                    if level == 2:
                        result.buckets_compared = len(indexes)
                    remote_hashes = [h.hex() for h in reply.raw_hashes] or list(reply.hashes)
                    frontier = [
                        i for i, h in zip(indexes, remote_hashes, strict=False) if local[level][i] != h
                    ]
                differing = frontier
            remote: dict[int, dict[bytes, tuple[bytes, int]]] = {}
            if differing:
                reply = await call(
                    "MerkleBucket",
                    replication_pb2.MerkleBucketRequest(session_id=session_id, buckets=differing),
                )
                for entries in reply.buckets:
                    remote[entries.bucket] = {
                        (item.raw_key or item.key.encode("utf-8")): (item.value, item.expiry_deadline_ms)
                        for item in entries.items
                    }
            result.buckets_fetched = len(differing)
            result.keys_transferred = sum(len(v) for v in remote.values())

            # ── final step: synchronous from here (no await until durability) ──
            if apply_guard is not None and not apply_guard():
                result.reason = "deferred: a Chandy-Lamport snapshot is recording"
                return result
            if store.mutation_count != marker:
                continue  # local state changed while comparing: compare again
            changes: list[tuple[bytes, bytes | None, float | None]] = []
            for bucket in differing:
                theirs = remote.get(bucket, {})
                mine = {k: (v, d) for k, v, d in store.merkle.bucket_entries(bucket)}
                for key, (value, deadline) in theirs.items():
                    if mine.get(key) != (value, deadline):
                        changes.append((key, value, deadline / 1000.0 if deadline else None))
                for key in mine:
                    if key not in theirs:
                        changes.append((key, None, None))
            if undecided_holder is not None:
                applied_at_source = {t.txid for t in begin.txn_states if t.state == "COMMITTED" and t.applied}
                for key, _, _ in changes:
                    txid = undecided_holder(key)
                    if txid is not None and txid not in applied_at_source:
                        result.reason = f"key {key!r} differs but is locked by undecided transaction {txid}"
                        return result
            watermarks = {k.encode("utf-8"): t for k, t in begin.fencing_watermarks.items()}
            record = None
            if ledger is not None:
                try:
                    ledger.append_truncate(ledger.committed)  # Raft: the repair replaces the uncommitted tail
                    record = ledger.append_repair(
                        epoch=begin.epoch,
                        seq=begin.sequence,
                        digest=begin.history_digest,
                        adopt_head=begin.ledger_head,
                        changes=changes,
                        watermarks=watermarks,
                    )
                except LedgerWriteError as exc:
                    result.reason = f"repair not persisted: {exc}"
                    return result
            store.apply_repair(changes)
            store.replace_watermarks(watermarks)
            replica_servicer.reset_state(begin.epoch, begin.sequence)
            if progress is not None:
                progress.restore_from_snapshot(
                    log_position=(begin.log_epoch, begin.log_sequence),
                    epoch=begin.epoch,
                    sequence=begin.sequence,
                    history_digest=begin.history_digest,
                    role="replica",
                )
            if txn_merge is not None:
                txn_merge([(t.txid, t.state, t.applied) for t in begin.txn_states])
            result.changed_keys = [k.decode("utf-8", errors="replace") for k, _, _ in changes]
            if store.merkle.root != begin.root:
                logger.error(
                    "Merkle repair from %s left a different root (expiry race?)", primary_grpc_address
                )
            if record is not None and ledger is not None:
                try:
                    await ledger.wait_durable(record)
                except LedgerWriteError as exc:
                    logger.error("Merkle repair applied but not durable: %s", exc)
            result.ok = True
            logger.info(
                "Merkle repair from %s: adopted epoch=%s seq=%s, %d/%d buckets differed, %d key(s) changed",
                primary_grpc_address,
                begin.epoch,
                begin.sequence,
                len(differing),
                256,
                len(changes),
            )
            return result
        result.reason = "local state kept changing during the comparison"
        return result
    except (TimeoutError, grpc.aio.AioRpcError, OSError, ConnectionError) as exc:
        result.reason = f"Merkle repair failed: {_describe_error(exc)}"
        return result
    finally:
        # Closed on every path. The session end is best effort (the primary drops an
        # idle session anyway) and may be cut short: a stop that cancels this task while
        # it waits here (up to 1 s for a primary that is itself stopping) must not skip
        # the close (CI run 52972332959 leaked this channel exactly so).
        try:
            if session_id:
                await asyncio.wait_for(
                    stub.MerkleEnd(replication_pb2.MerkleEndRequest(session_id=session_id)), 1.0
                )
        except (TimeoutError, grpc.aio.AioRpcError, OSError, ConnectionError):
            pass
        finally:
            await close_peer_channels([channel])  # completes even if this task is cancelled
