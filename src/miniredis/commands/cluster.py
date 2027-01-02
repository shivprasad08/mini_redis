"""Cluster and operator commands: STALENESS, SNAPSHOT, MEMBERS, LEAVE, ROLE,
VERIFY, MERKLE and REPAIR.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import TYPE_CHECKING, Any

from miniredis.commands.registry import command
from miniredis.membership.manager import LEADERSHIP_LOST, OUTCOME_UNKNOWN
from miniredis.protocol import (
    Command,
    encode_bulk_string,
    encode_error,
    encode_simple_string,
)

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher

logger = logging.getLogger("miniredis.dispatcher")  # same logger name as before the split


@command("STALENESS", arity=1, flags={"admin"})
async def staleness(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """Return a JSON cluster staleness report.

    Only the current primary can serve this command.  A replica or
    unconfigured node returns an informative error.
    """
    if len(command.args) != 0:
        return encode_error("ERR wrong number of arguments for 'STALENESS' command")

    if not d.writes_enabled:
        return d.write_path.not_primary("ERR STALENESS must be run on the primary node")

    if d.replicator is None:
        # Primary with no replica configuration — return local-only report.
        if d.progress is not None:
            snap = d.progress.snapshot()
        else:
            return encode_error("ERR no replication configured on this node")
        report = {
            "primary_node_id": snap.node_id,
            "primary_epoch": snap.epoch,
            "primary_last_applied_sequence": snap.last_applied_sequence,
            "nodes": [
                {
                    "node_id": snap.node_id,
                    "role": "primary",
                    "epoch": snap.epoch,
                    "last_applied_sequence": snap.last_applied_sequence,
                    "history_digest": snap.history_digest,
                    "status": "LOCAL_PRIMARY",
                    "lag": 0,
                }
            ],
        }
        return encode_bulk_string(json.dumps(report, indent=2).encode("utf-8"))

    if d.progress is None:
        return encode_error("ERR progress tracking is not initialised on this node")

    from miniredis.staleness import collect_staleness_report

    # Take a snapshot of primary progress before any RPC (consistent baseline).
    primary_snapshot = d.progress.snapshot()

    try:
        report = await collect_staleness_report(
            primary_snapshot=primary_snapshot,
            replicator=d.replicator,
        )
    except Exception as exc:
        logger.error("Failed to collect staleness report: %s", exc, exc_info=True)
        return encode_error(f"ERR staleness collection failed: {exc}")

    return encode_bulk_string(json.dumps(report, indent=2).encode("utf-8"))


@command("SNAPSHOT", arity=-1, flags={"admin", "lab"})
async def snapshot(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """M17: take (``SNAPSHOT``) or fetch (``SNAPSHOT GET id``) a global snapshot."""
    if d.snapshot_manager is None:
        return encode_error("ERR snapshots are not enabled on this node")
    args = [a.decode("utf-8", errors="replace") for a in command.args]
    if not args:
        result = await d.snapshot_manager.initiate()
        if result["status"] != "COMPLETED":
            return encode_error(f"ERR SNAPSHOT {result.get('snapshot_id')} FAILED: {result.get('reason')}")
        return encode_bulk_string(json.dumps(result, indent=2).encode("utf-8"))
    if len(args) == 2 and args[0].upper() == "GET":
        from miniredis.snapshot import valid_snapshot_id

        if not valid_snapshot_id(args[1]):
            return encode_error("ERR invalid snapshot id")
        result = d.snapshot_manager.get_result(args[1])
        if result is None:
            return encode_error("ERR unknown snapshot id")
        return encode_bulk_string(json.dumps(result, indent=2).encode("utf-8"))
    return encode_error("ERR syntax error: SNAPSHOT [GET <snapshot-id>]")


@command("MEMBERS", arity=1, flags={"admin"})
def members(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """JSON: every known member with gossip status, voter/learner and config epoch."""
    if command.args:
        return encode_error("ERR wrong number of arguments for 'MEMBERS' command")
    if d.members_provider is None:
        return encode_error("ERR membership is not enabled on this node")
    return encode_bulk_string(json.dumps(d.members_provider()).encode("utf-8"))


@command("LEAVE", arity=-1, flags={"admin"})
async def leave(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """Leave the cluster (or, with a node id, have the primary remove that member)."""
    if len(command.args) > 1:
        return encode_error("ERR wrong number of arguments for 'LEAVE' command")
    if d.leave_handler is None:
        return encode_error("ERR membership is not enabled on this node")
    target = command.args[0].decode(errors="replace") if command.args else None
    ok, error = await d.leave_handler(target)
    if not ok and error in (OUTCOME_UNKNOWN, LEADERSHIP_LOST):  # not a refusal: shown as they are
        return encode_error(f"ERR {error}")
    return encode_simple_string("OK") if ok else encode_error(f"ERR leave refused: {error}")


@command("ROLE", arity=1, flags={"admin"})
def role(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """M24: JSON with this node's role, epoch, known primary and replication progress."""
    if command.args:
        return encode_error("ERR wrong number of arguments for 'ROLE' command")
    status: dict[str, Any]
    if d.status_provider is not None:
        status = d.status_provider()
    else:
        status = {"role": "primary" if d.writes_enabled else "replica"}
    status["accepts_writes"] = d.writes_enabled and d.write_gate.can_serve_writes
    hint = d.write_path.leader_hint
    if hint is not None:  # Raft log node (P6): the leader it knows, for clients to follow
        status["leader_id"], status["leader_address"] = hint.current()
    return encode_bulk_string(json.dumps(status).encode("utf-8"))


@command("VERIFY", arity=1, flags={"admin"})
async def verify(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    """M20: re-read the persisted ledger from disk and verify its hash chain."""
    if command.args:
        return encode_error("ERR wrong number of arguments for 'VERIFY' command")
    if d.ledger is None:
        return encode_error("ERR persistence is disabled on this node")
    await d.ledger.settle()  # P9 b: every record appended so far is in the files
    report = d.ledger.verify()
    if not report.ok:
        location = f"record {report.first_invalid_line}: " if report.first_invalid_line else ""
        return encode_error(f"ERR VERIFY FAILED: {location}{report.error}")
    return encode_bulk_string(json.dumps(report.as_dict(), indent=2).encode("utf-8"))


@command("MERKLE", arity=1, flags={"admin"})
def merkle(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if command.args:
        return encode_error("ERR wrong number of arguments for 'MERKLE' command")
    if d.merkle_report is None:
        return encode_error("ERR Merkle repair is not enabled on this node")
    return encode_bulk_string(json.dumps(d.merkle_report()).encode("utf-8"))


@command("REPAIR", arity=1, flags={"admin"})
async def repair(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    if command.args:
        return encode_error("ERR wrong number of arguments for 'REPAIR' command")
    if d.repair_runner is None:
        return encode_error("ERR Merkle repair is not enabled on this node")
    ok, body = await d.repair_runner()
    if not ok and "error" in body:
        return encode_error(f"ERR REPAIR refused: {body['error']}")
    if not ok:
        return encode_error(f"ERR REPAIR failed: {body.get('reason')}")
    return encode_bulk_string(json.dumps(body).encode("utf-8"))
