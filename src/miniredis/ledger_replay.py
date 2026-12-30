"""Rebuilding a node's state from its ledger at startup (moved out of ``ledger.py``, P5).

Version 1 records (``ledger.py``) are applied in log order. Version 2 entries (the Raft
log, ``ledger_log.py``) are applied only once a ``commit`` record covers them; a
``truncate`` record drops the uncommitted entries after its position. Entries after the
last ``commit`` record stay unapplied: they are returned as the log's uncommitted tail,
which the leader of the next term either commits or truncates. A transaction's TXN entry
is applied once: a re-proposed one (2PC recovery) is skipped, as the live node skips it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from miniredis.ledger import LedgerRecord, unb64
from miniredis.ledger_log import LOG_VERSION, NOOP
from miniredis.mutex.protocol import FencingWatermarkError
from miniredis.sessions import REQ_OP, SESSION_OP
from miniredis.sessions import apply_entry as apply_session_entry

Position = tuple[int, int]


@dataclass
class Replayed:
    position: Position = (0, 0)  # the last applied entry or snapshot
    committed: list[LedgerRecord] = field(default_factory=list)  # applied entries and txn records, in order
    uncommitted: list[LedgerRecord] = field(default_factory=list)  # log entries after the last commit


def _position(record: LedgerRecord) -> Position:
    return int(record.payload["epoch"]), int(record.payload["seq"])


def replay_log(
    records: list[LedgerRecord],
    store: Any,
    progress: Any = None,
    *,
    start: Position = (0, 0),
    pending: list[LedgerRecord] | None = None,
    applied_txns: set[str] | None = None,
) -> Replayed:
    """Rebuild *store* (and *progress*) from validated records, in log order.

    Nothing is appended while replaying, so restarting never duplicates writes.
    Deadlines are absolute, so a key whose TTL passed while the node was down
    is already expired after replay. After a restored snapshot (P7, ``compaction``)
    *start* is its position, *pending* the uncommitted entries written before it was
    taken and *applied_txns* the transactions it had applied."""
    result = Replayed(position=start)
    pending = list(pending or [])
    applied_txns = set(applied_txns or ())
    for record in records:
        p = record.payload
        kind = p["kind"]
        if kind == "txn":
            result.committed.append(record)  # 2PC bookkeeping: rebuilt by the transaction manager
            if p["phase"] == "APPLIED":
                applied_txns.add(p["txid"])
        elif kind == "commit":
            target = (int(p["epoch"]), int(p["seq"]))
            while pending and _position(pending[0]) <= target:
                entry = pending.pop(0)
                if entry.payload["op"] == "TXN":
                    txid = unb64(entry.payload["key"]).decode()
                    if txid in applied_txns:
                        _skip(entry.payload, progress)
                        result.committed.append(entry)
                        result.position = _position(entry)
                        continue
                    applied_txns.add(txid)
                apply_entry(entry.payload, store, progress)
                result.committed.append(entry)
                result.position = _position(entry)
        elif kind == "truncate":
            target = (int(p["epoch"]), int(p["seq"]))
            while pending and _position(pending[-1]) != target:
                pending.pop()
        elif kind == "op" and p["v"] == LOG_VERSION:
            pending.append(record)
        else:  # a version 1 op, checkpoint or repair: applied as written
            if kind == "op" and p["op"] == "TXN":
                applied_txns.add(unb64(p["key"]).decode())
            apply_entry(p, store, progress)
            result.committed.append(record)
            result.position = _position(record)
    result.uncommitted = pending
    return result


def _skip(p: dict[str, Any], progress: Any) -> None:
    """A duplicate TXN entry: recorded as applied, the store untouched."""
    if progress is not None:
        progress.record_applied(
            epoch=int(p["epoch"]),
            sequence=int(p["seq"]),
            op_type=p["op"],
            key=unb64(p["key"]).decode("utf-8", errors="replace"),
            value=unb64(p["value"]),
            ttl_seconds=int(p["ttl"]),
            expiry_deadline_ms=int(p["deadline_ms"]),
        )


def replay(records: list[LedgerRecord], store: Any, progress: Any = None) -> tuple[int, int]:
    """``replay_log`` for callers that only need the last applied (epoch, sequence)."""
    return replay_log(records, store, progress).position


def apply_entry(p: dict[str, Any], store: Any, progress: Any = None) -> None:
    """Apply one op, checkpoint or repair payload to *store* and *progress*."""
    epoch, seq = int(p["epoch"]), int(p["seq"])
    if p["kind"] in ("repair", "checkpoint"):
        if p["kind"] == "repair":
            store.apply_repair(
                [
                    (unb64(k), unb64(v) if v is not None else None, d / 1000.0 if d else None)
                    for k, v, d in p["changes"]
                ]
            )
            store.replace_watermarks({unb64(k): t for k, t in p["watermarks"].items()})
        else:
            store.replace_all(
                [(unb64(k), unb64(v), d / 1000.0 if d else None) for k, v, d in p["items"]],
                {unb64(k): t for k, t in p["watermarks"].items()},
            )
        store.sessions.restore(p.get("sessions"))
        if progress is not None:
            progress.restore_from_snapshot(
                epoch=epoch, sequence=seq, history_digest=p["digest"], role="replica"
            )
        return

    key, value = unb64(p["key"]), unb64(p["value"])
    deadline_ms, ttl = int(p["deadline_ms"]), int(p["ttl"])
    expires_at = deadline_ms / 1000.0 if deadline_ms > 0 else None
    if p["op"] == "SET":
        if p["token"]:
            try:
                store.fenced_set(key, value, p["token"], expires_at=expires_at)
            except (FencingWatermarkError, ValueError):
                pass  # the original write was refused the same way
        else:
            store.set(key, value, ttl_seconds=None if expires_at else (ttl or None), expires_at=expires_at)
    elif p["op"] == "DEL":
        store.delete(key)
    elif p["op"] == "TXN":
        from miniredis.txn.ops import decode_ops

        store.apply_ops(decode_ops(value))
    elif p["op"] == "EXPIRE":
        if expires_at is not None:
            store.expire_at(key, expires_at)
        else:
            store.expire(key, ttl)
    elif p["op"] in (SESSION_OP, REQ_OP):
        apply_session_entry(store, (epoch, seq), p["op"], key, value)
    elif p["op"] != NOOP:
        raise ValueError(f"unknown operation {p['op']!r}")
    if progress is not None:
        progress.record_applied(
            epoch=epoch,
            sequence=seq,
            op_type=p["op"],
            key=key.decode("utf-8", errors="replace"),
            value=value,
            ttl_seconds=ttl,
            expiry_deadline_ms=deadline_ms,
        )
