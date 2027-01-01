"""The ledger as a Raft log (P5): format version 2 records.

Version 1 records (``ledger.py``) are applied when they are written: an ``op`` is a
write that was already decided. Under Raft log replication a node appends an entry
when it receives it and applies it only once it is committed, so P5 adds three
version 2 records, checked here and read by ``ledger_replay.replay``:

``op`` (``"v":2``) — one log entry, with the fields of a version 1 ``op``. It is
uncommitted until a ``commit`` record covers it. ``"op":"NOOP"`` is the entry a new
leader appends at the start of its term (Raft §5.4.2); it changes no key. ``"SESSION"``
and ``"REQ"`` are client session entries (P6, ``miniredis.sessions``)::

    {"v":2,"kind":"op","epoch":T,"seq":S,"op":...,"key":...,...,"prev":<hex>,"hash":<hex>}

``commit`` — every entry up to (T, S) is committed. Written when a node applies
entries, without waiting for its fsync (a lost marker only means fewer entries count
as committed after a restart, and the leader commits them again)::

    {"v":2,"kind":"commit","epoch":T,"seq":S,"prev":<hex>,"hash":<hex>}

``truncate`` — the uncommitted entries after (T, S) are removed (a follower whose log
conflicts with the leader's, or a leader dropping an entry it never sent)::

    {"v":2,"kind":"truncate","epoch":T,"seq":S,"adopt":<hex>,"prev":<hex>,"hash":<hex>}

``op`` (``"v":3``, P9) — a log entry that carries the leader's timestamp, ``"ts_ms"``
(milliseconds, the clock expiry deadlines use): every node applies the entry at that
time (``replication.state_machine``). Otherwise the same as a version 2 ``op``, which
stays readable: it applies at the log clock, the largest timestamp applied before it
(before any, at the node's clock, as before P9)::

    {"v":3,"kind":"op","epoch":T,"seq":S,"op":...,...,"ts_ms":<int>,"prev":<hex>,"hash":<hex>}

Positions: an entry is identified by (term, sequence in that term), the epoch/seq of
version 1. (T, S) of a ``commit`` or ``truncate`` must be the last committed position or
an uncommitted entry after it: nothing committed is ever truncated.

Hash chain: both records link to the chain head (``prev``) and carry their own hash.
A ``commit`` leaves the head unchanged, so every node that appends the same entries
still builds the same chain however its markers fall. After a ``truncate`` the head is
``adopt``, which must equal the head right after entry (T, S): the entries that follow
continue the chain from (T, S), as on the leader. VERIFY checks both, and the ordering
rules of ``ledger.py`` (contiguous sequences within a term, a new term at 1) continue
from (T, S) after a truncate.
"""

from __future__ import annotations

from typing import Any

LOG_VERSION = 2
TS_VERSION = 3  # P9: a log entry with the leader's timestamp
ENTRY_VERSIONS = (LOG_VERSION, TS_VERSION)  # the versions of a log entry (an "op" record)
NOOP = "NOOP"
LOG_OPS = (NOOP, "SESSION", "REQ")  # entry-only operations (NOOP: P5; client sessions: P6)
_COMMIT_FIELDS = {"v", "kind", "epoch", "seq", "prev"}
_TRUNCATE_FIELDS = {"v", "kind", "epoch", "seq", "adopt", "prev"}

Position = tuple[int, int]


def known(version: Any, kind: Any) -> bool:
    """A log record version (not 1) and kind that exist."""
    return (version == LOG_VERSION and kind in ("op", "commit", "truncate")) or (
        version == TS_VERSION and kind == "op"
    )


def stamp(payload: dict[str, Any], ts_ms: int) -> None:
    """An entry payload with a timestamp becomes version 3 (before its ``prev``)."""
    if ts_ms:
        prev = payload.pop("prev")
        payload.update(v=TS_VERSION, ts_ms=int(ts_ms), prev=prev)


def op_fields(fields: set[str], version: Any) -> set[str]:
    return fields | {"ts_ms"} if version == TS_VERSION else fields


def bad_timestamp(payload: dict[str, Any]) -> bool:
    ts = payload.get("ts_ms", 0)
    return not isinstance(ts, int) or ts < 0


def head_at(state: Any, position: Position) -> str | None:
    """The chain head right after *position*, if it is the committed position or an
    uncommitted entry after it; else None (it may not be committed to or truncated to)."""
    if position == state.committed:
        return str(state.committed_head)
    for entry, head in state.tail:
        if entry == position:
            return str(head)
    return None


def check_log_record(state: Any, kind: str, payload: dict[str, Any]) -> str | None:
    """Check a version 2 ``commit`` or ``truncate`` record against the chain; returns
    the reason it is invalid, or None. The caller has checked the hash and ``prev``."""
    fields = {"commit": _COMMIT_FIELDS, "truncate": _TRUNCATE_FIELDS}[kind]
    if set(payload) != fields:
        return f"fields {sorted(payload)} do not match a {kind} record"
    epoch, seq = payload["epoch"], payload["seq"]
    if not isinstance(epoch, int) or not isinstance(seq, int) or epoch < 0 or seq < 0:
        return "epoch/seq must be non-negative integers"
    position = (epoch, seq)
    head = head_at(state, position)
    if head is None:
        return f"{kind} to ({epoch}, {seq}): not the committed position or an uncommitted entry"
    if kind == "truncate" and payload["adopt"] != head:
        return f"truncate to ({epoch}, {seq}) adopts a head other than that entry's"
    return None


def advance(state: Any, kind: str, payload: dict[str, Any], claimed: str) -> None:
    """Move the chain state past a valid record (any kind, any version)."""
    if kind == "commit":
        position = (payload["epoch"], payload["seq"])
        if position == state.committed:
            return  # a repeated marker
        state.committed_head = head_at(state, position)
        state.committed = position
        while state.tail and state.tail[0][0] != position:
            state.tail.pop(0)
            state.tail_records.pop(0)
        if state.tail:
            state.tail.pop(0)
            state.tail_records.pop(0)
        return
    if kind == "truncate":
        position = (payload["epoch"], payload["seq"])
        while state.tail and state.tail[-1][0] != position:
            state.tail.pop()
            state.tail_records.pop()
        state.head = payload["adopt"]
        state.epoch, state.seq = position
        return
    if kind == "op" and payload["v"] in ENTRY_VERSIONS:
        state.tail.append(((payload["epoch"], payload["seq"]), claimed))
        state.tail_records.append(state.records)  # its record number (counted before advance)
        return
    # A version 1 op, a checkpoint or a repair: state that is already decided.
    state.committed = (payload["epoch"], payload["seq"])
    state.committed_head = state.head
    state.tail.clear()
    state.tail_records.clear()


def commit_payload(head: str, position: Position) -> dict[str, Any]:
    return {"v": LOG_VERSION, "kind": "commit", "epoch": position[0], "seq": position[1], "prev": head}


def truncate_payload(head: str, position: Position, adopt: str) -> dict[str, Any]:
    return {
        "v": LOG_VERSION,
        "kind": "truncate",
        "epoch": position[0],
        "seq": position[1],
        "adopt": adopt,
        "prev": head,
    }
