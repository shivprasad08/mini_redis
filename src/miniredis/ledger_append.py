"""The ledger's own records, encoded once and checked cheaply (P9, a1 + a2).

``WriteLedger._append`` used to run the full replay verifier (``check_record``) on every
record the node had just built, on a copy of the chain state, and to encode the record
twice (once for its hash, once for the line). For the records this node builds from its
own state (``op``, ``commit``, ``truncate``, ``txn``), :func:`prepare` now:

* encodes the record once and splices its hash into the sorted key order (canonical JSON
  has sorted keys, so the line is the hash input with ``"hash":"<hex>",`` inserted);
* checks only what protects the chain: ``prev`` is the current head, and the epoch/seq
  order (``op``), the commit/truncate position (``commit``, ``truncate``) or the phase
  (``txn``); :func:`advance_own` then moves the chain state in place, after the write;
* every ``SAMPLE_EVERY``-th record (and every record with ``MINIREDIS_LEDGER_SELF_CHECK=1``)
  also re-parses its encoded line and runs the full ``check_record`` on it, as replay will,
  so a systematic encoding bug surfaces within seconds, not at the next restart.

Checkpoints and repairs (rare, carrying another node's snapshot or repair data) keep the
full check. Replay and VERIFY still run the full check on every record.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import os
from typing import Any

from miniredis import ledger_log
from miniredis.ledger import (
    OPS,
    TXN_PHASES,
    ChainState,
    LedgerCorruptionError,
    canonical_json,
    check_record,
)

SAMPLE_EVERY = 1 if os.environ.get("MINIREDIS_LEDGER_SELF_CHECK") == "1" else 64
FAST_KINDS = ("op", "commit", "truncate", "txn")
_counter = itertools.count(1)


def encode(payload: dict[str, Any]) -> tuple[str, bytes]:
    """The record's hash and its line (canonical JSON with the hash, then a newline),
    byte-identical to ``canonical_json({**payload, "hash": digest}) + b"\\n"``."""
    body = canonical_json(payload)
    digest = hashlib.sha256(body).hexdigest()
    hashed = b'"hash":"' + digest.encode("ascii") + b'"'
    before = [k for k in payload if k < "hash"]
    after = [k for k in payload if k > "hash"]
    if any(isinstance(payload[k], (dict, list)) for k in before):
        # A nested value before the hash could hold the key searched for below: encode
        # the whole record again (checkpoint and repair records only).
        return digest, canonical_json({**payload, "hash": digest}) + b"\n"
    if not after:
        return digest, body[:-1] + (b"," if before else b"") + hashed + b"}\n"
    # Every value before the splice point is a scalar, and a JSON string cannot contain
    # an unescaped quote, so the first '"<key>":' is that key at the top level.
    at = body.index(b'"' + min(after).encode("ascii") + b'":')
    return digest, body[:at] + hashed + b"," + body[at:] + b"\n"


def prepare(state: ChainState, payload: dict[str, Any]) -> tuple[str, bytes, ChainState | None]:
    """Encode and check one record before it is written (raises LedgerCorruptionError).
    Returns its hash, its line, and either the chain state after it (the full check ran
    on a copy: adopt it after the write) or None (call :func:`advance_own` after the write)."""
    digest, line = encode(payload)
    kind = payload.get("kind")
    if kind not in FAST_KINDS or next(_counter) % SAMPLE_EVERY == 0:
        trial = state.copy()
        check_record(trial, state.records + 1, json.loads(line))  # as replay reads it
        if kind in FAST_KINDS:
            fast = state.copy()
            _check_own(fast, payload, state.records + 1)
            advance_own(fast, payload, digest)
            if fast != trial:
                raise LedgerCorruptionError(state.records + 1, "fast path disagrees with the full check")
        return digest, line, trial
    _check_own(state, payload, state.records + 1)
    return digest, line, None


def _check_own(state: ChainState, payload: dict[str, Any], line_no: int) -> None:
    """The checks that protect the chain, for a record this node built (no state change)."""
    kind = payload["kind"]
    if payload["prev"] != state.head:
        raise LedgerCorruptionError(
            line_no, "previous-hash link broken (record removed, inserted or reordered)"
        )
    if kind == "txn":
        if payload["phase"] not in TXN_PHASES:
            raise LedgerCorruptionError(line_no, f"invalid txn record phase {payload['phase']!r}")
        return
    if kind in ("commit", "truncate"):
        reason = ledger_log.check_log_record(state, kind, payload)
        if reason is not None:
            raise LedgerCorruptionError(line_no, reason)
        return
    epoch, seq = payload["epoch"], payload["seq"]
    if (
        payload["v"] not in ledger_log.ENTRY_VERSIONS and state.tail
    ):  # checked before the op name, as replay does
        raise LedgerCorruptionError(line_no, "version 1 op after uncommitted log entries")
    entry = payload["v"] in ledger_log.ENTRY_VERSIONS
    if payload["op"] not in OPS and not (entry and payload["op"] in ledger_log.LOG_OPS):
        raise LedgerCorruptionError(line_no, f"unknown operation {payload['op']!r}")
    if state.records and epoch < state.epoch:
        raise LedgerCorruptionError(line_no, f"epoch {epoch} is older than {state.epoch}")
    if state.records and epoch == state.epoch:
        if seq != state.seq + 1:
            raise LedgerCorruptionError(
                line_no, f"sequence {seq} does not follow {state.seq} in epoch {epoch}"
            )
    elif seq != 1:
        raise LedgerCorruptionError(line_no, f"epoch {epoch} must start at sequence 1, got {seq}")


def advance_own(state: ChainState, payload: dict[str, Any], digest: str) -> None:
    """Move the chain state past a record :func:`prepare` checked (in place, after the
    write), exactly as ``check_record`` moves it."""
    kind = payload["kind"]
    if kind == "txn":
        state.head = digest
        state.records += 1
        return
    if kind in ("commit", "truncate"):
        ledger_log.advance(state, kind, payload, digest)
        state.records += 1
        return
    state.head = digest
    state.epoch, state.seq = payload["epoch"], payload["seq"]
    state.records += 1
    ledger_log.advance(state, kind, payload, digest)
