"""The replicated state machine as one snapshot (P7, Raft §7): capture and restore.

Not the Chandy-Lamport snapshots of ``snapshot.py`` (M17, lab mode): this is the
state a Raft node has applied, taken so the log before it can be deleted and sent to
a follower that needs entries the leader no longer has (InstallSnapshot).

``SnapshotState`` holds everything replicated, at one applied position:

* the keyspace: keys, values and TTL deadlines (absolute, on the corrected wall clock;
  a key past its deadline that was not evicted yet is kept, so a restore is exact);
* fencing watermarks;
* the client session table (``sessions``: last activity, the lowest sequence still
  answered, the cached replies) and its log clock;
* the transaction table: every known transaction with its state, operations,
  participants and votes, and the key locks of the prepared ones;
* the committed voter configuration (not on the log until P8: an install adopts it
  only when its version is higher, ``ConfigManager``);
* the history digest and the position, and the ledger's chain head right after it
  (the hash of its last entry): the kept log must continue from exactly that head.

``capture`` runs on the event loop in one synchronous step and shares nothing
mutable with live state: the keyspace and the flat maps are copied (their values are
immutable bytes, strings and floats); sessions and transactions, which hold nested
mutable objects, become tuples of frozen records. The worker thread that serializes
it (``state_snapshot_codec``) never sees an object the loop can change.

A snapshot holds committed state only: capture requires applied == commit (always
true on a follower and a quorum leader at rest; an async leader that applied entries
ahead of the commit waits until the commit catches up, see ``snapshot_wiring``).

``restore`` replaces the state in one synchronous step. ``install=True`` (a leader's
snapshot) merges the transaction table instead of replacing it: local prepared
transactions and their locks stay (they are this node's 2PC votes), the leader's
applied transactions are marked applied here, so a later duplicate TXN entry is
skipped.

``REPLICATED`` and ``NODE_LOCAL`` name every attribute of the objects that hold state;
``tests/test_state_snapshot.py`` fails when an attribute is in neither, so a new
replicated field cannot be left out of the snapshot unnoticed.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from miniredis.mutex.protocol import FencingToken
from miniredis.sessions import Session

logger = logging.getLogger(__name__)

FORMAT_VERSION = 1
Position = tuple[int, int]

# Every attribute of each state-holding object, replicated (captured) or node-local.
REPLICATED: dict[str, frozenset[str]] = {
    "Store": frozenset({"_data", "_expiries", "_fencing_watermarks", "sessions"}),
    "SessionTable": frozenset({"clock_ms", "sessions"}),
    "Session": frozenset({"active_ms", "lowest_kept", "replies"}),
    "Participant": frozenset({"txns", "locks"}),
    "Txn": frozenset(
        {
            "txid",
            "coordinator",
            "epoch",
            "ops",
            "participants",
            "state",
            "reason",
            "votes",
            "fenced",
            "applied",
            "in_doubt",
            "started_ms",
            "decided_ms",
        }
    ),
    "ReplicationProgress": frozenset(
        {"_epoch", "_last_applied_sequence", "_history_digest", "_log_position"}
    ),
}
NODE_LOCAL: dict[str, dict[str, str]] = {
    "Store": {
        "_clock": "this node's corrected wall clock",
        "_versions": "WATCH counters; a restore bumps the generation instead",
        "_generation": "WATCH: bumped by every restore",
        "mutation_count": "counts local changes (repair detects concurrent writes)",
        "_merkle": "derived from the keys; rebuilt by a restore",
        "_read_floor": "the latest read time on this node (reads never go back)",
    },
    "SessionTable": {
        "ttl_ms": "configuration",
        "max_sessions": "configuration",
        "max_replies": "configuration",
    },
    "Session": {},
    "Participant": {
        "node_id": "identity",
        "_ledger": "this node's ledger",
        "_fence_epoch": "callback",
    },
    "Txn": {},
    "ReplicationProgress": {
        "_node_id": "identity",
        "_role": "this node's role",
        "_gap_detected": "Bully/Ring replication checks; restore clears them",
        "_gap_expected_sequence": "Bully/Ring replication checks",
        "_gap_observed_sequence": "Bully/Ring replication checks",
        "_history_mismatch": "re-sync flag; restore clears it",
        "_lock": "a thread lock",
    },
}


@dataclass(frozen=True)
class SessionState:
    client: str
    active_ms: int
    lowest_kept: int
    replies: tuple[tuple[int, bytes], ...]


@dataclass(frozen=True)
class TxnState:
    txid: str
    coordinator: str
    epoch: int
    ops: tuple[tuple[str, bytes, bytes], ...]
    participants: tuple[str, ...]
    state: str
    reason: str
    votes: tuple[tuple[str, str], ...]
    fenced: bool
    applied: bool
    in_doubt: bool
    started_ms: int
    decided_ms: int | None


@dataclass(frozen=True)
class SnapshotState:
    position: Position  # the last entry the state includes: applied == committed
    chain_head: str  # the ledger's chain head right after that entry ("" without a ledger)
    history_digest: str
    keys: dict[bytes, bytes]  # owned by the snapshot: never the store's dict
    expiries: dict[bytes, float]
    watermarks: dict[bytes, str]
    session_clock_ms: int
    sessions: tuple[SessionState, ...]
    txns: tuple[TxnState, ...]
    locks: tuple[tuple[bytes, str], ...]
    config: dict[str, Any] | None  # VoterConfig.to_json(), None without membership
    format: int = FORMAT_VERSION


class NotCommitted(AssertionError):
    """Capture was asked for state that includes entries not committed yet."""


class StateMachine:
    """The node's replicated state, as one object to capture and restore."""

    def __init__(
        self,
        store: Any,
        progress: Any = None,
        participant: Any = None,
        config: Callable[[], Any] | None = None,
        adopt_config: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.store = store
        self.progress = progress
        self.participant = participant  # txn.participant.Participant
        self._config = config  # the committed VoterConfig
        self._adopt_config = adopt_config  # adopts a snapshot's configuration if its version is higher

    def capture(
        self, position: Position, chain_head: str, applied: Position, commit: Position
    ) -> SnapshotState:
        """The state at *position*, in one synchronous step (no await)."""
        if applied != commit or position != applied:
            raise NotCommitted(f"capture at {position}: applied {applied}, commit {commit}")
        store = self.store
        table = store.sessions
        txns: tuple[TxnState, ...] = ()
        locks: tuple[tuple[bytes, str], ...] = ()
        if self.participant is not None:
            txns = tuple(_txn_state(t) for t in self.participant.txns.values())
            locks = tuple(self.participant.locks.items())
        config = self._config() if self._config is not None else None
        return SnapshotState(
            position=position,
            chain_head=chain_head,
            history_digest=self.progress.snapshot().history_digest if self.progress is not None else "",
            keys=dict(store._data),
            expiries=dict(store._expiries),
            watermarks={k: str(t) for k, t in store._fencing_watermarks.items()},
            session_clock_ms=table.clock_ms,
            sessions=tuple(
                SessionState(c, s.active_ms, s.lowest_kept, tuple(sorted(s.replies.items())))
                for c, s in table.sessions.items()
            ),
            txns=txns,
            locks=locks,
            config=config.to_json() if config is not None else None,
        )

    def restore(self, snap: SnapshotState, *, install: bool = False) -> None:
        """Replace the state with *snap* in one synchronous step. With *install* (a
        leader's snapshot) the transaction table is merged, not replaced."""
        if snap.format != FORMAT_VERSION:
            raise ValueError(f"unsupported snapshot format {snap.format}")
        store = self.store
        store.replace_all([], {})  # bumps the WATCH generation, resets the Merkle tree
        store._data = dict(snap.keys)
        store._expiries = dict(snap.expiries)
        store._fencing_watermarks = {k: FencingToken.from_str(t) for k, t in snap.watermarks.items()}
        store._merkle.reset(store._data.keys())
        table = store.sessions
        table.clock_ms = snap.session_clock_ms
        table.sessions = {
            s.client: Session(s.active_ms, s.lowest_kept, dict(s.replies)) for s in snap.sessions
        }
        if self.participant is not None:
            if install:
                _merge_txns(self.participant, snap)
            else:
                self.participant.txns.clear()
                for state in snap.txns:
                    self.participant.txns[state.txid] = _txn(state)
                self.participant.locks = dict(snap.locks)
        if self.progress is not None:
            role = self.progress.snapshot().role
            self.progress.restore_from_snapshot(
                epoch=snap.position[0],
                sequence=snap.position[1],
                history_digest=snap.history_digest,
                role=role,
                log_position=snap.position,
            )
        if snap.config is not None and self._adopt_config is not None:
            self._adopt_config(snap.config)


def _txn_state(txn: Any) -> TxnState:
    return TxnState(
        txn.txid,
        txn.coordinator,
        int(txn.epoch),
        tuple((op, bytes(k), bytes(v)) for op, k, v in txn.ops),
        tuple(txn.participants),
        txn.state,
        txn.reason,
        tuple(sorted(txn.votes.items())),
        txn.fenced,
        txn.applied,
        txn.in_doubt,
        int(txn.started_ms),
        txn.decided_ms,
    )


def _txn(state: TxnState) -> Any:
    from miniredis.txn.types import Txn

    return Txn(
        state.txid,
        state.coordinator,
        state.epoch,
        list(state.ops),
        list(state.participants),
        state.state,
        state.reason,
        dict(state.votes),
        state.fenced,
        state.applied,
        state.in_doubt,
        state.started_ms,
        state.decided_ms,
    )


def _merge_txns(participant: Any, snap: SnapshotState) -> None:
    """Install: local transactions stay (with their locks); a transaction the leader
    applied is applied here too (released if it was prepared here, recorded if unknown,
    so its TXN entry is never applied twice)."""
    participant.merge_snapshot_states([(t.txid, t.state, t.applied) for t in snap.txns])
    for state in snap.txns:
        if state.applied and state.txid not in participant.txns:
            participant.on_applied(state.txid, list(state.ops))
