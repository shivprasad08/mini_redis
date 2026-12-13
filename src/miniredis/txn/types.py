"""Shared 2PC vocabulary: transaction states, the Txn record and op conversions."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from miniredis.txn.proto import txn_pb2

PREPARING, PREPARED, COMMITTED, ABORTED, UNKNOWN, IN_DOUBT = (
    "PREPARING",
    "PREPARED",
    "COMMITTED",
    "ABORTED",
    "UNKNOWN",
    "IN_DOUBT",
)
DECIDED = (COMMITTED, ABORTED)
RESOLVE_INTERVAL_SECONDS = 0.3  # while undecided transactions are known
RESOLVE_IDLE_SECONDS = 3.0  # otherwise: poll the participants' in-doubt lists rarely
MAX_HISTORY = 500

# Every module of the package logs under the name it used before the split.
LOGGER_NAME = "miniredis.txn.manager"

Ops = list[tuple[str, bytes, bytes]]


class TxnUncertain(Exception):
    """COMMIT was decided durably but could not be applied by this node."""


class CoordinatorStopped(Exception):
    pass


@dataclass
class Txn:
    txid: str
    coordinator: str
    epoch: int
    ops: Ops
    participants: list[str]
    state: str = PREPARED
    reason: str = ""
    votes: dict[str, str] = field(default_factory=dict)
    fenced: bool = False  # a newer primary asked: this coordinator may no longer COMMIT
    applied: bool = False  # the TXN entry is applied to this node's store
    in_doubt: bool = False  # recovery found it blocked on an unreachable participant
    started_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    decided_ms: int | None = None

    @property
    def keys(self) -> set[bytes]:
        return {key for _, key, _ in self.ops}

    @property
    def display_state(self) -> str:
        if self.state == PREPARED and self.in_doubt:
            return IN_DOUBT
        return self.state

    def summary(self) -> dict[str, Any]:
        return {
            "txid": self.txid,
            "state": self.display_state,
            "coordinator": self.coordinator,
            "epoch": self.epoch,
            "ops": [{"op": op, "key": key.decode(errors="replace")} for op, key, _ in self.ops],
            "participants": self.participants,
            "votes": dict(self.votes),
            "reason": self.reason,
            "applied": self.applied,
            "started_ms": self.started_ms,
            "decided_ms": self.decided_ms,
        }


def ops_to_proto(ops: Ops) -> list[txn_pb2.TxnOp]:
    return [txn_pb2.TxnOp(op=op, key=key, value=value) for op, key, value in ops]


def ops_from_proto(ops) -> Ops:
    return [(o.op, bytes(o.key), bytes(o.value)) for o in ops]
