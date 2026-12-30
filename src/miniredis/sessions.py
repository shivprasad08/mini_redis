"""Client sessions: exactly-once writes on the Raft log (P6, Raft dissertation §6.3).

A client first opens a session, then numbers its writes and retries a write whose
outcome it does not know with the same number::

    SESSION OPEN                         -> "<term>.<seq>"  (the client id)
    REQ <client-id> <seq> <ack> SET k v  -> the reply of SET k v, applied at most once

Both go through the log as ordinary entries, so the session table is replicated
state: every node applies the same entries to the same table, a new leader has it,
restart replay rebuilds it, and snapshots, checkpoints and Merkle repairs carry it.

Log encoding (the entry fields of ``node_log.Write``, no new ledger record version):

* ``op="SESSION"``: ``value`` is ``{"at_ms": <leader wall clock>}``. The client id is
  the entry's log position, ``"<term>.<seq>"``, which every node knows.
* ``op="REQ"``: ``key`` is the client id, ``value`` is ``{"seq", "ack", "at_ms", "op",
  "key", "value", "ttl", "deadline_ms"}`` with the wrapped write's key and value in
  base64, so any bytes survive the JSON.

Applying a REQ entry: an unknown or expired session refuses it (``-ERR session
expired``, nothing applied); a sequence number with a cached reply returns that reply
and applies nothing; one at or below the client's acknowledgement, or below the
oldest reply kept, returns ``-ERR request already applied, reply discarded``;
anything else applies the write and caches its reply. ``ack`` (every reply up to it
was received) drops the cached replies up to it. A request answered without an entry
(DEL or EXPIRE of a missing key) is not recorded: nothing was applied, and a retry
(sent only because no reply arrived) may take effect at any point before its final
reply, which is still linearizable (``WritePath._session_check``).

Time: expiry uses the log's own clock, the largest ``at_ms`` applied so far, never a
node's local clock, so every node expires the same sessions at the same entry. A
leader whose clock runs ahead can expire sessions early; that refuses later requests
("session expired": the client learns its outcome is unknown) and never applies a
request twice. A session also leaves the table when 10,000 are open and a newer one
needs room (the least recently active goes).

Client ids are positions in the log, so they are guessable: until sessions are bound
to authenticated clients (P13), a client that guesses another's id and sequence
number can make the server answer that request from the other client's cache.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from miniredis.protocol import encode_bulk_string, encode_error, encode_integer, encode_simple_string

SESSION_OP = "SESSION"
REQ_OP = "REQ"
TTL_MS = 3_600_000
MAX_SESSIONS = 10_000
MAX_REPLIES = 64

EXPIRED = "ERR session expired"
DISCARDED = "ERR request already applied, reply discarded"
UNSUPPORTED = "ERR REQ supports SET, DEL and EXPIRE only"
NEEDS_LOG = "ERR sessions require the Raft log"
WRAPPABLE = frozenset({"SET", "DEL", "EXPIRE"})


@dataclass(frozen=True)
class Request:
    """The session fields of one REQ, while its wrapped command runs."""

    client_id: str
    seq: int
    ack: int


# Set by the REQ command around its wrapped command; read by WritePath.commit.
CURRENT: ContextVar[Request | None] = ContextVar("miniredis_session_request", default=None)


def client_id(position: tuple[int, int]) -> str:
    return f"{position[0]}.{position[1]}"


def session_value(at_ms: int) -> bytes:
    return json.dumps({"at_ms": int(at_ms)}).encode()


def req_value(
    request: Request, at_ms: int, op: str, key: bytes, value: bytes, ttl: int, deadline_ms: int
) -> bytes:
    fields = {
        "seq": request.seq,
        "ack": request.ack,
        "at_ms": int(at_ms),
        "op": op,
        "key": _b64(key),
        "value": _b64(value),
        "ttl": int(ttl),
        "deadline_ms": int(deadline_ms),
    }
    return json.dumps(fields, sort_keys=True).encode()


def decode(value: bytes) -> dict[str, Any]:
    """The JSON of a SESSION or REQ entry, with a REQ's key and value as bytes."""
    fields: dict[str, Any] = json.loads(value)
    for name in ("key", "value"):
        if name in fields:
            fields[name] = base64.b64decode(fields[name])
    return fields


def apply_write(store: Any, op: str, key: bytes, value: bytes, ttl: int, deadline_ms: int) -> bytes:
    """Apply a wrapped write to *store* and return the reply its command gives."""
    expires_at = deadline_ms / 1000.0 if deadline_ms > 0 else None
    if op == "SET":
        store.set(key, value, ttl_seconds=None if expires_at else (ttl or None), expires_at=expires_at)
        return encode_simple_string("OK")
    if op == "DEL":
        return encode_integer(store.delete(key))
    if op == "EXPIRE":
        return encode_integer(store.expire_at(key, expires_at) if expires_at else store.expire(key, ttl))
    raise ValueError(f"REQ entry wraps an unsupported operation {op!r}")


def apply_entry(
    store: Any,
    position: tuple[int, int],
    op: str,
    key: bytes,
    value: bytes,
    run: Callable[[], bytes] | None = None,
) -> bytes:
    """Apply a SESSION or REQ entry at *position* to ``store.sessions`` (and a new
    request's write to *store*); returns the client's reply. *run* replaces the
    generic write (the leader applies its own client's write with its command)."""
    fields = decode(value)
    if op == SESSION_OP:
        return store.sessions.open(client_id(position), fields["at_ms"])

    def generic() -> bytes:
        return apply_write(
            store, fields["op"], fields["key"], fields["value"], fields["ttl"], fields["deadline_ms"]
        )

    return store.sessions.apply(key.decode(), fields, run or generic)


@dataclass
class Session:
    active_ms: int
    lowest_kept: int = 1  # sequence numbers below this have no reply cached any more
    replies: dict[int, bytes] = field(default_factory=dict)


class SessionTable:
    """The replicated session table. Changed only by applying log entries (``open``,
    ``apply``) or by installing a leader's state (``restore``)."""

    def __init__(
        self, ttl_ms: int = TTL_MS, max_sessions: int = MAX_SESSIONS, max_replies: int = MAX_REPLIES
    ) -> None:
        self.ttl_ms = ttl_ms
        self.max_sessions = max_sessions
        self.max_replies = max_replies
        self.clock_ms = 0  # the largest at_ms applied: the log's clock
        self.sessions: dict[str, Session] = {}

    def __len__(self) -> int:
        return len(self.sessions)

    def _live(self, client: str, now_ms: int) -> Session | None:
        session = self.sessions.get(client)
        if session is None or now_ms - session.active_ms > self.ttl_ms:
            return None
        return session

    @staticmethod
    def _answered(session: Session, seq: int) -> bytes | None:
        if seq in session.replies:
            return session.replies[seq]
        if seq < session.lowest_kept:
            return encode_error(DISCARDED)
        return None

    def check(self, request: Request, now_ms: int) -> bytes | None:
        """The leader's check before proposing a REQ: the reply to send without
        proposing it (expired session, or already applied), else None."""
        session = self._live(request.client_id, max(self.clock_ms, now_ms))
        if session is None:
            return encode_error(EXPIRED)
        return self._answered(session, request.seq)

    def open(self, client: str, at_ms: int) -> bytes:
        """Apply a SESSION entry; returns the reply (the client id)."""
        self.clock_ms = max(self.clock_ms, int(at_ms))
        for expired in [c for c in self.sessions if self._live(c, self.clock_ms) is None]:
            del self.sessions[expired]
        while len(self.sessions) >= self.max_sessions:
            del self.sessions[min(self.sessions, key=lambda c: (self.sessions[c].active_ms, c))]
        self.sessions[client] = Session(self.clock_ms)
        return encode_bulk_string(client.encode())

    def apply(self, client: str, fields: dict[str, Any], run: Callable[[], bytes]) -> bytes:
        """Apply a REQ entry: *run* applies the wrapped write and returns its reply,
        and is called only for a request not applied before."""
        self.clock_ms = max(self.clock_ms, int(fields["at_ms"]))
        session = self._live(client, self.clock_ms)
        if session is None:
            self.sessions.pop(client, None)
            return encode_error(EXPIRED)
        session.active_ms = self.clock_ms
        ack, seq = int(fields["ack"]), int(fields["seq"])
        if ack >= session.lowest_kept:
            session.replies = {s: r for s, r in session.replies.items() if s > ack}
            session.lowest_kept = ack + 1
        answered = self._answered(session, seq)
        if answered is not None:
            return answered
        reply = run()
        session.replies[seq] = reply
        while len(session.replies) > self.max_replies:
            oldest = min(session.replies)
            del session.replies[oldest]
            session.lowest_kept = oldest + 1
        return reply

    # ── state transfer: ledger checkpoints and repairs, snapshot RPCs ──

    def state(self) -> dict[str, Any] | None:
        """The table as JSON (None when it was never used)."""
        if not self.sessions and not self.clock_ms:
            return None
        return {
            "clock_ms": self.clock_ms,
            "sessions": {
                c: [s.active_ms, s.lowest_kept, {str(q): _b64(r) for q, r in s.replies.items()}]
                for c, s in self.sessions.items()
            },
        }

    def restore(self, state: dict[str, Any] | None) -> None:
        """Replace the table with a leader's (``state()`` form; None: empty)."""
        state = state or {}
        self.clock_ms = int(state.get("clock_ms", 0))
        self.sessions = {
            c: Session(int(active), int(kept), {int(q): base64.b64decode(r) for q, r in replies.items()})
            for c, (active, kept, replies) in state.get("sessions", {}).items()
        }

    def messages(self, pb2: Any) -> list[Any]:
        """The table as ``ClientSession`` messages (the clock is sent beside them)."""
        return [
            pb2.ClientSession(
                client_id=c,
                last_active_ms=s.active_ms,
                lowest_kept=s.lowest_kept,
                replies=[pb2.CachedReply(seq=q, reply=r) for q, r in sorted(s.replies.items())],
            )
            for c, s in self.sessions.items()
        ]


def state_from_messages(messages: Any, clock_ms: int) -> dict[str, Any] | None:
    """``SessionTable.state()`` from a snapshot's ``ClientSession`` messages."""
    table = SessionTable()
    table.clock_ms = int(clock_ms)
    for m in messages:
        table.sessions[m.client_id] = Session(
            int(m.last_active_ms), int(m.lowest_kept), {int(r.seq): bytes(r.reply) for r in m.replies}
        )
    return table.state()


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")
