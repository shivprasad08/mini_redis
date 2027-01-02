"""
M24 — Smart distributed client that follows the current primary.

Discovery: the client asks every configured node for ``ROLE`` (JSON: role,
election epoch, known primary, replication progress) and routes to the node
that reports ``role=primary`` and ``accepts_writes`` with the highest epoch.
The result is cached until a request fails, then rediscovered.

Retry rules (``max_attempts`` total tries; before the n-th retry the client waits a
random 50-100% of ``min(backoff * 2**(n-1), 2 s)``: exponential, bounded, with jitter so
clients refused together do not retry together; only a ``-LEADER`` redirect is
followed at once):

* **Reads** (GET/EXISTS) are idempotent: any connection failure or
  not-primary reply triggers rediscovery and a retry.
* **Writes** (SET/DEL/EXPIRE) are re-sent freely when the server *definitely*
  did not apply them: the connection could not be opened (nothing sent), or
  the server answered "not primary" / "minority partition" / "READONLY" /
  "quorum not reached, write not applied".
* **Sessions** (P6, Raft log clusters): the client opens a session (``SESSION
  OPEN``) and sends each SET/DEL/EXPIRE as ``REQ <client-id> <seq> <ack> ...``.
  A write whose outcome is unknown (sent but no reply, or ``-ERR write outcome
  unknown (...)``) is retried with the *same* seq, so the server applies it at
  most once and answers a duplicate with the first reply. ``-ERR session
  expired`` on a first attempt (nothing applied) opens a new session and sends
  again; after an unknown outcome it raises ``UncertainWriteError`` (the old
  session cannot tell whether the write was applied). A cluster without the
  Raft log (Bully, Ring) answers ``SESSION OPEN`` with an error: the client then
  sends plain writes, and an unknown outcome raises ``UncertainWriteError``
  without a retry (a re-sent plain write could apply twice). ``sessions=False``
  does the same on any cluster. At most 64 seqs of a session are outstanding (its
  newest seq is at most 64 past its oldest unanswered one); more writes queue, so
  the server never evicts a reply this client may still retry.
* **Redirects** (P6, Raft log nodes): ``-LEADER <node-id> <host:port>`` (nothing
  applied) sends the request to that leader at once, at the address this client already
  uses for that node id if it knows one (ROLE ``node_id``; the redirect carries the
  cluster-internal address), else at the one given. ``-TRYAGAIN ...`` (no leader yet,
  leader not ready, read not confirmed: nothing applied or read) retries after the backoff.
  ``-TRYAGAIN server busy, too many writes in flight`` (admission control, P9: nothing
  applied) retries the same leader after the backoff, without rediscovery.
  A transaction answered ``-LEADER`` (EXEC refused before any 2PC round) is replayed
  whole on the leader, WATCH included: the pipelined block re-takes its WATCH there, so
  it is the same as sending the block to the leader first.
* **Transactions** (``transaction``: WATCH/MULTI/ops/EXEC on one connection)
  follow the write rules: retried elsewhere only if EXEC was definitely not
  executed (connection refused, or "not primary"/"minority" before any 2PC
  round, and no WATCH keys — a WATCH is only meaningful on the node it was
  taken on). A lost connection after EXEC was sent, or an ``UNCERTAIN`` reply,
  raises ``UncertainWriteError``; an abort is returned with its reason.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
from collections.abc import Sequence
from typing import Any

from miniredis.protocol import CommandParser, ErrorReply, encode_array, encode_bulk_string
from miniredis.redirect import APPLYING, BUSY, parse_leader
from miniredis.sessions import WRAPPABLE
from miniredis.smart_client_sessions import (  # noqa: F401  (re-exported)
    ClusterUnavailableError,
    CommandError,
    SessionWrites,
    SmartClientError,
    UncertainWriteError,
    _NotApplied,
)

logger = logging.getLogger(__name__)

# Server errors meaning "this node did not apply the write; another may".
_RETRYABLE_ERRORS = ("node is not primary", "minority partition", "READONLY", "write not applied", "TRYAGAIN")
MAX_BACKOFF_S = 2.0


def retry_delay(backoff: float, attempt: int) -> float:
    """The wait before retry *attempt* (1, 2, ...): exponential, at most MAX_BACKOFF_S,
    a random 50-100% of it (jitter)."""
    return min(backoff * 2 ** (attempt - 1), MAX_BACKOFF_S) * random.uniform(0.5, 1.0)


# Server errors meaning "the write may still be applied": surfaced, never re-sent (P5).
_OUTCOME_UNKNOWN = "outcome unknown"


class SmartClient(SessionWrites):
    def __init__(
        self,
        nodes: Sequence[str],
        timeout: float = 2.0,
        max_attempts: int = 4,
        backoff: float = 0.2,
        sessions: bool = True,
    ) -> None:
        if not nodes:
            raise ValueError("at least one node address (host:port) is required")
        self.nodes = list(nodes)
        self._bootstrap = set(self.nodes)  # configured addresses are never dropped
        self.timeout = timeout
        self.max_attempts = max_attempts
        self.backoff = backoff
        self.primary: str | None = None
        self.rediscoveries = 0
        self.busy_refusals = 0  # -TRYAGAIN server busy replies (retried at the same leader)
        self.redirects = 0  # -LEADER replies followed
        self.addresses: dict[str, str] = {}  # node id -> the address this client reaches it at
        self._init_sessions(sessions)

    # ── low level ────────────────────────────────────────────────────

    async def _call(self, address: str, *args: bytes) -> Any:
        """Send one command; raises _NotApplied if nothing could be sent,
        ConnectionError/TimeoutError if it was sent but no reply arrived."""
        host, port = address.rsplit(":", 1)
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(host, int(port)), self.timeout)
        except (TimeoutError, OSError) as exc:
            raise _NotApplied(f"cannot connect to {address}: {exc!r}") from None
        try:
            writer.write(encode_array([encode_bulk_string(a) for a in args]))
            await writer.drain()
            parser = CommandParser()
            while True:
                chunk = await asyncio.wait_for(reader.read(65536), self.timeout)
                if not chunk:
                    raise ConnectionError(f"{address} closed the connection before replying")
                parser.feed(chunk)
                reply = parser.try_parse_response()
                if reply is not CommandParser._INCOMPLETE:
                    return reply
        finally:
            writer.close()

    async def _call_many(self, address: str, commands: list[list[bytes]]) -> list[Any]:
        """Pipeline several commands on one connection (MULTI/EXEC needs that)."""
        host, port = address.rsplit(":", 1)
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(host, int(port)), self.timeout)
        except (TimeoutError, OSError) as exc:
            raise _NotApplied(f"cannot connect to {address}: {exc!r}") from None
        try:
            writer.write(b"".join(encode_array([encode_bulk_string(a) for a in cmd]) for cmd in commands))
            await writer.drain()
            parser = CommandParser()
            replies: list[Any] = []
            while len(replies) < len(commands):
                reply = parser.try_parse_response()
                if reply is not CommandParser._INCOMPLETE:
                    replies.append(reply)
                    continue
                chunk = await asyncio.wait_for(reader.read(65536), self.timeout)
                if not chunk:
                    raise ConnectionError(f"{address} closed the connection before replying")
                parser.feed(chunk)
            return replies
        finally:
            writer.close()

    async def role(self, address: str) -> dict[str, Any] | None:
        try:
            reply = await self._call(address, b"ROLE")
        except (TimeoutError, _NotApplied, OSError):
            return None
        if not isinstance(reply, bytes):
            return None
        info = json.loads(reply)
        info["address"] = address
        if info.get("node_id"):
            self.addresses[info["node_id"]] = address
        return info

    # ── discovery ────────────────────────────────────────────────────

    async def members(self) -> dict[str, Any] | None:
        """MEMBERS from the first reachable node in configured order (gossip view +
        voter config). All nodes are asked concurrently, so unreachable nodes cost one
        timeout in total instead of one each."""

        async def one(address: str) -> dict[str, Any] | None:
            try:
                reply = await self._call(address, b"MEMBERS")
            except (TimeoutError, _NotApplied, OSError):
                return None
            return json.loads(reply) if isinstance(reply, bytes) else None

        replies = await asyncio.gather(*(one(a) for a in self.nodes))
        return next((r for r in replies if r is not None), None)

    async def refresh_members(self) -> None:
        """Add members learned through gossip and drop learned ones that left the
        configuration; the configured (bootstrap) nodes always stay."""
        report = await self.members()
        if report is None:
            return
        current = set()
        for member in report["members"]:
            address = member.get("tcp_address")
            is_member = member.get("voter") or member.get("learner")
            if address and is_member and member.get("status") != "LEFT":
                current.add(address)
                if member.get("status") != "DEAD" and address not in self.nodes:
                    self.nodes.append(address)
        self.nodes = [a for a in self.nodes if a in self._bootstrap or a in current]

    async def discover(self) -> str:
        await self.refresh_members()
        roles = await asyncio.gather(*(self.role(a) for a in self.nodes))
        primaries = [r for r in roles if r and r.get("role") == "primary" and r.get("accepts_writes")]
        if not primaries:
            self.primary = None
            raise ClusterUnavailableError("no reachable node currently accepts writes as primary")
        best = max(primaries, key=lambda r: r.get("epoch", 0))
        if best["address"] != self.primary:
            logger.info("smart client: primary is %s (%s)", best.get("node_id"), best["address"])
        self.primary = best["address"]
        return self.primary

    async def status(self) -> dict[str, Any]:
        """Per-node role, health and replication lag (used by the M25 gateway)."""
        await self.refresh_members()
        roles = await asyncio.gather(*(self.role(a) for a in self.nodes))
        primary = max(
            (r for r in roles if r and r.get("role") == "primary" and r.get("accepts_writes")),
            key=lambda r: r.get("epoch", 0),
            default=None,
        )
        nodes = []
        for address, info in zip(self.nodes, roles, strict=False):
            if info is None:
                nodes.append({"address": address, "healthy": False, "role": "unreachable"})
                continue
            entry = {"healthy": True, **info, "lag": None}
            if primary is not None and info.get("replication_epoch") == primary.get("replication_epoch"):
                entry["lag"] = primary["last_applied_sequence"] - info["last_applied_sequence"]
            nodes.append(entry)
        return {
            "primary": primary.get("node_id") if primary else None,
            "primary_address": primary["address"] if primary else None,
            "epoch": primary.get("epoch") if primary else None,
            "available": primary is not None,
            "nodes": nodes,
        }

    def follow(self, message: str) -> bool:
        """Route to the leader a ``-LEADER`` reply names; False if it is not one."""
        named = parse_leader(message)
        if named is None:
            return False
        node_id, address = named
        target = self.addresses.get(node_id, address)
        if target not in self.nodes:
            self.nodes.append(target)  # learned, dropped again by refresh_members if it left
        logger.info("smart client: redirected to leader %s (%s)", node_id, target)
        self.primary = target
        self.redirects += 1
        return True

    def _forget_primary_unless_busy(self, message: str) -> None:
        """After a retryable refusal: rediscover, unless the leader is only busy or a
        committed transaction's keys are not released yet (2PC)."""
        if BUSY in message:
            self.busy_refusals += 1
        elif APPLYING not in message:
            self.primary = None
            self.rediscoveries += 1

    # ── routed execution ─────────────────────────────────────────────

    async def execute(self, *args: str | bytes, write: bool) -> Any:
        raw = [a if isinstance(a, bytes) else str(a).encode() for a in args]
        if write and self.sessions and raw[0].decode(errors="replace").upper() in WRAPPABLE:
            return await self._session_write(raw)
        return await self._send(raw, write)

    async def _send(self, raw: list[bytes], write: bool) -> Any:
        last: Exception | None = None
        redirected = False
        for attempt in range(self.max_attempts):
            if attempt and not redirected:
                await asyncio.sleep(retry_delay(self.backoff, attempt))
            redirected = False
            try:
                address = self.primary or await self.discover()
            except ClusterUnavailableError as exc:
                last = exc
                continue
            try:
                reply = await self._call(address, *raw)
            except _NotApplied as exc:
                last, self.primary = exc, None
                self.rediscoveries += 1
                continue
            except (TimeoutError, OSError) as exc:
                if write:
                    self.primary = None
                    raise UncertainWriteError(
                        f"{raw[0].decode()} sent to {address} but no reply ({exc!r}); "
                        "outcome unknown, not retried"
                    ) from None
                last, self.primary = exc, None
                self.rediscoveries += 1
                continue
            if isinstance(reply, ErrorReply):
                if write and _OUTCOME_UNKNOWN in reply.message:
                    raise UncertainWriteError(reply.message)
                if self.follow(reply.message):
                    last, redirected = CommandError(reply.message), True
                    continue
                if any(marker in reply.message for marker in _RETRYABLE_ERRORS):
                    last = CommandError(reply.message)
                    self._forget_primary_unless_busy(reply.message)
                    continue
                raise CommandError(reply.message)
            return reply
        raise ClusterUnavailableError(f"gave up after {self.max_attempts} attempts: {last}")

    async def get(self, key: str | bytes) -> bytes | None:
        return await self.execute(b"GET", key, write=False)

    async def set(self, key: str | bytes, value: str | bytes, ex: int | None = None) -> None:
        args = [b"SET", key, value] + ([b"EX", str(ex)] if ex else [])
        await self.execute(*args, write=True)

    async def delete(self, key: str | bytes) -> int:
        return await self.execute(b"DEL", key, write=True)

    async def transaction(self, ops: Sequence[tuple[str, ...]], watch: Sequence[str] = ()) -> dict[str, Any]:
        """Atomic multi-key SET/DEL through 2PC. Returns
        ``{"committed": True, "results": [...]}`` or ``{"committed": False, "reason": ...}``."""
        commands: list[list[bytes]] = []
        if watch:
            commands.append([b"WATCH", *[w.encode() if isinstance(w, str) else w for w in watch]])
        commands.append([b"MULTI"])
        for op in ops:
            commands.append([a if isinstance(a, bytes) else str(a).encode() for a in op])
        commands.append([b"EXEC"])
        last: Exception | None = None
        redirected = False
        for attempt in range(self.max_attempts):
            if attempt and not redirected:
                await asyncio.sleep(retry_delay(self.backoff, attempt))
            redirected = False
            try:
                address = self.primary or await self.discover()
            except ClusterUnavailableError as exc:
                last = exc
                continue
            try:
                replies = await self._call_many(address, commands)
            except _NotApplied as exc:
                last, self.primary = exc, None
                self.rediscoveries += 1
                continue
            except (TimeoutError, OSError) as exc:
                self.primary = None
                raise UncertainWriteError(
                    f"EXEC sent to {address} but no reply ({exc!r}); transaction outcome unknown, not retried"
                ) from None
            queued = replies[:-1]
            bad = next((r for r in queued if isinstance(r, ErrorReply)), None)
            if bad is not None:
                raise CommandError(bad.message)
            result = replies[-1]
            if isinstance(result, ErrorReply):
                message = result.message
                if message.startswith("UNCERTAIN") or _OUTCOME_UNKNOWN in message:
                    raise UncertainWriteError(message)
                if "aborted:" in message:
                    txid = (
                        message.split("transaction ", 1)[1].split(" ", 1)[0]
                        if "transaction " in message
                        else None
                    )
                    return {"committed": False, "txid": txid, "reason": message.split("aborted: ", 1)[1]}
                if self.follow(message):  # the whole block (WATCH included) is replayed there
                    last, redirected = CommandError(message), True
                    continue
                if not watch and any(marker in message for marker in _RETRYABLE_ERRORS):
                    last = CommandError(message)
                    self._forget_primary_unless_busy(message)
                    continue
                raise CommandError(message)
            return {"committed": True, "results": result}
        raise ClusterUnavailableError(f"gave up after {self.max_attempts} attempts: {last}")

    async def txstatus(self, txid: str | None = None) -> dict[str, Any]:
        """TXSTATUS from the primary (metrics and recent transactions, or one txid)."""
        reply = await self.execute(*([b"TXSTATUS"] + ([txid] if txid else [])), write=False)
        return json.loads(reply)
