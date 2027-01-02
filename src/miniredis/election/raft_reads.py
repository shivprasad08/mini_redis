"""Linearizable reads on a Raft node that replicates through its log (P6).

Raft dissertation §6.4. A read is served only from a state that includes every write
acknowledged before the read arrived:

* **ReadIndex (the leader).** Once its term's NOOP is applied (before that its commit
  may lag a previous leader's), the leader records ``read_index = commit`` and the
  time ``t``, and waits until a majority has acknowledged a heartbeat round sent at or
  after ``t`` (``RaftCore.confirmed_since``): no newer leader existed at ``t``, so no
  write was acknowledged past ``read_index``. It serves once ``applied >= read_index``.
  Reads waiting together share one round (at most one is out at a time).
* **Lease reads (the leader's fast path).** While the lease has at least one heartbeat
  interval left, the NOOP is applied and ``applied >= commit``, the leader serves at
  once: no voter grants a vote within T_min of acknowledging it (P4 stickiness) and the
  lease is shorter by the drift margin, so no newer leader exists. Otherwise ReadIndex.
  ``read_consistency = readindex`` turns the fast path off.
* **Follower reads.** A follower asks the leader for a read index (the ``ReadIndex``
  RPC: the leader answers with its commit at once while its lease holds as for a lease
  read, otherwise runs the ReadIndex steps) and serves once it has applied that far.
  Reads are batched (P9 M2e): a follower has one current request; reads that arrive
  while it is out wait together for the next one, sent when it is answered. A read uses
  only a request sent **after it arrived** (one sent before could miss a write
  acknowledged in between; simulator mutation ``join_inflight``). A request not answered
  within ``ROUND_TIMEOUT_S`` stops being the current one: its reads go in the next
  request too, and its answer, if it comes first, still serves them.
* **Stale reads** (``READMODE STALE <max_ms>``, opt-in per connection): served locally
  if this node had applied everything its leader had committed, as of a message
  received at most ``max_ms`` ago (``NodeLog.caught_up_at``). The true staleness is that
  plus the message's one-way delay.

Linearizable in quorum mode only: an async-mode leader applies a write when it appends
it, so its reads can see writes that are never committed.

Refusals are ``-TRYAGAIN ...``: nothing was read, the client may retry.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import grpc

from miniredis.election.proto import election_pb2
from miniredis.election.raft_core import LEADER
from miniredis.election.raft_rpc import send_heartbeat
from miniredis.redirect import NO_LEADER
from miniredis.replication.raft_log import Position

if TYPE_CHECKING:
    from miniredis.election.raft import RaftElection

logger = logging.getLogger(__name__)

READ_TIMEOUT_S = 2.0  # as a write: a read not confirmed by then is refused (TRYAGAIN)
ROUND_TIMEOUT_S = 0.5  # a follower's current ReadIndex request: the next one goes after this
CONSISTENCIES = ("lease", "readindex")


class ReadRefused(Exception):
    """Nothing was read; ``str(exc)`` is the error reply (without the leading '-')."""


def _not_confirmed(reason: str) -> ReadRefused:
    return ReadRefused(f"TRYAGAIN read not confirmed ({reason})")


def _rpc_failure(leader: str, exc: grpc.aio.AioRpcError) -> str:
    """Why a follower's ReadIndex RPC failed, in words that match the cause."""
    code = exc.code()
    if code == grpc.StatusCode.UNAVAILABLE:
        return f"leader {leader} unreachable"
    if code == grpc.StatusCode.DEADLINE_EXCEEDED:
        return f"leader {leader} did not answer in time"
    return f"ReadIndex to leader {leader} failed: {code.name}"


class RaftReads:
    def __init__(
        self,
        election: RaftElection,
        node_log: Any,
        consistency: str = "lease",
        timeout_s: float = READ_TIMEOUT_S,
        redirect: Callable[[], str] | None = None,
    ) -> None:
        if consistency not in CONSISTENCIES:
            raise ValueError(f"read_consistency must be one of {CONSISTENCIES}, not {consistency!r}")
        self._election = election
        self._log = node_log
        self.consistency = consistency
        self.timeout_s = timeout_s
        self.redirect = redirect  # follower_reads off: a follower answers this (-LEADER ...)
        self.served = {"lease": 0, "read_index": 0, "follower": 0, "stale": 0}
        self._ack = asyncio.Event()  # replaced on every acknowledgement; a waiter holds the old one
        self._applied = asyncio.Event()  # likewise, on every move of the applied position
        self._round_at = float("-inf")  # send time of the latest ReadIndex round
        self._round_pending = 0  # its replies not in yet
        self._waiting: list[asyncio.Future[Position]] = []  # follower reads for the next request
        self._request: object | None = None  # the current request (a token), if one is out
        self.read_index_requests = 0  # ReadIndex RPCs this follower sent
        node_log.after_apply = self._on_applied

    # ── signals ──────────────────────────────────────────────────────

    def on_ack(self) -> None:
        """A heartbeat reply was counted (a heartbeat loop's or a ReadIndex round's)."""
        event, self._ack = self._ack, asyncio.Event()
        event.set()

    def _on_applied(self) -> None:
        event, self._applied = self._applied, asyncio.Event()
        event.set()

    def _now(self) -> float:
        return self._election._loop_time()

    async def _wait(self, event: asyncio.Event, deadline: float) -> bool:
        remaining = deadline - self._now()
        if remaining <= 0:
            return False
        try:
            await asyncio.wait_for(event.wait(), remaining)
        except TimeoutError:
            return False
        return True

    # ── the read barrier (the dispatcher calls it before GET and EXISTS) ──

    async def barrier(self, stale_max_ms: float | None = None) -> str | None:
        """None: serve the read now. Otherwise the error reply (nothing was read)."""
        if stale_max_ms is not None:
            return self._stale(stale_max_ms)
        deadline = self._now() + self.timeout_s
        try:
            if self._election.core.role == LEADER:
                if self._lease_read():
                    self.served["lease"] += 1
                    return None
                index = await self._leader_index(deadline)
                kind = "read_index"
            elif self.redirect is not None:
                return self.redirect()
            else:
                index = await self._follower_index(deadline)
                kind = "follower"
            await self._applied_up_to(index, deadline)
        except ReadRefused as exc:
            return str(exc)
        self.served[kind] += 1
        return None

    def staleness_ms(self) -> float | None:
        """How old this node's state may be (ms), ``None`` if never caught up; 0 for a
        leader whose lease holds."""
        if self._election.core.lease_valid(self._now()) and self._ready():
            return 0.0
        at = self._log.caught_up_at
        return None if at is None else max(0.0, (self._now() - at) * 1000.0)

    def _stale(self, max_ms: float) -> str | None:
        staleness = self.staleness_ms()
        if staleness is None:
            return "ERR stale read refused: this node has not caught up with a leader yet"
        if staleness > max_ms:
            return f"ERR stale read bound exceeded (staleness {staleness:.0f} ms > {max_ms:g} ms)"
        self.served["stale"] += 1
        return None

    # ── the leader ───────────────────────────────────────────────────

    def _ready(self) -> bool:
        """This term's NOOP is applied (the write gate opens at that moment) and the
        node still leads."""
        election = self._election
        return (
            election.core.role == LEADER and election.role == "primary" and election.dispatcher.writes_enabled
        )

    def _lease_holds(self) -> bool:
        """Lease mode, ready, and at least one heartbeat interval of lease left: no newer
        leader exists, so the commit position is a valid read index without a round."""
        core = self._election.core
        return (
            self.consistency == "lease"
            and self._ready()
            and core.lease_deadline - self._now() >= core.timings.heartbeat_s
        )

    def _lease_read(self) -> bool:
        return self._lease_holds() and self._log.applied >= self._log.commit

    async def _leader_index(self, deadline: float) -> Position:
        core = self._election.core
        while not self._ready():
            if core.role != LEADER:
                raise _not_confirmed("leadership lost")
            if not await self._wait(self._applied, deadline):  # the NOOP's apply moves applied
                raise _not_confirmed("this term's first entry is not applied yet")
        term, index, since = core.term, self._log.commit, self._now()
        while not core.confirmed_since(since):
            if core.role != LEADER or core.term != term:
                raise _not_confirmed("leadership lost")
            # A round still out is awaited even if sent before *since* (it cannot confirm
            # this read): when it ends, one waiter starts the next round and every read
            # that arrived meanwhile shares it. A round that ended unconfirmed is retried.
            if self._round_pending == 0:
                self._start_round(term)
            event = self._ack
            if core.confirmed_since(since):
                break
            if not await self._wait(event, deadline):
                raise _not_confirmed("no majority answered in time")
        return index

    def _start_round(self, term: int) -> None:
        """One heartbeat to every voter now, its replies counted like the heartbeat
        loops' (they also extend the lease)."""
        election = self._election
        sent_at = self._now()
        self._round_at = sent_at
        peers = [
            p
            for p in election._peers
            if p in election.core.voters and election._allowed("LeaderHeartbeat", p)
        ]
        self._round_pending = len(peers)
        for peer in peers:
            task = asyncio.create_task(self._heartbeat(peer, term, sent_at))
            election._tasks.add(task)
            task.add_done_callback(election._tasks.discard)

    async def _heartbeat(self, peer: str, term: int, sent_at: float) -> None:
        election = self._election
        try:
            stub = election._stubs.get(peer)
            if stub is None:
                return
            answer = await send_heartbeat(
                stub,
                term,
                election.node_id,
                election._tcp_address,
                election._lamport_clock,
                2 * election.core.timings.heartbeat_s,
                self._log.commit,
            )
            if answer is not None:
                election.core.on_heartbeat_reply(peer, answer, sent_at, self._now())
                if election.core.role != LEADER:
                    election._spawn_apply()
        finally:
            if self._round_at == sent_at:
                self._round_pending -= 1
            self.on_ack()

    async def on_read_index(self, request: Any) -> election_pb2.ReadIndexReply:
        """The leader's side of a follower read (the ``ReadIndex`` RPC)."""
        election = self._election
        core = election.core
        if request.term > core.term:
            election.observe_higher_epoch(int(request.term))
        if core.role != LEADER:
            return self._refusal("not the leader")
        if self._lease_holds():  # the follower still waits until it has applied this far
            commit = self._log.commit
            return election_pb2.ReadIndexReply(
                term=core.term, ok=True, commit_term=commit[0], commit_seq=commit[1]
            )
        try:
            index = await self._leader_index(self._now() + self.timeout_s)
        except ReadRefused as exc:
            return self._refusal(str(exc))
        return election_pb2.ReadIndexReply(term=core.term, ok=True, commit_term=index[0], commit_seq=index[1])

    def _refusal(self, error: str) -> election_pb2.ReadIndexReply:
        election = self._election
        return election_pb2.ReadIndexReply(
            term=election.core.term,
            ok=False,
            leader_id=election.current_primary_id,
            leader_address=election.current_primary_address,
            error=error,
        )

    # ── a follower ───────────────────────────────────────────────────

    async def _follower_index(self, deadline: float) -> Position:
        leader = self._leader_to_ask()
        future: asyncio.Future[Position] = asyncio.get_running_loop().create_future()
        self._waiting.append(future)
        if self._request is None:
            self._send_request()
        try:
            await asyncio.wait({future}, timeout=max(0.0, deadline - self._now()))
        finally:
            if not future.done():
                future.cancel()  # timed out: no request serves it any more
        if future.cancelled():  # a busy leader (or a queued request) is not an unreachable one
            raise _not_confirmed(f"leader {leader} did not answer in time")
        return future.result()

    def _leader_to_ask(self) -> str:
        election = self._election
        leader = election.core.leader_id
        if leader is None or leader == election.node_id:
            raise ReadRefused(NO_LEADER)
        if election._stubs.get(leader) is None or not election._allowed("ReadIndex", leader):
            raise _not_confirmed(f"leader {leader} unreachable")
        return leader

    def _send_request(self) -> None:
        """The next request, for every read waiting now (all arrived before it is sent)."""
        members = [f for f in self._waiting if not f.done()]
        self._waiting = []
        if not members:
            return
        token = self._request = object()
        election = self._election
        task = asyncio.create_task(self._request_round(token, members))
        election._tasks.add(task)
        task.add_done_callback(election._tasks.discard)

    async def _request_round(self, token: object, members: list[asyncio.Future[Position]]) -> None:
        rpc = asyncio.ensure_future(self._ask_leader())
        try:
            done, _ = await asyncio.wait({rpc}, timeout=ROUND_TIMEOUT_S)
            if not done and self._request is token:  # its reads go in the next request too
                self._request = None
                self._waiting = [f for f in members if not f.done()] + self._waiting
                self._send_request()
            await asyncio.wait({rpc})
        except asyncio.CancelledError:
            rpc.cancel()
            for future in members:
                future.cancel()
            raise
        failure = rpc.exception()
        if failure is not None and not isinstance(failure, ReadRefused):
            logger.error("Follower ReadIndex request failed: %r", failure)
            failure = _not_confirmed(f"ReadIndex request failed: {failure!r}")
        for future in members:
            if future.done():
                continue
            if failure is not None:
                future.set_exception(ReadRefused(str(failure)))  # one instance per read
            else:
                future.set_result(rpc.result())
        if self._request is token:
            self._request = None
            if self._waiting:
                self._send_request()

    async def _ask_leader(self) -> Position:
        """One ReadIndex RPC to the leader: its read index, or ReadRefused."""
        election = self._election
        leader = self._leader_to_ask()
        stub = election._stubs[leader]
        clock = election._lamport_clock
        request = election_pb2.ReadIndexRequest(
            term=election.core.term, requester_id=election.node_id, lamport_timestamp=await clock.tick()
        )
        self.read_index_requests += 1
        try:
            reply = await asyncio.wait_for(stub.ReadIndex(request), self.timeout_s)
        except TimeoutError:  # a busy leader (or a queued request) is not an unreachable one
            raise _not_confirmed(f"leader {leader} did not answer in time") from None
        except grpc.aio.AioRpcError as exc:
            raise _not_confirmed(_rpc_failure(leader, exc)) from None
        except ConnectionError:
            raise _not_confirmed(f"leader {leader} unreachable") from None
        await clock.receive(reply.lamport_timestamp)
        if reply.term > election.core.term:
            election.observe_higher_epoch(int(reply.term))
        if not reply.ok:
            raise _not_confirmed(f"{leader}: {reply.error}")
        return (int(reply.commit_term), int(reply.commit_seq))

    async def wait_applied(self, index: Position, timeout_s: float) -> bool:
        """Whether this node applied up to *index* within *timeout_s* (EXEC's WATCH
        barrier, P9 M2a)."""
        log, deadline = self._log, self._now() + timeout_s
        while max(log.applied, log.ahead) < index:
            if not await self._wait(self._applied, deadline):
                return max(log.applied, log.ahead) >= index
        return True

    async def _applied_up_to(self, index: Position, deadline: float) -> None:
        while self._log.applied < index:
            event = self._applied
            if self._log.applied >= index:
                return
            if not await self._wait(event, deadline):
                raise _not_confirmed(f"not applied up to the read index {index} in time")
