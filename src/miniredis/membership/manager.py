"""
Voter-configuration changes and the learner join flow.

Primary (``propose``), one change at a time (an asyncio lock serializes
concurrent requests):

1. Refuse unless this node is primary and reaches a majority of the
   *current* voters.
2. Build the new configuration (epoch + 1) changing exactly one member.
3. Send it to every member of the old and new configuration as PREPARE.
4. Commit only if a majority of the old voters *and* a majority of the new
   voters acknowledged (the primary counts for itself). Otherwise send ABORT.
5. Adopt and persist locally, then send COMMIT. Members that miss the COMMIT
   learn the higher configuration epoch from gossip and fetch it (GetConfig).

Each broadcast returns once that quorum has answered (membership/quorum.py):
slow or unreachable members get their message in tracked background tasks,
and the reply never waits for them. ABORT is only sent in the background.

Safety across leader changes (Paxos/Raft-style):

* A configuration's *version* is ``(term, epoch)``, ``term`` being the
  election epoch of the leader that created it. Nodes adopt only strictly
  higher versions, from COMMIT, gossip anti-entropy or join.
* Members *promise* the highest leader term they have seen (persisted with the
  configuration) and refuse PREPARE/COMMIT/ABORT/QUERY from an older term, so
  a deposed primary can no longer finish a change.
* A newly elected primary, before its first change, QUERYs a majority of the
  voters for their committed and prepared configurations. It adopts the
  highest committed one and re-proposes the highest prepared-but-unfinished one
  under its own term (completed only if a majority of both its old and new
  voter sets accept it again), or aborts it. Then it proceeds.

Joining node (``join``): learn the configuration and leader from a seed,
ask the leader to add it as a LEARNER (it then receives replication and
catches up through the reconciler's SyncSnapshot), and once its progress
matches the leader's, ask to be PROMOTEd to voter. The primary re-checks
the learner's progress before promoting.

``leave``: ask the primary to remove this node from the voters, then
gossip LEFT. A primary cannot remove itself (fail over first).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import grpc

from miniredis.logical_clock import LamportClock
from miniredis.membership.config import ConfigMember, VoterConfig, load_promised_term, save_config
from miniredis.membership.proto import membership_pb2, membership_pb2_grpc
from miniredis.membership.quorum import Deliveries, majorities, until_quorum
from miniredis.peer_channel import close_peer_channel, open_peer_channel

logger = logging.getLogger(__name__)

PROMOTE_MAX_LAG = 64  # writes; matches the async link backlog limit
# Outcomes the LEAVE reply shows as they are, never as "leave refused".
OUTCOME_UNKNOWN = "configuration change outcome unknown (timeout)"
LEADERSHIP_LOST = "leadership lost during configuration change"
SURVEY_TIMEOUT_SECONDS = 0.8  # the reachability survey's probe (LeadershipReconciler)
LEARNER_PROBE_SECONDS = 1.0  # the learner progress probe before a PROMOTE (node.py)


class ConfigManager:
    def __init__(
        self,
        me: ConfigMember,
        initial: VoterConfig,
        data_dir: str | None,
        lamport_clock: LamportClock,
        is_primary: Callable[[], bool],
        leader_id: Callable[[], str],
        has_majority: Callable[[], Awaitable[bool]],
        apply: Callable[[VoterConfig], Awaitable[None]],
        peer_progress: Callable[[str, str], Awaitable[Any]],
        local_progress: Callable[[], Any],
        rpc_filter: Callable[[str, str], bool] | None = None,
        rpc_timeout_seconds: float = 2.0,
        leader_term: Callable[[], int] = lambda: 0,
    ) -> None:
        self.me = me
        self.config = initial
        self._data_dir = data_dir
        self._lamport = lamport_clock
        self._is_primary = is_primary
        self._leader_id = leader_id
        self._has_majority = has_majority
        self._apply = apply
        self._peer_progress = peer_progress
        self._local_progress = local_progress
        self._rpc_filter = rpc_filter
        self._timeout = rpc_timeout_seconds
        # A forwarded change waits past the leader's worst case, each step at its own
        # timeout T: recovery QUERY (T), redo PREPARE and COMMIT (2T), the survey (S),
        # the learner probe before a PROMOTE (P), PREPARE and COMMIT (2T) = 5T + S + P;
        # plus T of margin. Later the outcome is unknown: the leader may still commit.
        self._forward_timeout = 6 * rpc_timeout_seconds + SURVEY_TIMEOUT_SECONDS + LEARNER_PROBE_SECONDS
        self._deliveries = Deliveries()  # replies nobody waits for (membership/quorum.py)
        self._leader_term = leader_term
        self._change_lock = asyncio.Lock()
        self._pending: VoterConfig | None = None  # prepared, not yet committed
        self._promised = max(load_promised_term(data_dir), initial.term)
        self._recovered_term: int | None = None  # term whose recovery has run
        self.history: list[tuple[int, str]] = []  # (epoch, description) for observers

    # ── local state ──────────────────────────────────────────────────

    @property
    def is_voter(self) -> bool:
        return self.me.node_id in self.config.voters

    @property
    def is_learner(self) -> bool:
        return self.me.node_id in self.config.learners

    @property
    def promised_term(self) -> int:
        return self._promised

    async def adopt(self, config: VoterConfig, reason: str = "") -> bool:
        # A node with no configuration yet (joining via --seed) takes the first
        # one it is given, even the static cluster's epoch-0 configuration.
        if config.version <= self.config.version and self.config.members():
            return False
        save_config(self._data_dir, config, self._promised)  # durable before it takes effect
        self.config = config
        if self._pending is not None and self._pending.version <= config.version:
            self._pending = None
        self.history.append(
            (config.epoch, reason or f"voters={sorted(config.voters)} learners={sorted(config.learners)}")
        )
        del self.history[:-50]
        logger.info(
            "config epoch %s (term %s): voters=%s learners=%s",
            config.epoch,
            config.term,
            sorted(config.voters),
            sorted(config.learners),
        )
        if not self._deliveries.stopping:  # shutting down: persisted, but no component reopens channels
            await self._apply(config)
        return True

    def _promise(self, term: int) -> bool:
        """Accept a message from leader *term*; False if a newer leader was promised."""
        if term < self._promised:
            return False
        if term > self._promised:
            self._promised = term
            save_config(self._data_dir, self.config, self._promised)
        return True

    # ── RPC plumbing ─────────────────────────────────────────────────

    async def stop(self) -> None:
        """Cancel the background deliveries (node shutdown, step 2)."""
        await self._deliveries.stop()

    async def _call(self, address: str, method: str, request: Any, wait_s: float | None = None) -> Any:
        if self._rpc_filter is not None and not self._rpc_filter(method, address):
            raise ConnectionError("partitioned")
        channel = open_peer_channel(address)
        try:
            request.lamport_timestamp = await self._lamport.tick()
            reply = await asyncio.wait_for(
                getattr(membership_pb2_grpc.MembershipServiceStub(channel), method)(request),
                self._timeout if wait_s is None else wait_s,
            )
            await self._lamport.receive(reply.lamport_timestamp)
            return reply
        finally:
            await close_peer_channel(channel)

    async def fetch_config(self, address: str) -> membership_pb2.ConfigMsg | None:
        try:
            return await self._call(
                address, "GetConfig", membership_pb2.ConfigQuery(requester_id=self.me.node_id)
            )
        except (TimeoutError, grpc.aio.AioRpcError, ConnectionError, OSError):
            return None

    async def refresh_from(self, address: str, epoch_hint: int = 0) -> None:
        """Anti-entropy: a peer gossiped a newer configuration epoch."""
        msg = await self.fetch_config(address)
        if msg is not None and VoterConfig.from_proto(msg).version > self.config.version:
            await self.adopt(VoterConfig.from_proto(msg), "learned via gossip")

    # ── member-side handlers ─────────────────────────────────────────

    def handle_get_config(self) -> membership_pb2.ConfigMsg:
        return self.config.to_proto(leader_id=self._leader_id() or "")

    async def handle_apply(self, msg: membership_pb2.ConfigMsg) -> membership_pb2.ConfigAck:
        def ack(ok: bool) -> membership_pb2.ConfigAck:
            return membership_pb2.ConfigAck(ok=ok, epoch=self.config.epoch, promised_term=self._promised)

        if msg.phase not in ("PREPARE", "COMMIT", "ABORT", "QUERY") or not self._promise(
            int(msg.leader_term)
        ):
            return ack(False)
        if msg.phase == "QUERY":
            reply = ack(True)
            reply.committed.CopyFrom(self.config.to_proto())
            if self._pending is not None:
                reply.pending.CopyFrom(self._pending.to_proto())
                reply.has_pending = True
            return reply
        config = VoterConfig.from_proto(msg)
        if msg.phase == "PREPARE":
            if config.version <= self.config.version:
                return ack(False)
            if self._pending is None or config.version >= self._pending.version:
                self._pending = config
            return ack(True)
        if msg.phase == "ABORT":
            if self._pending is not None and self._pending.version <= config.version:
                self._pending = None
            return ack(True)
        await self.adopt(config, "committed by primary")  # COMMIT
        return ack(True)

    # ── primary side ─────────────────────────────────────────────────

    async def propose(self, action: str, member: ConfigMember) -> tuple[bool, str]:
        async with self._change_lock:  # exactly one configuration change at a time
            if not self._is_primary():
                return False, "not primary"
            term = int(self._leader_term())
            if self._recovered_term != term:
                ok, error = await self._recover(term)
                if not ok:
                    return False, error
                self._recovered_term = term
            current = self.config
            if action == "REMOVE" and member.node_id == self.me.node_id:
                return False, "the primary cannot remove itself; fail over first"
            if action == "PROMOTE":
                if member.node_id not in current.learners:
                    return (True, "") if member.node_id in current.voters else (False, "not a learner")
                lag = await self._learner_lag(member)
                if lag is None or lag > PROMOTE_MAX_LAG:
                    return False, f"learner has not caught up (lag={lag})"
            proposed = current.with_change(action, member, term)
            if proposed.same_membership(current):
                return True, ""
            if not proposed.voters:
                return False, "cannot remove the last voter"
            if not await self._has_majority():
                return False, "no majority of the current voters is reachable"
            return await self._two_phase(current, proposed, term, f"{action} {member.node_id}")

    async def _send(self, m: ConfigMember, msg: membership_pb2.ConfigMsg) -> membership_pb2.ConfigAck | None:
        try:
            copy = membership_pb2.ConfigMsg()
            copy.CopyFrom(msg)
            return await self._call(m.grpc_address, "ApplyConfig", copy)
        except (TimeoutError, grpc.aio.AioRpcError, ConnectionError, OSError):
            return None

    def _others(self, *configs: VoterConfig) -> dict[str, ConfigMember]:
        merged: dict[str, ConfigMember] = {}
        for config in configs:
            merged.update(config.members())
        merged.pop(self.me.node_id, None)
        return merged

    async def _broadcast(
        self, members: dict[str, ConfigMember], msg, reached: Callable[[dict[str, Any]], bool] | None = None
    ) -> dict[str, membership_pb2.ConfigAck]:
        """Return the replies once ``reached(replies)`` holds (default: once every member
        answered or failed); the rest are delivered in the background."""
        calls = {nid: self._send(m, msg) for nid, m in members.items()}
        return await until_quorum(calls, reached or (lambda _: False), self._deliveries)

    def _abort(self, members: dict[str, ConfigMember], config: VoterConfig, term: int) -> None:
        self._deliveries.start(
            [self._send(m, config.to_proto("ABORT", self.me.node_id, term)) for m in members.values()]
        )

    def _acked(self, *configs: VoterConfig) -> Callable[[dict[str, Any]], bool]:
        """The quorum a change needs: a majority of the OLD voters AND of the NEW voters
        acknowledged (this node counts for itself)."""
        need = majorities(*(config.voters.keys() for config in configs))
        return lambda replies: need({nid for nid, r in replies.items() if r.ok} | {self.me.node_id})

    async def _two_phase(
        self, current: VoterConfig, proposed: VoterConfig, term: int, reason: str
    ) -> tuple[bool, str]:
        """PREPARE to the old and new members; COMMIT on a majority of both voter sets."""
        if not self._promise(term):
            return False, "a newer leader exists"
        others = self._others(current, proposed)
        quorum = self._acked(current, proposed)
        replies = await self._broadcast(others, proposed.to_proto("PREPARE", self.me.node_id, term), quorum)
        if (
            any(r.promised_term > term for r in replies.values())
            or not self._is_primary()
            or (self._leader_term() != term)
        ):
            # No ABORT from a deposed leader: the next leader's recovery completes or aborts it.
            return False, LEADERSHIP_LOST
        if not quorum(replies):
            self._abort(others, proposed, term)
            return False, "configuration change was not acknowledged by a majority"
        await self.adopt(proposed, reason)
        await self._broadcast(others, proposed.to_proto("COMMIT", self.me.node_id, term), quorum)
        return True, ""

    async def _recover(self, term: int) -> tuple[bool, str]:
        """New leader: finish or abort a change its predecessor left prepared."""
        if not self._promise(term):
            return False, "a newer leader exists"
        current = self.config
        majority = majorities(current.voters.keys())  # of the current voters, this node included
        replies = await self._broadcast(
            self._others(current),
            membership_pb2.ConfigMsg(phase="QUERY", leader_id=self.me.node_id, leader_term=term),
            lambda answers: majority(set(answers) | {self.me.node_id}),
        )
        if any(not r.ok for r in replies.values()):
            return False, "a newer leader exists"
        if not majority(set(replies) | {self.me.node_id}):
            return False, "no majority of the current voters answered the configuration query"
        committed = [VoterConfig.from_proto(r.committed) for r in replies.values()]
        best = max(committed, key=lambda c: c.version, default=current)
        if best.version > self.config.version:
            await self.adopt(best, "recovered committed configuration")
        prepared = [VoterConfig.from_proto(r.pending) for r in replies.values() if r.has_pending]
        if self._pending is not None:
            prepared.append(self._pending)
        candidates = [c for c in prepared if c.version > self.config.version]
        if not candidates:
            return True, ""
        found = max(candidates, key=lambda c: c.version)
        base = self.config
        self._pending = None
        if found.epoch != base.epoch + 1:
            self._abort(self._others(base, found), found, term)
            logger.info("config recovery (term %s): stale prepared configuration aborted", term)
            return True, ""
        # Its PREPARE under this term replaces every prepared copy. No ABORT first: if this
        # leader is deposed midway, the next one must still find the change prepared.
        redo = VoterConfig(base.epoch + 1, dict(found.voters), dict(found.learners), term)
        ok, error = await self._two_phase(base, redo, term, "completed the previous leader's change")
        if error == LEADERSHIP_LOST:
            logger.warning("config recovery (term %s): leadership lost while completing a change", term)
            return False, LEADERSHIP_LOST
        logger.info(
            "config recovery (term %s): previous leader's change %s", term, "completed" if ok else "aborted"
        )
        return True, ""

    async def _learner_lag(self, member: ConfigMember) -> int | None:
        theirs = await self._peer_progress(member.node_id, member.grpc_address)
        mine = self._local_progress()
        if theirs is None or theirs.gap_detected or int(theirs.epoch) != mine.epoch:
            return None
        return max(0, mine.last_applied_sequence - int(theirs.last_applied_sequence))

    # ── joining / leaving node ───────────────────────────────────────

    async def request(
        self, leader_address: str, action: str, member: ConfigMember | None = None
    ) -> tuple[bool, str]:
        m = member or self.me
        try:
            reply = await self._call(
                leader_address,
                "ProposeChange",
                membership_pb2.ChangeRequest(
                    action=action,
                    member=membership_pb2.ConfigMember(
                        node_id=m.node_id, grpc_address=m.grpc_address, tcp_address=m.tcp_address
                    ),
                ),
                wait_s=self._forward_timeout,
            )
        except TimeoutError:
            return False, OUTCOME_UNKNOWN  # the leader may still commit it
        except (grpc.aio.AioRpcError, ConnectionError, OSError) as exc:
            return False, f"leader unreachable: {type(exc).__name__}"
        if reply.ok and VoterConfig.from_proto(reply.config).version > self.config.version:
            await self.adopt(VoterConfig.from_proto(reply.config), f"{action} accepted")
        return reply.ok, reply.error

    def _leader_address(self) -> str | None:
        leader = self.config.voters.get(self._leader_id() or "")
        return leader.grpc_address if leader else None

    async def join(self, seeds: list[str], poll_seconds: float = 0.5) -> None:
        """Run until this node is a voter (learner → caught up → voter).

        The configuration is refreshed from the seeds first: a persisted
        configuration can be stale (e.g. this node LEFT after it was saved),
        so "already a voter" is only trusted once the cluster confirms it.
        """
        await self._refresh_from_seeds(seeds)
        while not self.is_voter:
            await self._refresh_from_seeds(seeds)
            leader = self._leader_address()
            if leader is not None:
                if not self.is_learner and not self.is_voter:
                    ok, error = await self.request(leader, "ADD_LEARNER")
                    logger.info("join: ADD_LEARNER -> %s %s", ok, error)
                elif self.is_learner:
                    ok, error = await self.request(leader, "PROMOTE")
                    logger.info("join: PROMOTE -> %s %s", ok, error)
            if not self.is_voter:
                await asyncio.sleep(poll_seconds)
        logger.info("join: %s is now a voter (config epoch %s)", self.me.node_id, self.config.epoch)

    async def _refresh_from_seeds(self, seeds: list[str]) -> None:
        for seed in [
            *seeds,
            *(m.grpc_address for m in self.config.members().values() if m.node_id != self.me.node_id),
        ]:
            msg = await self.fetch_config(seed)
            if msg is not None:
                if VoterConfig.from_proto(msg).version > self.config.version or not self.config.members():
                    await self.adopt(VoterConfig.from_proto(msg), "learned from seed")
                return

    async def remove_member(self, node_id: str) -> tuple[bool, str]:
        """Operator removal of another member (``LEAVE <node-id>``), via the primary."""
        member = self.config.members().get(node_id)
        if member is None:
            return False, f"{node_id} is not a member"
        if self._is_primary():
            return await self.propose("REMOVE", member)
        leader = self._leader_address()
        if leader is None:
            return False, "no known primary"
        return await self.request(leader, "REMOVE", member)

    async def leave(self) -> tuple[bool, str]:
        if self._is_primary():
            return False, "the primary cannot leave; fail over first"
        if self.me.node_id not in self.config.members():
            return True, ""
        leader = self._leader_address()
        if leader is None:
            return False, "no known primary"
        return await self.request(leader, "REMOVE")
