"""Cooperative termination: the primary finishes transactions left undecided.

For every undecided transaction it can find (its own table plus every
participant's ``ListInDoubt``), the primary asks the coordinator and every
participant (``Query(resolve=True)``) and decides. A COMMIT decision can only
exist after the coordinator recorded it, and the coordinator is a participant:

* some participant COMMITTED                    → COMMIT everywhere;
* coordinator reachable and not COMMITTED      → it is fenced (it can no longer
  decide COMMIT) and the transaction is ABORTED everywhere — even if another
  participant is unreachable;
* coordinator unreachable, some participant ABORTED or never PREPARED → ABORT;
* coordinator unreachable, every reachable participant PREPARED → IN_DOUBT:
  keys stay locked (2PC's blocking problem) until the coordinator answers.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from typing import Any

from miniredis.txn.coordinator import Coordinator
from miniredis.txn.participant import Participant
from miniredis.txn.rpc import TxnPeers
from miniredis.txn.types import (
    ABORTED,
    COMMITTED,
    LOGGER_NAME,
    PREPARED,
    RESOLVE_IDLE_SECONDS,
    RESOLVE_INTERVAL_SECONDS,
    UNKNOWN,
    Ops,
    Txn,
    TxnUncertain,
    ops_from_proto,
)

logger = logging.getLogger(LOGGER_NAME)


class Recovery:
    def __init__(
        self,
        node_id: str,
        participant: Participant,
        peers: TxnPeers,
        coordinator: Coordinator,
        leader_epoch: Callable[[], int],
        is_primary: Callable[[], bool],
        members: Callable[[], dict[str, Any]],
    ) -> None:
        self.node_id = node_id
        self._participant = participant
        self._peers = peers
        self._coordinator = coordinator
        self._leader_epoch = leader_epoch
        self._is_primary = is_primary
        self._members = members
        self._task: asyncio.Task[None] | None = None
        self._busy = False  # undecided transactions were seen in the last recovery round
        self._last_full_poll = 0.0
        self._polled_epoch: int | None = None

    async def on_synced(self, primary_address: str) -> None:
        """After installing a primary's snapshot: committed transactions that primary
        had applied are part of the installed state, so their keys can be released."""
        for txn in [t for t in self._participant.txns.values() if t.state == COMMITTED and not t.applied]:
            info = await self._peers.query(primary_address, txn.txid, resolve=False)
            if info is not None and info.state == COMMITTED and info.applied:
                txn.applied = True
                self._participant.release(txn)

    async def resolve_once(self, poll_peers: bool = True) -> None:
        if not self._is_primary():
            self._busy = False
            return
        active = self._coordinator.active
        candidates: dict[str, tuple[str, list[str], Ops]] = {}
        for txn in list(self._participant.txns.values()):
            if txn.txid in active:
                continue
            if txn.state == PREPARED or (txn.state == COMMITTED and not txn.applied and txn.ops):
                candidates[txn.txid] = (txn.coordinator, txn.participants, txn.ops)
        if poll_peers:
            members = self._members()
            lists = await asyncio.gather(
                *(
                    self._peers.list_in_doubt(m.grpc_address)
                    for nid, m in members.items()
                    if nid != self.node_id
                )
            )
            for txns in lists:
                for info in txns:
                    if info.txid not in candidates and info.txid not in active:
                        candidates[info.txid] = (
                            info.coordinator_id,
                            list(info.participants),
                            ops_from_proto(info.ops),
                        )
            self._last_full_poll = time.monotonic()
            self._polled_epoch = self._leader_epoch()
        self._busy = bool(candidates)
        for txid, (coordinator, participants, ops) in candidates.items():
            if self._coordinator.halted or not self._is_primary():
                return
            await self._resolve(txid, coordinator, participants, ops)

    async def _resolve(self, txid: str, coordinator: str, participants: list[str], ops: Ops) -> None:
        participant = self._participant
        epoch = self._leader_epoch()
        # Only the transaction's own participants count: a primary that joined
        # after PREPARE never prepared it, which says nothing about the outcome.
        everyone = sorted(set(participants))
        if not everyone:
            return
        states: dict[str, str | None] = {}
        # The coordinator first: a resolving query fences it before anything is decided.
        for node_id in sorted(everyone, key=lambda n: n != coordinator):
            if node_id == self.node_id:
                states[node_id] = participant.handle_query(txid, epoch, resolve=True).state
            else:
                info = await self._peers.query(self._peers.address(node_id), txid, resolve=True)
                states[node_id] = info.state if info is not None else None
        local = participant.txns.get(txid)
        coordinator_state = states.get(coordinator) if coordinator in states else None
        if any(s == COMMITTED for s in states.values()):
            decision, reason = "COMMIT", "recovered: a participant had committed"
        elif coordinator_state is not None:
            # Only the coordinator can have decided COMMIT; it answered without it and
            # is now fenced, so the transaction can never commit.
            decision, reason = "ABORT", f"recovered: coordinator {coordinator} had not decided COMMIT"
        elif any(s in (ABORTED, UNKNOWN) for s in states.values()):
            decision, reason = "ABORT", "recovered: a participant had aborted or never prepared"
        else:
            if local is not None and local.state == PREPARED and not local.in_doubt:
                local.in_doubt = True
                local.reason = f"in doubt: coordinator {coordinator or '?'} unreachable and every reachable participant prepared"
                logger.warning("Txn %s is IN_DOUBT (coordinator %s unreachable)", txid, coordinator)
            return
        logger.info("Txn %s resolved by %s: %s (%s) states=%s", txid, self.node_id, decision, reason, states)
        if local is None:
            local = Txn(txid, "", epoch, list(ops), everyone)
            participant.remember(local)
        if decision == "COMMIT":
            if local.state == PREPARED or (local.state == COMMITTED and not local.applied):
                if not local.ops:
                    local.ops = list(ops)
                if local.state == PREPARED:
                    record = participant.log("COMMIT", local, reason)
                    participant.finish(local, COMMITTED, reason)
                    await participant.durable(record)
                assert self._coordinator.apply_commit is not None
                try:
                    await self._coordinator.apply_commit(local)
                except TxnUncertain:
                    return
                self._coordinator.metrics["commits"] += 1
        else:
            # Counted only when recovery aborted it here: an in-doubt list read just before
            # the coordinator's ABORT arrived names a transaction already aborted (by its
            # coordinator, counted there); recovery only sends the decision again.
            if local.state == PREPARED:
                record = participant.log("ABORT", local, reason)
                participant.finish(local, ABORTED, reason)
                await participant.durable(record)
                self._coordinator.abort_count("recovery")
        local.participants = local.participants or everyone
        await asyncio.gather(
            *(self._peers.send_decide(n, txid, decision, reason) for n in everyone if n != self.node_id)
        )

    async def _resolve_loop(self) -> None:
        while not self._coordinator.halted:
            try:
                # Idle unless there is work: poll the participants' in-doubt lists
                # right after becoming primary, often while undecided transactions
                # are known, and otherwise only every RESOLVE_IDLE_SECONDS.
                poll = (
                    self._busy
                    or self._polled_epoch != self._leader_epoch()
                    or time.monotonic() - self._last_full_poll >= RESOLVE_IDLE_SECONDS
                )
                await self.resolve_once(poll_peers=poll)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("transaction recovery round failed on %s", self.node_id)
            await asyncio.sleep(RESOLVE_INTERVAL_SECONDS)

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._resolve_loop())

    async def stop(self) -> None:
        if self._task is not None:
            from miniredis.membership.gossip import cancel_and_wait

            await cancel_and_wait(self._task)
            self._task = None
