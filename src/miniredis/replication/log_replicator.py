"""The leader side of Raft log replication (P5).

A Raft leader installs a ``LogReplicator`` as its dispatcher's replicator. It
keeps the ``Replicator`` plumbing (targets, channels, FIFO links, progress
queries, membership updates) and replaces the write path:

* ``start`` appends the term's NOOP; once it is applied every earlier entry is
  applied too, and ``on_ready`` opens the write gate (two-phase leadership: a
  new leader serves writes only after it has caught up);
* ``propose`` appends a client write to the leader's log (persisted first) and
  wakes the senders; ``outcome`` waits until it is committed and applied, or
  for the deadline. In async mode (``speculative``) the leader applies the write
  as it appends it and the caller replies once it is durable here (option A:
  followers apply at commit; a failover can lose it, item (e)). The waits share
  one timer (``deadlines``, P9 a4);
* one sender per follower, one request in flight: it sends the entries after
  the follower's ``next`` position with the leader's commit, follows the
  follower's hint (its commit position) after a refusal, streams a snapshot
  instead when the hint is older than the leader's log or the follower answered
  ``needs_snapshot`` (``snapshot_sender``, P7), and retries after a failure;
* a commit update rides on the next entries (P9 M2b): when the only news for a
  follower is a newer commit, its sender waits up to ``COMMIT_DELAY_S`` for a
  proposal to carry it, and sends it alone only if none comes. An idle leader's
  followers learn the commit a few milliseconds late, never a heartbeat late;
* the commit is the highest position a majority of voters hold, current-term
  entries only (``raft_log.commit_position``), counting the leader's own
  entries once they are durable: one call per fsync counts every entry it covers
  (``GroupCommit.durable_listeners``, P9 a4), not one task per entry;
* ``transmitted`` tells whether an entry may have reached any peer: one that
  surely did not can be dropped and answered "not applied". A request's entries
  count as transmitted from the moment it is handed to the link, whatever happens
  after (timeout, error, cancellation at step-down); only a ``NotSent`` refusal
  (the link refused it before sending) takes that back, and so does withdrawing
  it from the link before the link starts sending it (``drop_unsent``: a request
  still queued in the link is provably unsent; one the link has started is
  never withdrawable). Once the leader steps
  down it never drops anything: its pending writes' outcome is unknown, and only
  a leader's AppendEntries may truncate its log (``NodeLog.drop_unsent``).
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Callable, Collection
from typing import Any

from miniredis.ledger_log import NOOP
from miniredis.links import NotSent
from miniredis.replication import expiry
from miniredis.replication.append_service import entry_to_proto
from miniredis.replication.deadlines import Deadlines
from miniredis.replication.node_log import NodeLog, OutcomeUnknown, Write
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import ORIGIN, Entry, Position, commit_position
from miniredis.replication.replicator import Replicator, _describe_error
from miniredis.replication.snapshot_sender import SnapshotSender, StreamBackoff

logger = logging.getLogger(__name__)

BATCH = 64  # entries per AppendEntries
RETRY_S = 0.15  # pause after a failed send (one heartbeat interval); streams back off from it
COMMIT_DELAY_S = 0.002  # P9 M2b: how long a commit update waits for an entry to ride on


class NotLeading(Exception):
    """A write proposed to a closed replicator: nothing was appended, so it is not applied."""


class LogReplicator(SnapshotSender, Replicator):
    def __init__(
        self,
        node_log: NodeLog,
        *args: Any,
        on_ready: Callable[[], None] | None = None,
        snapshots: Any = None,
        **kwargs: Any,
    ):
        super().__init__(*args, **kwargs)
        self.node_log = node_log
        self.snapshots = snapshots  # compaction.Compactor (InstallSnapshot's source) or None
        self._snapshot_needed: set[str] = set()  # targets that answered needs_snapshot
        self.stream_backoff = StreamBackoff()  # failed InstallSnapshot streams, per target
        self.snapshots_sent = 0
        self.commit_coalesced = 0  # commit updates that waited for an entry to carry them
        self._on_ready = on_ready
        self._ready = False
        self._closed = False
        self._durable: Position = node_log.last()
        self._unsynced: deque[tuple[int, Entry]] = deque()  # (record end offset, own entry) not yet durable
        self._deadlines = Deadlines()
        self._sync = node_log.ledger.group_commit if node_log.ledger is not None else None
        if self._sync is not None:
            self._sync.durable_listeners.append(self._on_durable)
        self._next: dict[str, Position] = {}  # target address -> entries are sent after this
        self._match: dict[str, Position] = {}  # node id -> highest position known replicated
        self._sent: dict[str, Position] = {}  # target -> highest position possibly transmitted
        self._inflight: dict[str, tuple[Position, asyncio.Future[Any]]] = {}  # target -> sent before, call
        self._commit_sent: dict[str, Position] = {}
        self._wake: dict[str, asyncio.Event] = {}
        self._fresh: dict[str, asyncio.Event] = {}  # target -> set when an entry is proposed
        self._senders: dict[str, asyncio.Task[None]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()

    # ── leadership ───────────────────────────────────────────────────

    @property
    def write_timeout_s(self) -> float:
        return self._write_timeout_seconds

    @property
    def ready(self) -> bool:
        return self._ready

    @property
    def speculative(self) -> bool:
        """Async mode: client writes are applied when appended, not when committed."""
        return self._write_mode == "async"

    def start(self) -> None:
        """Begin the term: append its NOOP, start the senders and background expiry."""
        self.node_log.leader_term = self._epoch
        for target in self._targets:
            self._start_sender(target)
        self.propose(Write(NOOP), self._noop_applied)
        self._spawn(expiry.run(self))  # P9: only the leader removes expired keys, by log entries

    def _noop_applied(self, entry: Entry) -> None:
        self._ready = True
        logger.info(
            "Node %s caught up at %s: serving writes for term %s", self._node_id, entry.position, self._epoch
        )
        if self._on_ready is not None:
            self._on_ready()

    def propose(
        self, write: Write, apply: Callable[[Entry], Any] | None = None, speculative: bool = False
    ) -> tuple[Entry, asyncio.Future[Any], Any]:
        """Append the leader's next entry (raises LedgerWriteError) and send it; the
        future gets the entry's result once it is committed and applied (with
        *speculative*, at once), after *apply* (a hook) ran. Also returns the entry's ledger record (None without
        a ledger). Raises NotLeading, appending nothing, once the replicator is closed:
        the check and the append are one synchronous step."""
        if self._closed:
            raise NotLeading("node is not primary")
        entry, record, future = self.node_log.append(self._epoch, write, apply, speculative)
        sync = self._sync
        if record is None or sync is None or record.end_offset <= sync.durable or not sync.acks_wait:
            self._durable = entry.position  # durable already, or the policy does not wait (interval)
            self._advance()
        elif sync.failure is None:  # after a failure it never counts: the ledger halts the node
            self._unsynced.append((record.end_offset, entry))
        self._kick(fresh=True)
        return entry, future, record

    async def outcome(self, future: asyncio.Future[Any], timeout_s: float) -> Any:
        """The *apply* result of a proposed entry: its exception if it raised;
        ``OutcomeUnknown`` past *timeout_s* (the entry stays in the log)."""
        return await self._deadlines.wait(future, timeout_s)

    def match_of(self, node_id: str) -> Position:
        """The highest position *node_id* is known to hold (ORIGIN if none)."""
        return self._match.get(node_id, ORIGIN)

    def transmitted(self, position: Position, unsent: Collection[str] = ()) -> bool:
        """Whether the entry at *position* may have reached a peer. A request in flight
        counts unless its link already refused it before sending (the sender has not
        resumed yet to see the NotSent), or its target is in *unsent* (its request is
        about to be withdrawn, see ``drop_unsent``)."""
        for target, sent in self._sent.items():
            inflight = self._inflight.get(target)
            if inflight is not None and (target in unsent or _refused(inflight[1])):
                sent = inflight[0]  # only what earlier requests carried
            if sent >= position:
                return True
        return False

    def _withdrawable(self, position: Position) -> list[str]:
        """The targets whose request in flight carries *position* and is still queued
        in its link (not started: provably not sent yet)."""
        targets = []
        for target, (before, call) in self._inflight.items():
            link = self._links.get(target)
            if self._sent.get(target, ORIGIN) >= position > before and link is not None:
                if link.withdrawable(call):
                    targets.append(target)
        return targets

    def drop_unsent(self, position: Position) -> bool:
        """Drop the never-transmitted entry at *position* (and any later one); never
        after stepping down (the outcome stays unknown)."""
        if self._closed or position <= self.node_log.commit:
            return False
        ledger = self.node_log.ledger
        if ledger is not None and ledger.failed is not None:
            return False  # the truncate cannot be written: the entry stays, outcome unknown
        if not self.node_log.log.contains(position):
            return False
        # One synchronous step from here to the withdrawals (no await): a request found
        # still queued cannot start meanwhile (PeerLink.withdraw), so once withdrawn it
        # is never sent. A request its link has started stays transmitted.
        unsent = self._withdrawable(position)
        if self.transmitted(position, unsent):
            return False
        for target in unsent:
            before, call = self._inflight[target]
            if not self._links[target].withdraw(call):  # cannot happen: checked in this step
                logger.error("AppendEntries to %s could not be withdrawn; outcome unknown", target)
                return False
            # Its other entries (before *position*) are sent again by the sender's next
            # request, which starts at the follower's next position: none is skipped.
            self._sent[target] = before
        if not self.node_log.drop_unsent(position):
            return False
        self._durable = min(self._durable, self.node_log.last())
        return True

    def _on_durable(self, offset: int) -> None:
        """The ledger is durable up to *offset* (once per fsync, on the loop): every own
        entry whose record ends by then counts, then the commit is recomputed once."""
        log, newest = self.node_log.log, None
        while self._unsynced and self._unsynced[0][0] <= offset:
            entry = self._unsynced.popleft()[1]
            # the same entry, not one appended at its position after it was dropped
            if entry.position in log._index and log.entry(entry.position) is entry:
                newest = entry.position
        if newest is not None and newest > self._durable:
            self._durable = newest
            self._advance()

    def _advance(self) -> None:
        voters = {self._target_to_node_id.get(t, t) for t in self._voter_targets} | {self._node_id}
        position = commit_position(
            self.node_log.log, self._epoch, self._durable, self._match, voters, self._node_id
        )
        if position > self.node_log.commit:
            self.node_log.advance_commit(position)
            self._kick()

    # ── senders ──────────────────────────────────────────────────────

    def _kick(self, fresh: bool = False) -> None:
        for event in self._wake.values():
            event.set()
        if fresh:  # a new entry: a commit update waiting to ride on one goes now
            for event in self._fresh.values():
                event.set()

    def _start_sender(self, target: str) -> None:
        if self._closed or target in self._senders:
            return
        self._next[target] = self.node_log.last()
        self._wake[target] = asyncio.Event()
        self._wake[target].set()
        self._fresh[target] = asyncio.Event()
        self._senders[target] = asyncio.create_task(self._sender(target))

    def update_targets(self, targets: list[str], voter_targets: set[str], *args: Any, **kwargs: Any) -> None:
        super().update_targets(targets, voter_targets, *args, **kwargs)
        for target in list(self._senders):
            if target not in self._targets:
                self._senders.pop(target).cancel()
                self._wake.pop(target, None)
                self._fresh.pop(target, None)
                self._next.pop(target, None)
                self._snapshot_needed.discard(target)
                self.stream_backoff.forget(target)
        for target in self._targets:
            self._start_sender(target)
        self._advance()

    async def _sender(self, target: str) -> None:
        wake = self._wake[target]
        while not self._closed:
            await wake.wait()
            wake.clear()
            while not self._closed and target in self._senders and self._pending(target):
                if self._commit_only(target):
                    await self._coalesce(target)
                    if self._closed or target not in self._senders:
                        break
                try:
                    sent = await self._send_once(target)
                except Exception:  # a bug or a local I/O error must not end this follower's sender
                    logger.exception("Sending to %s failed; retrying", target)
                    sent = False
                if not sent:
                    await asyncio.sleep(self.stream_backoff.pause(target, RETRY_S))

    def _pending(self, target: str) -> bool:
        log = self.node_log.log
        prev = self._next.get(target, log.commit)
        if self._needs_snapshot(target, prev):
            return True
        return bool(log.after(prev, 1)) or self._commit_sent.get(target, ORIGIN) < log.commit

    def _commit_only(self, target: str) -> bool:
        """The only news for *target* is a newer commit (no entries, no snapshot)."""
        log = self.node_log.log
        prev = self._next.get(target, log.commit)
        return not self._needs_snapshot(target, prev) and not log.after(prev, 1)

    async def _coalesce(self, target: str) -> None:
        """Wait up to COMMIT_DELAY_S for a proposal, so the commit rides on its entry."""
        fresh = self._fresh[target]
        fresh.clear()
        timer = asyncio.get_running_loop().call_later(COMMIT_DELAY_S, fresh.set)
        try:
            await fresh.wait()
        finally:
            timer.cancel()
        self.commit_coalesced += 1

    async def _send_once(self, target: str) -> bool:
        """One AppendEntries to *target*; False after a failure (retry later)."""
        log = self.node_log.log
        prev = self._next.get(target, log.commit)
        if self._needs_snapshot(target, prev):
            return await self._send_snapshot(target)
        entries = log.after(prev, BATCH)
        commit = log.commit
        request = replication_pb2.AppendEntriesRequest(
            term=self._epoch,
            leader_id=self._node_id,
            prev_term=prev[0],
            prev_seq=prev[1],
            entries=[entry_to_proto(e) for e in entries],
            commit_term=commit[0],
            commit_seq=commit[1],
            lamport_timestamp=await self._lamport_clock.tick(),
        )
        carried = entries[-1].position if entries else ORIGIN  # the last entry it transmits
        before = self._sent.get(target, ORIGIN)
        self._sent[target] = max(before, carried)  # possibly transmitted from here on, whatever happens
        call = self._call(target, request)
        self._inflight[target] = (before, call)
        try:
            reply = await call
        except NotSent as exc:  # refused before sending (partitioned, link closed or full)
            self._sent[target] = before
            logger.debug("AppendEntries to %s not sent: %s", target, exc)
            return False
        except Exception as exc:  # it may have arrived
            logger.warning("AppendEntries to %s failed: %s", target, _describe_error(exc))
            return False
        finally:
            self._inflight.pop(target, None)
        await self._lamport_clock.receive(reply.lamport_timestamp)
        if reply.term > self._epoch:
            if self._on_higher_epoch is not None:
                self._on_higher_epoch(reply.term)
            self._closed = True
            return False
        if self._closed or target not in self._senders:
            return False
        if reply.needs_snapshot:  # its store holds entries its log lost: only a snapshot repairs it
            self._snapshot_needed.add(target)
            return True
        if reply.success:
            match = (reply.match_term, reply.match_seq)
            self._commit_sent[target] = commit
            self._next[target] = max(self._next.get(target, ORIGIN), match)
            self.stream_backoff.progress(target)
            node = self._target_to_node_id.get(target, target)
            self._match[node] = max(self._match.get(node, ORIGIN), match)
            self._advance()
            return True
        hint = (reply.hint_term, reply.hint_seq)
        self._next[target] = hint
        return hint != prev  # the same answer again (e.g. still re-synchronizing): pause first

    def _call(self, target: str, request: replication_pb2.AppendEntriesRequest) -> asyncio.Future[Any]:
        """Send *request*; the returned future fails with NotSent when it was refused
        before being sent."""
        link = self._links.get(target)
        if link is not None:
            return link.submit(
                "AppendEntries",
                request,
                timeout_seconds=self._write_timeout_seconds,
                delay_seconds=self._simulate_latency_seconds,
            )
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        if self._rpc_filter is not None and not self._rpc_filter("AppendEntries", target):
            future.set_exception(NotSent("partitioned"))
            return future
        return asyncio.ensure_future(self._call_stub(target, request))

    async def _call_stub(self, target: str, request: replication_pb2.AppendEntriesRequest) -> Any:
        stub = self._stubs[self._targets.index(target)]
        if self._simulate_latency_seconds > 0:
            await asyncio.sleep(self._simulate_latency_seconds)
        return await stub.AppendEntries(request, timeout=self._write_timeout_seconds)

    def _spawn(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def aclose(self) -> None:
        self._closed = True
        if self._sync is not None and self._on_durable in self._sync.durable_listeners:
            self._sync.durable_listeners.remove(self._on_durable)
        self._unsynced.clear()
        if self.node_log.leader_term == self._epoch:
            self.node_log.leader_term = None  # from here only a leader's AppendEntries truncates
        self.node_log.abandon(OutcomeUnknown("the leader stepped down"))
        self._deadlines.close()
        tasks = [*self._senders.values(), *self._tasks]
        self._senders.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await super().aclose()


def _refused(call: asyncio.Future[Any]) -> bool:
    return call.done() and not call.cancelled() and isinstance(call.exception(), NotSent)


__all__ = ["BATCH", "LogReplicator", "OutcomeUnknown"]
