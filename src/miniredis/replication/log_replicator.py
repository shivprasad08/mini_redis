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
  followers apply at commit; a failover can lose it, item (e));
* one sender per follower, one request in flight: it sends the entries after
  the follower's ``next`` position with the leader's commit, follows the
  follower's hint (its commit position) after a refusal, asks for a snapshot
  when the hint is older than the leader's log, and retries after a failure;
* the commit is the highest position a majority of voters hold, current-term
  entries only (``raft_log.commit_position``), counting the leader's own
  entries once they are durable;
* ``transmitted`` tells whether an entry may have reached any peer: one that
  surely did not can be dropped and answered "not applied".
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

from miniredis.ledger import LedgerWriteError
from miniredis.ledger_log import NOOP
from miniredis.replication.append_service import entry_to_proto
from miniredis.replication.node_log import NodeLog, OutcomeUnknown, Write
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import ORIGIN, Entry, Position, commit_position
from miniredis.replication.replicator import Replicator, _describe_error

logger = logging.getLogger(__name__)

BATCH = 64  # entries per AppendEntries
RETRY_S = 0.15  # pause after a failed send (one heartbeat interval)


class LogReplicator(Replicator):
    def __init__(
        self, node_log: NodeLog, *args: Any, on_ready: Callable[[], None] | None = None, **kwargs: Any
    ):
        super().__init__(*args, **kwargs)
        self.node_log = node_log
        self._on_ready = on_ready
        self._ready = False
        self._closed = False
        self._durable: Position = node_log.last()
        self._next: dict[str, Position] = {}  # target address -> entries are sent after this
        self._match: dict[str, Position] = {}  # node id -> highest position known replicated
        self._sent: dict[str, Position] = {}  # target -> highest position surely transmitted
        self._inflight: dict[str, tuple[Position, asyncio.Future[Any]]] = {}  # target -> last entry, call
        self._commit_sent: dict[str, Position] = {}
        self._wake: dict[str, asyncio.Event] = {}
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
        """Begin the term: append its NOOP and start the senders."""
        for target in self._targets:
            self._start_sender(target)
        self.propose(Write(NOOP), self._noop_applied)

    def _noop_applied(self, entry: Entry) -> None:
        self._ready = True
        logger.info(
            "Node %s caught up at %s: serving writes for term %s", self._node_id, entry.position, self._epoch
        )
        if self._on_ready is not None:
            self._on_ready()

    def propose(
        self, write: Write, apply: Callable[[Entry], Any], speculative: bool = False
    ) -> tuple[Entry, asyncio.Future[Any], Any]:
        """Append the leader's next entry (raises LedgerWriteError) and send it; the
        future gets *apply*'s result once the entry is committed and applied (with
        *speculative*, at once). Also returns the entry's ledger record (None without
        a ledger)."""
        entry, record, future = self.node_log.append(self._epoch, write, apply, speculative)
        if record is None or self.node_log.ledger is None:
            self._durable = entry.position
            self._advance()
        else:
            self._spawn(self._when_durable(entry, record))
        self._kick()
        return entry, future, record

    @staticmethod
    async def outcome(future: asyncio.Future[Any], timeout_s: float) -> Any:
        """The *apply* result of a proposed entry: its exception if it raised;
        ``OutcomeUnknown`` past *timeout_s* (the entry stays in the log)."""
        try:
            return await asyncio.wait_for(asyncio.shield(future), timeout_s)
        except TimeoutError:
            raise OutcomeUnknown(f"not committed within {timeout_s:g}s") from None

    def match_of(self, node_id: str) -> Position:
        """The highest position *node_id* is known to hold (ORIGIN if none)."""
        return self._match.get(node_id, ORIGIN)

    def transmitted(self, position: Position) -> bool:
        """Whether the entry at *position* may have reached a peer. A request in flight
        counts unless its link already refused it before sending (the sender has not
        resumed yet to see the ConnectionError)."""
        if any(p >= position for p in self._sent.values()):
            return True
        return any(p >= position and not _refused(call) for p, call in self._inflight.values())

    def drop_unsent(self, position: Position) -> bool:
        """Drop the never-transmitted entry at *position* (and any later one)."""
        if self.transmitted(position) or position <= self.node_log.commit:
            return False
        ledger = self.node_log.ledger
        if ledger is not None and ledger.failed is not None:
            return False  # the truncate cannot be written: the entry stays, outcome unknown
        if not self.node_log.log.contains(position):
            return False
        self.node_log.drop_unsent(position)
        self._durable = min(self._durable, self.node_log.last())
        return True

    async def _when_durable(self, entry: Entry, record: Any) -> None:
        try:
            await self.node_log.ledger.wait_durable(record)
        except LedgerWriteError:
            return  # the ledger halts the node; the entry is never counted
        position = entry.position
        log = self.node_log.log
        # the same entry, not one appended at its position after it was dropped
        if position > self._durable and position in log._index and log.entry(position) is entry:
            self._durable = position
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

    def _kick(self) -> None:
        for event in self._wake.values():
            event.set()

    def _start_sender(self, target: str) -> None:
        if self._closed or target in self._senders:
            return
        self._next[target] = self.node_log.last()
        self._wake[target] = asyncio.Event()
        self._wake[target].set()
        self._senders[target] = asyncio.create_task(self._sender(target))

    def update_targets(self, targets: list[str], voter_targets: set[str], *args: Any, **kwargs: Any) -> None:
        super().update_targets(targets, voter_targets, *args, **kwargs)
        for target in list(self._senders):
            if target not in self._targets:
                self._senders.pop(target).cancel()
                self._wake.pop(target, None)
                self._next.pop(target, None)
        for target in self._targets:
            self._start_sender(target)
        self._advance()

    async def _sender(self, target: str) -> None:
        wake = self._wake[target]
        while not self._closed:
            await wake.wait()
            wake.clear()
            while not self._closed and target in self._senders and self._pending(target):
                if not await self._send_once(target):
                    await asyncio.sleep(RETRY_S)

    def _pending(self, target: str) -> bool:
        log = self.node_log.log
        prev = self._next.get(target, log.commit)
        if not log.contains(prev):
            return True  # a snapshot is needed
        return bool(log.after(prev, 1)) or self._commit_sent.get(target, ORIGIN) < log.commit

    async def _send_once(self, target: str) -> bool:
        """One AppendEntries to *target*; False after a failure (retry later)."""
        log = self.node_log.log
        prev = self._next.get(target, log.commit)
        install = not log.contains(prev)
        entries = [] if install else log.after(prev, BATCH)
        commit = log.commit
        request = replication_pb2.AppendEntriesRequest(
            term=self._epoch,
            leader_id=self._node_id,
            prev_term=prev[0],
            prev_seq=prev[1],
            entries=[entry_to_proto(e) for e in entries],
            commit_term=commit[0],
            commit_seq=commit[1],
            install_snapshot=install,
            lamport_timestamp=await self._lamport_clock.tick(),
        )
        carried = entries[-1].position if entries else ORIGIN  # the last entry it transmits
        if install:  # the follower drops its uncommitted entries when it installs the snapshot
            node = self._target_to_node_id.get(target, target)
            self._match[node] = min(self._match.get(node, ORIGIN), prev)
        call = self._call(target, request)
        self._inflight[target] = (carried, call)
        try:
            reply = await call
        except ConnectionError as exc:  # refused before sending (partitioned, link closed or full)
            logger.debug("AppendEntries to %s not sent: %s", target, exc)
            return False
        except Exception as exc:
            self._sent[target] = max(self._sent.get(target, ORIGIN), carried)  # it may have arrived
            logger.warning("AppendEntries to %s failed: %s", target, _describe_error(exc))
            return False
        finally:
            self._inflight.pop(target, None)
        self._sent[target] = max(self._sent.get(target, ORIGIN), carried)
        await self._lamport_clock.receive(reply.lamport_timestamp)
        if reply.term > self._epoch:
            if self._on_higher_epoch is not None:
                self._on_higher_epoch(reply.term)
            self._closed = True
            return False
        if self._closed or target not in self._senders:
            return False
        if reply.success:
            match = (reply.match_term, reply.match_seq)
            self._commit_sent[target] = commit
            self._next[target] = max(self._next.get(target, ORIGIN), match)
            node = self._target_to_node_id.get(target, target)
            self._match[node] = max(self._match.get(node, ORIGIN), match)
            self._advance()
            return True
        hint = (reply.hint_term, reply.hint_seq)
        self._next[target] = hint
        return hint != prev  # the same answer again (e.g. still re-synchronizing): pause first

    def _call(self, target: str, request: replication_pb2.AppendEntriesRequest) -> asyncio.Future[Any]:
        """Send *request*; the returned future fails with ConnectionError when it was
        refused before being sent."""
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
            future.set_exception(ConnectionError("partitioned"))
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
        self.node_log.abandon(OutcomeUnknown("the leader stepped down"))
        tasks = [*self._senders.values(), *self._tasks]
        self._senders.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await super().aclose()


def _refused(call: asyncio.Future[Any]) -> bool:
    return call.done() and not call.cancelled() and isinstance(call.exception(), ConnectionError)


__all__ = ["BATCH", "LogReplicator", "OutcomeUnknown"]
