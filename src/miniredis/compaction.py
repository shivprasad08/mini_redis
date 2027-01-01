"""Snapshots and log compaction on a Raft node (P7, Raft §7).

Trigger: after entries are applied, at commit or early by an async leader
(``NodeLog.on_applied_entries``), once the ledger grew by ``snapshot_log_bytes`` or
``snapshot_log_entries`` entries were applied since the last snapshot. One snapshot at
a time.

Taking one:

1. capture, on the event loop in one synchronous step: the state machine
   (``state_snapshot.StateMachine.capture``, nothing shared with live state), its
   position (applied == commit: committed state only. An async leader that applied
   entries at append, ahead of the commit, first holds early applies: its new writes
   are applied at commit, as in quorum mode, until the commit catches up; the next
   apply then captures and early applies resume. Async writes never stall on a
   snapshot: a hold starts only while the commit is moving (it moved in the last
   ``hold_s``) and lasts at most ``hold_s`` (below the write timeout); then the held
   writes are applied at once and the next hold waits ``backoff`` (doubling up to
   ``MAX_BACKOFF_S``) and for the commit to move again), the ledger's chain head
   right after that entry, and where this node's ledger continues from it: the record
   count (the snapshot holds every record up to it) and the first record of the
   uncommitted tail (entries after the snapshot's position written before it);
2. write it on a worker thread: temp file, fsync, rename, directory fsync, read back
   (``state_snapshot_files``): only then is it confirmed;
3. cut, on the loop: the in-memory log keeps ``snapshot_trailing_entries`` entries up
   to the snapshot (older ones are sent as the snapshot, M2); the ledger deletes the
   segments that only hold records the *previous* snapshot covers, so a corrupt newest
   snapshot can always be replaced by the previous one plus the log; snapshots older
   than the previous one are deleted (one being streamed only once its stream ends).

Restart (``open_ledger`` then ``restore``): the newest snapshot whose checksums pass
and that the log continues (the ledger passes its record count at exactly its position
and chain head) is restored; the records after it are replayed, with the uncommitted
entries written before it as the log's pending tail. A snapshot that fails is moved
aside and the previous one is tried. With none usable, a log that no longer starts at
genesis cannot be replayed: the node refuses to start (fail closed).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from miniredis.ledger import LedgerCorruptionError, LedgerRecord
from miniredis.ledger_log import ENTRY_VERSIONS
from miniredis.ledger_segments import remove_superseded
from miniredis.state_snapshot import SnapshotState, StateMachine
from miniredis.state_snapshot_codec import SnapshotFormatError, decode, read_meta
from miniredis.state_snapshot_files import SnapshotFiles, SnapshotInfo, file_name

logger = logging.getLogger(__name__)

Position = tuple[int, int]
MAX_BACKOFF_S = 30.0


@dataclass(frozen=True)
class Thresholds:
    log_bytes: int = 64 * 1024 * 1024
    log_entries: int = 100_000
    trailing_entries: int = 1_000
    hold_s: float = 0.5  # the longest an async leader holds early applies for a snapshot


@dataclass
class Restored:
    """What restart replays after the restored snapshot."""

    snapshot: SnapshotState
    pending: list[LedgerRecord]  # uncommitted entries written before the snapshot was taken
    after: list[LedgerRecord]  # every record after the snapshot's record count


@dataclass
class _Candidate:
    position: Position
    content: bytes
    local: dict[str, Any]


@dataclass
class Compactor:
    node_log: Any
    machine: StateMachine
    files: SnapshotFiles
    ledger: Any = None
    thresholds: Thresholds = field(default_factory=Thresholds)
    node_id: str = ""
    latest: SnapshotInfo | None = None
    previous: SnapshotInfo | None = None
    fault: Callable[[str], None] | None = None  # tests: raise at a named step (a crash)
    history: list[dict[str, Any]] = field(default_factory=list)  # the last snapshots taken
    holds: int = 0  # async leader: holds started, and abandoned (the commit did not catch up)
    holds_abandoned: int = 0
    _entries: int = 0
    _bytes_mark: int = 0
    _commit_seen: Position = (0, 0)
    _commit_moved_at: float = float("-inf")
    _retry_at: float = float("-inf")
    _backoff: float = 0.0
    _hold_timer: asyncio.TimerHandle | None = None
    _task: asyncio.Task[None] | None = None
    _closed: bool = False
    _candidates: list[_Candidate] = field(default_factory=list)

    # ── trigger ──────────────────────────────────────────────────────

    def on_applied(self, count: int) -> None:
        self._entries += count
        if self.node_log.commit != self._commit_seen:
            self._commit_seen, self._commit_moved_at = self.node_log.commit, time.monotonic()
        if self.due():
            self.trigger()

    def due(self) -> bool:
        grown = self.ledger.durable_offset - self._bytes_mark if self.ledger is not None else 0
        return self._entries >= self.thresholds.log_entries or grown >= self.thresholds.log_bytes

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def idle(self) -> None:
        """Return once no snapshot of this node's is being written (or cut)."""
        if self._task is not None:
            await asyncio.gather(self._task, return_exceptions=True)

    def trigger(self) -> bool:
        """Take a snapshot now if none is running and the state is committed."""
        log = self.node_log
        if self._closed or self.running or log.installing:
            return False
        if self.ledger is not None and self.ledger.failed is not None:
            return False
        if log.applied != log.commit:
            return False
        if log.ahead > log.applied:
            # An async leader applied entries at append, before their commit: hold early
            # applies until the commit catches up, then capture (next apply retries).
            if not log.hold_speculative:
                self._start_hold()
            return False
        self._end_hold()
        if self.latest is not None and log.applied <= self.latest.position:
            return False
        started = time.perf_counter()
        snap, local = self.capture()
        pause_ms = (time.perf_counter() - started) * 1000
        self._entries = 0
        self._bytes_mark = self.ledger.durable_offset if self.ledger is not None else 0
        self._task = asyncio.get_running_loop().create_task(self._persist(snap, local, pause_ms))
        return True

    def _start_hold(self) -> None:
        now = time.monotonic()
        if now < self._retry_at or now - self._commit_moved_at > self.thresholds.hold_s:
            return  # backing off, or the commit is not moving: holding would only stall writes
        self.node_log.hold_speculative = True
        self.holds += 1
        self._hold_timer = asyncio.get_running_loop().call_later(self.thresholds.hold_s, self._hold_expired)

    def _end_hold(self) -> None:
        if self._hold_timer is not None:
            self._hold_timer.cancel()
            self._hold_timer = None
        if self.node_log.hold_speculative:
            self.node_log.hold_speculative = False
            self._backoff = 0.0

    def _hold_expired(self) -> None:
        """The commit did not catch up in time: give up this attempt, answer the held
        writes now, and try again later (backoff, and only once the commit moves)."""
        self._hold_timer = None
        if not self.node_log.hold_speculative:
            return
        self.holds_abandoned += 1
        self._backoff = min(MAX_BACKOFF_S, max(self.thresholds.hold_s, self._backoff * 2))
        self._retry_at = time.monotonic() + self._backoff
        released = self.node_log.release_hold()
        self._entries += released
        logger.warning(
            "Node %s: snapshot deferred: the commit did not catch up within %.2fs "
            "(%d held writes applied now; retry in %.1fs)",
            self.node_id,
            self.thresholds.hold_s,
            released,
            self._backoff,
        )

    def snapshot_for_follower(self) -> SnapshotInfo | None:
        """Leader: the snapshot to send a follower that needs entries before the log's
        base (InstallSnapshot), or None while one is being taken: none covers the base
        yet (e.g. after a restart the base is the applied position)."""
        latest = self.latest
        if latest is not None and latest.position >= self.node_log.log.base:
            return latest
        if not self.running:
            self.trigger()
        return None

    def adopt_installed(self, info: SnapshotInfo) -> None:
        """A leader's snapshot was installed (``install_service``): it is the only one."""
        self.latest, self.previous = info, None
        self._entries = 0
        self._bytes_mark = self.ledger.durable_offset if self.ledger is not None else 0
        self.history.append({"position": list(info.position), "bytes": info.size, "installed": True})
        del self.history[:-20]

    def capture(self) -> tuple[SnapshotState, dict[str, Any]]:
        """The state, its chain head and this node's ledger anchor, in one synchronous step."""
        log = self.node_log
        position = log.applied
        head, local = "", {}
        if self.ledger is not None:
            chain = self.ledger.chain_state
            if chain.committed != position:
                raise AssertionError(f"ledger committed {chain.committed}, log applied {position}")
            head = chain.committed_head
            keep_from = chain.tail_records[0] if chain.tail_records else chain.records + 1
            local = {"records": chain.records, "keep_from": keep_from}
        applied = max(log.applied, log.ahead)  # an early-applied entry is state, not committed
        return self.machine.capture(position, head, applied, log.commit), local

    async def _persist(self, snap: SnapshotState, local: dict[str, Any], pause_ms: float) -> None:
        started = time.perf_counter()
        try:
            if self.ledger is not None:
                # every record the snapshot's anchor counts is durable before the snapshot
                # is: a crash never leaves a snapshot the log cannot be checked against
                await self.ledger.wait_written()
            info = await self.files.write(snap, local)
            self._step("snapshot_durable")
        except Exception as exc:  # noqa: BLE001  # a failed snapshot keeps the log: retried later
            logger.error("Node %s: snapshot at %s failed: %s", self.node_id, snap.position, exc)
            return
        if self._closed:
            return
        self.previous, self.latest = self.latest, info
        self.history.append(
            {
                "position": list(snap.position),
                "keys": len(snap.keys),
                "bytes": info.size,
                "capture_ms": round(pause_ms, 3),
                "write_ms": round((time.perf_counter() - started) * 1000, 1),
            }
        )
        del self.history[:-20]
        logger.info(
            "Node %s: snapshot at %s (%d keys, %d bytes, capture %.1f ms)",
            self.node_id,
            snap.position,
            len(snap.keys),
            info.size,
            pause_ms,
        )
        try:
            self.cut()
        except Exception as exc:  # noqa: BLE001  # e.g. a segment could not be deleted: the next cut retries
            logger.error(
                "Node %s: log cut after the snapshot at %s failed: %s", self.node_id, snap.position, exc
            )

    def _step(self, name: str) -> None:
        if self.fault is not None:
            self.fault(name)

    def cut(self) -> None:
        """After a confirmed snapshot: memory up to it, the ledger up to the previous one."""
        if self.latest is None:
            return
        self.node_log.log.compact_to(self.latest.position, self.thresholds.trailing_entries)
        if self.ledger is not None and self.previous is not None:
            deleted = self.ledger.compact(int(self.previous.local["keep_from"]))
            self._step("log_cut")
            if deleted:
                logger.info("Node %s: deleted %d ledger segment(s)", self.node_id, deleted)
        self.files.prune()

    def anchor(self) -> tuple[dict[str, Any], int, Position, str] | None:
        """VERIFY: the latest snapshot, read back and checked (raises if it is corrupt),
        and where the log must continue it: its record count, position and chain head."""
        if self.latest is None or self.ledger is None:
            return None
        content, local = self.files.read(self.latest.position)
        if not local:
            raise SnapshotFormatError("no local trailer")
        meta = read_meta(content)
        records = int(local["records"])
        position = (int(meta["position"][0]), int(meta["position"][1]))
        described = {
            "file": file_name(position),
            "position": list(position),
            "records": records,
            "bytes": len(content),
        }
        return described, records, position, str(meta["chain_head"])

    async def aclose(self) -> None:
        """Stop: a snapshot being written finishes (its file stays valid), no cut after."""
        self._closed = True
        if self._hold_timer is not None:
            self._hold_timer.cancel()
            self._hold_timer = None
            self.node_log.release_hold()
        if self._task is not None:
            await asyncio.gather(self._task, return_exceptions=True)
        await self.files.close()

    # ── restart ──────────────────────────────────────────────────────

    def open_ledger(self) -> list[LedgerRecord]:
        """Read the snapshots' anchors, then open the ledger with them as scan marks."""
        files = self.files
        files.remove_temporary()
        self._candidates = []
        for position in files.positions():
            try:
                content, local = files.read(position)
            except (SnapshotFormatError, OSError) as exc:
                files.quarantine(position, str(exc))
                continue
            if not local or "records" not in local:
                files.quarantine(position, "no local trailer")
                continue
            self._candidates.append(_Candidate(position, content, local))
        assert self.ledger is not None
        records = list(self.ledger.open(marks=[int(c.local["records"]) for c in self._candidates]))
        remove_superseded(self.ledger.directory, self.ledger.segments)
        return records

    def restore(self, records: list[LedgerRecord]) -> Restored | None:
        """Restore the newest usable snapshot; None when the log starts at genesis and
        none is usable (replay everything). Raises if the log needs a snapshot."""
        scan = self.ledger.opened
        # the triggers count from here: the replayed records, not the whole kept log
        self._bytes_mark, self._entries = self.ledger.durable_offset, 0
        chosen: tuple[_Candidate, SnapshotState] | None = None
        usable: list[tuple[_Candidate, SnapshotState]] = []
        for candidate in self._candidates:
            try:
                snap = decode(candidate.content)
            except SnapshotFormatError as exc:
                self.files.quarantine(candidate.position, str(exc))
                continue
            count = int(candidate.local["records"])
            if scan.marks.get(count) != (snap.position, snap.chain_head):
                reason = f"the log does not continue it at record {count}"
                self.files.quarantine(candidate.position, reason)
                continue
            usable.append((candidate, snap))
        if usable:
            chosen = usable[0]
        self._candidates = []
        if chosen is None:
            if scan.first_record > 0:
                raise LedgerCorruptionError(
                    0, f"the log starts after record {scan.first_record} and no snapshot is usable"
                )
            return None
        candidate, snap = chosen
        self.machine.restore(snap)
        infos = [
            SnapshotInfo(
                c.position,
                self._path(c.position),
                len(c.content),
                c.local,
                None,
                len(c.content),
                s.chain_head,
            )
            for c, s in usable
        ]
        self.latest = infos[0]
        self.previous = infos[1] if len(infos) > 1 else None
        split_at = int(candidate.local["records"]) - scan.first_record
        before, after = records[:split_at], records[split_at:]
        self._entries = sum(1 for r in after if r.payload["kind"] == "op")
        logger.info(
            "Node %s: restored snapshot at %s (%d keys); replaying %d later records",
            self.node_id,
            snap.position,
            len(snap.keys),
            len(after),
        )
        return Restored(snap, pending_tail(before, snap.position), after)

    def _path(self, position: Position) -> Any:
        return self.files.directory / file_name(position) if self.files.directory is not None else None


def pending_tail(records: list[LedgerRecord], position: Position) -> list[LedgerRecord]:
    """The entries after *position* among *records* (written before the snapshot was
    taken, not committed then), after the truncates among them."""
    pending: list[LedgerRecord] = []
    for record in records:
        p = record.payload
        if p["kind"] == "op" and p["v"] in ENTRY_VERSIONS and (int(p["epoch"]), int(p["seq"])) > position:
            pending.append(record)
        elif p["kind"] == "truncate":
            target = (int(p["epoch"]), int(p["seq"]))
            while pending and (int(pending[-1].payload["epoch"]), int(pending[-1].payload["seq"])) > target:
                pending.pop()
    return pending
