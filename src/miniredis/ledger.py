"""
Persistent hash-chained write log (M20).

Every committed mutation is appended to ``<data-dir>/ledger.jsonl`` (P7: its segments) *before* it
is applied to the store (write-ahead); a restart rebuilds the store from it.

Record format (version 1)
─────────────────────────
Version 2 records (Raft log entries, ``commit`` and ``truncate``, P5): ``ledger_log.py``; replay:
``ledger_replay.py``; segment files and their version 3 headers (P7): ``ledger_segments.py``.

One JSON object per line, terminated by ``\\n``:

``op`` — one replicated write::

    {"v":1,"kind":"op","epoch":E,"seq":S,"op":"SET"|"DEL"|"EXPIRE",
     "key":<b64>,"value":<b64>,"ttl":<int>,"deadline_ms":<int>,
     "token":<fencing token or "">,"prev":<hex>,"hash":<hex>}

``op`` with ``"op":"TXN"`` is one committed 2PC transaction: ``key`` is the
txid and ``value`` the JSON list of its SET/DEL operations, applied together.

``txn`` — a two-phase-commit participant/coordinator record (not a replicated
write; it does not take part in the epoch/sequence ordering). ``APPLIED`` marks a
committed transaction whose effects arrived inside an installed snapshot::

    {"v":1,"kind":"txn","phase":"PREPARE"|"COMMIT"|"ABORT"|"APPLIED","txid":<str>,
     "coordinator":<node id>,"txepoch":<int>,"participants":[...],
     "ops":<b64 JSON ops or "">,"reason":<str>,"prev":<hex>,"hash":<hex>}

``checkpoint`` — a leader snapshot installed by a recovering replica::

    {"v":1,"kind":"checkpoint","epoch":E,"seq":S,"digest":<history digest>,
     "adopt":<leader's chain head or "">,"items":[[<b64 key>,<b64 value>,<deadline_ms>],...],
     "watermarks":{<b64 key>:<token>},"prev":<hex>,"hash":<hex>}

``repair`` — a Merkle anti-entropy repair (only the keys that differed)::

    {"v":1,"kind":"repair","epoch":E,"seq":S,"digest":<history digest>,
     "adopt":<leader's chain head or "">,"changes":[[<b64 key>,<b64 value or null>,<deadline_ms>],...],
     "watermarks":{<b64 key>:<token>},"prev":<hex>,"hash":<hex>}

A ``null`` value is a deletion. Replaying the log up to a repair record and then
applying its changes yields exactly the leader's state at (E, S); like a checkpoint,
the chain head afterwards is ``adopt`` when present. Both records may carry a client
session table as ``"sessions"`` (P6 Raft nodes; read only: P7 writes none).

``epoch``/``seq`` are the authoritative leadership epoch and per-epoch
replication sequence; ``deadline_ms`` is the absolute expiry deadline on the
cluster's corrected wall clock (0 = no TTL), so replay never extends a TTL.

Hash chain
──────────
``hash = sha256(canonical_json(record without "hash"))`` where canonical JSON
has sorted keys, no whitespace and ASCII escapes. ``prev`` is the previous
record's chain head; the first record links to ``GENESIS_HASH``. The chain
head after an ``op`` is its ``hash``. After a ``checkpoint`` it is ``adopt``
(the leader's head at the snapshot point) when present — so a replica that
caught up by snapshot keeps producing exactly the leader's hashes for later
writes — otherwise the checkpoint's own hash. No node-specific field is
hashed, so replicas applying the same operation stream build identical chains —
but ``txn`` records (2PC bookkeeping) are node-local, so once transactions ran,
heads match only after a node adopts the leader's head (checkpoint / repair).

Ordering rules checked on replay and by VERIFY: within an epoch sequences are contiguous
(S, S+1, ...); a newer epoch restarts at sequence 1; a checkpoint may not move to an older epoch.

Durability policies (``--fsync``)
──────────────────────────────────
Every append builds its record on the event loop, in commit order, and queues it for
the ledger's writer thread (``ledger_fsync.GroupCommit``, P9 b), which writes the
queue in order (so the file order is the commit order) and fsyncs: no write, flush or
fsync runs on the event loop. An fsync covers every record written before it started.

``always``   the next fsync starts as soon as a record is written; client and
             replication acknowledgements wait for the fsync covering their
             record. Survives process and OS crashes for every acknowledged write.
``batch``    the same, but the fsync waits ``fsync_interval_ms`` (default 2 ms)
             first, so more records share it.
``interval`` acknowledgements wait for the write, not the fsync; fsync every
             ``fsync_interval_ms`` (default 1000 ms). Survives a process crash (data
             is in the OS page cache); an OS crash or power loss can lose an interval
             of writes. One thread writes and fsyncs, so a write queued during a slow
             fsync (and its acknowledgement) waits for it.

Read-before-durable window: a write is applied as soon as its record is appended
(queued for the writer), before it is written and fsynced; only its acknowledgement
waits. A process crash in the window loses it too (its writer never got an
acknowledgement). A read can therefore see a
write that is not durable yet, and an OS crash or power loss before the fsync loses
it (its writer never got an acknowledgement). Under quorum writes (the Raft log) an
entry is applied only once committed: a majority, each node counting its copy after its
own fsync (on a single node, its own fsync), so what a read sees survives a crash. In
async mode (applied at the leader's append) a crash in the window loses a write a reader saw.

Failure handling
────────────────
* A trailing record without its terminating newline is an interrupted append:
  it is moved to ``ledger.jsonl.torn-<ms>`` and the file truncated to the last
  complete record.
* Any *complete* record that fails parsing, hash, link or ordering checks
  raises ``LedgerCorruptionError``: the node refuses to start (fail closed) and
  the file is left untouched for investigation.
* A failed write or fsync marks the ledger failed (fail-stop): waiting writes get
  "applied but not durable", every later append raises, and the node halts until
  restart (``miniredis.fail_stop``): it refuses reads and writes, a leader steps
  down. A restart replays what is on disk and the node catches up as a replica.
* An OS-level lock on ``<data-dir>/LOCK`` prevents two processes from sharing
  one ledger.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import logging
import os
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from miniredis import ledger_log
from miniredis.ledger_fsync import GroupCommit, Rotation

logger = logging.getLogger(__name__)

FORMAT_VERSION = 1
GENESIS_HASH = hashlib.sha256(b"miniredis-ledger:v1:genesis").hexdigest()
FSYNC_POLICIES = ("always", "batch", "interval")
DEFAULT_INTERVAL_MS = {"always": 0, "batch": 2, "interval": 1000}
LEDGER_FILE = "ledger.jsonl"
OPS = ("SET", "DEL", "EXPIRE", "TXN")


class LedgerError(Exception):
    """Base class for ledger failures."""


class LedgerCorruptionError(LedgerError):
    def __init__(self, line_no: int, reason: str) -> None:
        super().__init__(f"line {line_no}: {reason}")
        self.line_no = line_no
        self.reason = reason


class LedgerWriteError(LedgerError):
    """An append or fsync failed; the ledger refuses further writes."""


def canonical_json(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def record_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json(payload)).hexdigest()


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def unb64(text: str) -> bytes:
    return base64.b64decode(text.encode("ascii"), validate=True)


@dataclass(frozen=True)
class LedgerRecord:
    payload: dict[str, Any]
    hash: str
    end_offset: int = 0  # file offset just past this record (for durability waits)

    @property
    def kind(self) -> str:
        return self.payload["kind"]

    @property
    def epoch(self) -> int:
        return int(self.payload["epoch"])

    @property
    def seq(self) -> int:
        return int(self.payload["seq"])


@dataclass
class ChainState:
    head: str = GENESIS_HASH
    epoch: int = 0  # the last entry's position (after a truncate: the position kept)
    seq: int = 0
    records: int = 0
    # Raft log (ledger_log.py): the last committed position, the chain head right after
    # it, and the uncommitted entries since, each with the head right after it.
    committed: tuple[int, int] = (0, 0)
    committed_head: str = GENESIS_HASH
    tail: list[tuple[tuple[int, int], str]] = field(default_factory=list)
    tail_records: list[int] = field(default_factory=list)  # P7: each tail entry's record number

    def copy(self) -> ChainState:
        return ChainState(
            self.head,
            self.epoch,
            self.seq,
            self.records,
            self.committed,
            self.committed_head,
            list(self.tail),
            list(self.tail_records),
        )


_OP_FIELDS = {"v", "kind", "epoch", "seq", "op", "key", "value", "ttl", "deadline_ms", "token", "prev"}
_CHECKPOINT_FIELDS = {"v", "kind", "epoch", "seq", "digest", "adopt", "items", "watermarks", "prev"}
_REPAIR_FIELDS = {"v", "kind", "epoch", "seq", "digest", "adopt", "changes", "watermarks", "prev"}
_TXN_FIELDS = {
    "v",
    "kind",
    "phase",
    "txid",
    "coordinator",
    "txepoch",
    "participants",
    "ops",
    "reason",
    "prev",
}
TXN_PHASES = ("PREPARE", "COMMIT", "ABORT", "APPLIED")  # APPLIED: committed state arrived by snapshot


def check_record(state: ChainState, line_no: int, obj: Any) -> LedgerRecord:
    """Validate one decoded record against the chain so far and advance *state*."""
    if not isinstance(obj, dict) or "hash" not in obj:
        raise LedgerCorruptionError(line_no, "record is not an object with a hash")
    claimed = obj["hash"]
    payload = {k: v for k, v in obj.items() if k != "hash"}
    kind: Any = payload.get("kind")
    version = payload.get("v")
    if version != FORMAT_VERSION and not ledger_log.known(version, kind):
        raise LedgerCorruptionError(line_no, f"unsupported format version {version!r} for {kind!r}")
    if kind == "txn":
        return _check_txn_record(state, line_no, payload, claimed)
    if kind in ("commit", "truncate"):
        return _check_log_record(state, line_no, kind, payload, claimed)
    if version == FORMAT_VERSION and state.tail:
        raise LedgerCorruptionError(line_no, f"version 1 {kind} after uncommitted log entries")
    expected_fields = {"op": _OP_FIELDS, "checkpoint": _CHECKPOINT_FIELDS, "repair": _REPAIR_FIELDS}.get(kind)
    if expected_fields is None:
        raise LedgerCorruptionError(line_no, f"unknown record kind {kind!r}")
    if set(payload) - ({"sessions"} if kind != "op" else set()) != ledger_log.op_fields(
        expected_fields, version
    ) or ledger_log.bad_timestamp(payload):
        raise LedgerCorruptionError(line_no, f"fields {sorted(payload)} do not match a {kind} record")
    if record_hash(payload) != claimed:
        raise LedgerCorruptionError(line_no, "hash does not match record content (modified record)")
    if payload["prev"] != state.head:
        raise LedgerCorruptionError(
            line_no, "previous-hash link broken (record removed, inserted or reordered)"
        )
    epoch, seq = payload["epoch"], payload["seq"]
    if not isinstance(epoch, int) or not isinstance(seq, int) or epoch < 0 or seq < 0:
        raise LedgerCorruptionError(line_no, "epoch/seq must be non-negative integers")

    if kind == "op":
        if payload["op"] not in OPS and not (
            version in ledger_log.ENTRY_VERSIONS and payload["op"] in ledger_log.LOG_OPS
        ):
            raise LedgerCorruptionError(line_no, f"unknown operation {payload['op']!r}")
        if state.records and epoch < state.epoch:
            raise LedgerCorruptionError(line_no, f"epoch {epoch} is older than {state.epoch}")
        if state.records and epoch == state.epoch:
            if seq != state.seq + 1:
                raise LedgerCorruptionError(
                    line_no, f"sequence {seq} does not follow {state.seq} in epoch {epoch}"
                )
        elif seq != 1:
            raise LedgerCorruptionError(line_no, f"epoch {epoch} must start at sequence 1, got {seq}")
        try:
            unb64(payload["key"])
            unb64(payload["value"])
        except (ValueError, TypeError) as exc:
            raise LedgerCorruptionError(line_no, f"invalid base64 payload: {exc}") from None
        state.head = claimed
    else:
        if state.records and epoch < state.epoch:
            raise LedgerCorruptionError(line_no, f"{kind} moves back to epoch {epoch} < {state.epoch}")
        if kind == "repair":
            try:
                for key, value, deadline in payload["changes"]:
                    unb64(key)
                    if value is not None:
                        unb64(value)
                    if not isinstance(deadline, int):
                        raise TypeError("deadline must be an integer")
            except (ValueError, TypeError) as exc:
                raise LedgerCorruptionError(line_no, f"invalid repair change: {exc}") from None
        state.head = payload["adopt"] or claimed
    state.epoch, state.seq = epoch, seq
    state.records += 1
    ledger_log.advance(state, kind, payload, claimed)
    return LedgerRecord(payload, claimed)


def _check_log_record(
    state: ChainState, line_no: int, kind: str, payload: dict[str, Any], claimed: str
) -> LedgerRecord:
    if record_hash(payload) != claimed:
        raise LedgerCorruptionError(line_no, "hash does not match record content (modified record)")
    if payload.get("prev") != state.head:
        raise LedgerCorruptionError(
            line_no, "previous-hash link broken (record removed, inserted or reordered)"
        )
    reason = ledger_log.check_log_record(state, kind, payload)
    if reason is not None:
        raise LedgerCorruptionError(line_no, reason)
    ledger_log.advance(state, kind, payload, claimed)
    state.records += 1
    return LedgerRecord(payload, claimed)


def _check_txn_record(state: ChainState, line_no: int, payload: dict[str, Any], claimed: str) -> LedgerRecord:
    """2PC records are hash-chained like every record but leave epoch/seq alone."""
    if set(payload) != _TXN_FIELDS:
        raise LedgerCorruptionError(line_no, f"fields {sorted(payload)} do not match a txn record")
    if record_hash(payload) != claimed:
        raise LedgerCorruptionError(line_no, "hash does not match record content (modified record)")
    if payload["prev"] != state.head:
        raise LedgerCorruptionError(
            line_no, "previous-hash link broken (record removed, inserted or reordered)"
        )
    if payload["phase"] not in TXN_PHASES or not isinstance(payload["txid"], str):
        raise LedgerCorruptionError(line_no, f"invalid txn record phase {payload['phase']!r}")
    try:
        unb64(payload["ops"])
    except (ValueError, TypeError) as exc:
        raise LedgerCorruptionError(line_no, f"invalid base64 payload: {exc}") from None
    state.head = claimed
    state.records += 1
    return LedgerRecord(payload, claimed)


@dataclass
class VerifyReport:
    ok: bool
    records: int
    last_epoch: int
    last_sequence: int
    head_hash: str
    first_invalid_line: int | None = None
    error: str | None = None
    torn_tail_bytes: int = 0
    path: str = ""
    segments: list[str] | None = None  # P7: listed once the ledger has more than one segment
    snapshot: dict[str, Any] | None = None  # P7: the snapshot the kept segments continue from

    def as_dict(self) -> dict[str, Any]:
        extra = {k: v for k, v in (("segments", self.segments), ("snapshot", self.snapshot)) if v is not None}
        return {
            "ok": self.ok,
            "path": self.path,
            "records": self.records,
            "last_epoch": self.last_epoch,
            "last_sequence": self.last_sequence,
            "head_hash": self.head_hash,
            "first_invalid_line": self.first_invalid_line,
            "error": self.error,
            "torn_tail_bytes": self.torn_tail_bytes,
            **extra,
        }


def scan(data: bytes) -> tuple[list[LedgerRecord], ChainState, int]:
    """Validate *data* (whole file contents). Returns records, chain state, torn-tail size;
    raises LedgerCorruptionError for any invalid complete record."""
    state = ChainState()
    records: list[LedgerRecord] = []
    complete_end = data.rfind(b"\n") + 1
    torn = len(data) - complete_end
    offset = 0
    for line_no, line in enumerate(data[:complete_end].split(b"\n")[:-1], start=1):
        offset += len(line) + 1
        try:
            obj = json.loads(line.decode("ascii"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise LedgerCorruptionError(line_no, f"unparsable record: {exc}") from None
        record = check_record(state, line_no, obj)
        records.append(LedgerRecord(record.payload, record.hash, offset))
    return records, state, torn


def verify_file(path: Path) -> VerifyReport:
    """Independently re-read and verify a ledger file."""
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        data = b""
    try:
        records, state, torn = scan(data)
    except LedgerCorruptionError as exc:
        return VerifyReport(False, 0, 0, 0, "", exc.line_no, exc.reason, path=str(path))
    error = f"incomplete trailing record ({torn} bytes)" if torn else None
    return VerifyReport(
        torn == 0,
        state.records,
        state.epoch,
        state.seq,
        state.head,
        state.records + 1 if torn else None,
        error,
        torn,
        str(path),
    )


class WriteLedger:
    """Append-only hash-chained log for one node."""

    def __init__(
        self,
        directory: str | os.PathLike[str],
        fsync_policy: str = "always",
        fsync_interval_ms: int | None = None,
        segment_bytes: int | None = None,
    ) -> None:
        if fsync_policy not in FSYNC_POLICIES:
            raise ValueError(f"fsync policy must be one of {FSYNC_POLICIES}")
        self.directory = Path(directory)
        self.path = self.directory / LEDGER_FILE
        self.fsync_policy = fsync_policy
        interval = DEFAULT_INTERVAL_MS[fsync_policy] if fsync_interval_ms is None else fsync_interval_ms
        window = 0.0 if fsync_policy == "always" else max(0, interval) / 1000.0
        self._commit = GroupCommit(str(self.path), window, fsync_policy != "interval", LedgerWriteError)
        self._state = ChainState()
        self._lock: Any | None = None
        self.opened: Any = None  # ledger_segments.ScanResult of open()
        self.anchor: Callable[[], Any] | None = None  # P7: VERIFY checks the log continues this snapshot
        self.segment_bytes = segment_bytes or 16 * 1024 * 1024  # P7: rotate here (ledger_segments)
        self.segments: list[Any] = []  # ledger_segments.Segment, oldest first; the last is appended to
        self.log_end = 0  # end offset of the last record that changed the log (op, truncate)

    # ── lifecycle ────────────────────────────────────────────────────

    def open(self, marks: Iterable[int] = ()) -> list[LedgerRecord]:
        """Lock, validate every segment, return the records to replay (scan in ``opened``)."""
        self.directory.mkdir(parents=True, exist_ok=True)
        self._lock = _segs.DirLock(self.directory)
        try:
            scan = self.opened = _segs.scan_segments(self.directory, marks)  # raises: fail closed
            _segs.discard_torn_tail(scan)
            self.segments = scan.segments or [_segs.Segment(0, self.path, 0)]
            self.path, self.segments[-1].open = self.segments[-1].path, True
            self._state = state = scan.state
            self._commit.attach(open(self.path, "ab"), scan.end)  # noqa: SIM115  # closed in close()
        except BaseException:
            self._lock.release()
            self._lock = None
            raise
        logger.info(
            "Ledger %s: %d records in %d segment(s), epoch=%s seq=%s head=%s (fsync=%s)",
            self.directory,
            state.records,
            len(self.segments),
            state.epoch,
            state.seq,
            state.head[:12],
            self.fsync_policy,
        )
        return scan.records

    def rotate(self, reset: ChainState | None = None) -> None:
        """Continue in a new segment file (P7). With *reset* (a snapshot install) the new
        segment restarts the log at that state and supersedes every older segment. The
        writer creates the file (``GroupCommit.rotate``); the retired segment stays
        ``open`` (never deleted) until its last fsync."""
        index = self.segments[-1].index + 1
        path = self.directory / _segs.segment_name(index)
        state = reset if reset is not None else self._state
        line = _segs.header_line(index, state, reset=reset is not None)
        retired = _segs.retired(self.segments[-1])
        self._commit.rotate(Rotation(path, line, retired, lambda: _segs.sync_directory(self.directory)))
        self.path, self._state = path, state.copy()
        self.segments.append(_segs.Segment(index, path, state.records, len(line), open=True))

    def compact(self, keep_from_record: int) -> int:
        """Delete the segments holding only records before *keep_from_record* (P7)."""
        return len(_segs.delete_before(self.segments, keep_from_record, self.segments[-1].index))

    async def start(self) -> None:
        self._commit.start()

    def set_failure_listener(self, listener: Callable[[str], None]) -> None:
        """*listener* runs once, on the event loop, when a write or fsync fails."""
        self._commit.on_failure = listener

    async def close(self) -> None:
        try:
            await self._commit.close()  # the writer stops first: never close the file under it
        finally:
            if self._commit.file is not None:
                self._commit.file.close()
                self._commit.file = None
        if self._lock is not None:
            self._lock.release()
            self._lock = None

    # ── state ────────────────────────────────────────────────────────

    @property
    def head_hash(self) -> str:
        return self._state.head

    @property
    def last_epoch(self) -> int:
        return self._state.epoch

    @property
    def last_sequence(self) -> int:
        return self._state.seq

    @property
    def record_count(self) -> int:
        return self._state.records

    @property
    def failed(self) -> str | None:
        return self._commit.failure

    @property
    def durable_offset(self) -> int:  # every byte of the file before this offset has been fsynced
        return self._commit.durable

    @property
    def group_commit(self) -> GroupCommit:  # P9 a4: the Raft leader listens for durable offsets
        return self._commit

    def head(self) -> dict[str, Any]:
        state = self._state
        return {"records": state.records, "epoch": state.epoch, "seq": state.seq, "hash": state.head}

    @property
    def chain_state(self) -> ChainState:  # P7: the compactor's anchor (record count, tail, heads)
        return self._state

    async def wait_written(self) -> None:
        """P7: return once every record written so far is durable (as the policy acknowledges)."""
        await self._commit.wait(self._commit.written)

    async def settle(self) -> None:
        """Return once every record appended so far is written (VERIFY reads the files)."""
        with contextlib.suppress(LedgerWriteError):  # failed: VERIFY reads what is there
            await self._commit.wait(self._commit.written, durable=False)

    # ── appends ──────────────────────────────────────────────────────

    def next_local_sequence(self, epoch: int) -> int:
        """Sequence for a write that has no replicator to allocate one."""
        return self._state.seq + 1 if epoch == self._state.epoch and self._state.records else 1

    def append_op(
        self,
        *,
        epoch: int,
        seq: int,
        op: str,
        key: bytes,
        value: bytes = b"",
        ttl_seconds: int = 0,
        deadline_ms: int = 0,
        token: str = "",
        entry: bool = False,
        ts_ms: int = 0,
    ) -> LedgerRecord:
        """A version 1 op (applied as written), or with *entry* a Raft log entry
        (version 2, applied once a commit record covers it; 3 with a timestamp)."""
        payload = {
            "v": ledger_log.LOG_VERSION if entry else FORMAT_VERSION,
            "kind": "op",
            "epoch": int(epoch),
            "seq": int(seq),
            "op": op.upper(),
            "key": b64(key),
            "value": b64(value),
            "ttl": int(ttl_seconds),
            "deadline_ms": int(deadline_ms),
            "token": token or "",
            "prev": self._state.head,
        }
        ledger_log.stamp(payload, ts_ms if entry else 0)
        record = self._append(payload)
        self.log_end = record.end_offset
        return record

    def append_commit(self, position: tuple[int, int]) -> LedgerRecord | None:
        """Mark every log entry up to *position* committed (None if it already is)."""
        if position == self._state.committed:
            return None
        return self._append(ledger_log.commit_payload(self._state.head, position))

    def append_truncate(self, position: tuple[int, int]) -> LedgerRecord | None:
        """Drop the uncommitted entries after *position* (None if there are none)."""
        if (self._state.epoch, self._state.seq) == position:
            return None
        adopt = ledger_log.head_at(self._state, position)
        if adopt is None:
            raise LedgerWriteError(f"cannot truncate to {position}: committed or not in the log")
        record = self._append(ledger_log.truncate_payload(self._state.head, position, adopt))
        self.log_end = record.end_offset
        return record

    @property
    def committed(self) -> tuple[int, int]:
        return self._state.committed

    def append_txn(
        self,
        *,
        phase: str,
        txid: str,
        coordinator: str,
        txepoch: int,
        participants: list[str],
        ops: bytes = b"",
        reason: str = "",
    ) -> LedgerRecord:
        """Append a 2PC PREPARE / COMMIT / ABORT record (raises LedgerWriteError)."""
        payload = {
            "v": FORMAT_VERSION,
            "kind": "txn",
            "phase": phase,
            "txid": txid,
            "coordinator": coordinator,
            "txepoch": int(txepoch),
            "participants": list(participants),
            "ops": b64(ops),
            "reason": reason,
            "prev": self._state.head,
        }
        return self._append(payload)

    def append_checkpoint(
        self,
        *,
        epoch: int,
        seq: int,
        digest: str,
        adopt_head: str,
        items: list[tuple[bytes, bytes, float | None]],
        watermarks: dict[bytes, str],
    ) -> LedgerRecord:
        payload = {
            "v": FORMAT_VERSION,
            "kind": "checkpoint",
            "epoch": int(epoch),
            "seq": int(seq),
            "digest": digest,
            "adopt": adopt_head,
            "items": [[b64(k), b64(v), int(exp * 1000) if exp is not None else 0] for k, v, exp in items],
            "watermarks": {b64(k): str(t) for k, t in watermarks.items()},
            "prev": self._state.head,
        }
        return self._append(payload)

    def append_repair(
        self,
        *,
        epoch: int,
        seq: int,
        digest: str,
        adopt_head: str,
        changes: list[tuple[bytes, bytes | None, float | None]],
        watermarks: dict[bytes, str],
    ) -> LedgerRecord:
        """Write-ahead record of a Merkle repair: the changed keys and the adopted head."""
        payload = {
            "v": FORMAT_VERSION,
            "kind": "repair",
            "epoch": int(epoch),
            "seq": int(seq),
            "digest": digest,
            "adopt": adopt_head,
            "changes": [
                [b64(k), b64(v) if v is not None else None, int(round(exp * 1000)) if exp is not None else 0]
                for k, v, exp in changes
            ],
            "watermarks": {b64(k): str(t) for k, t in watermarks.items()},
            "prev": self._state.head,
        }
        return self._append(payload)

    def _append(self, payload: dict[str, Any]) -> LedgerRecord:
        """Check, write and flush one record (``ledger_append``); its fsync follows on the
        ledger's thread. Synchronous on purpose: callers append and apply with no await between."""
        if self._commit.failure is not None:
            raise LedgerWriteError(f"ledger unavailable after earlier failure: {self._commit.failure}")
        if self._commit.file is None:
            raise LedgerWriteError("ledger is not open")
        try:
            digest, line, trial = _own.prepare(self._state, payload)
        except LedgerCorruptionError as exc:
            # Refuse to persist a record the verifier would reject (e.g. a sequence gap).
            raise LedgerWriteError(f"refusing to append invalid record: {exc.reason}") from None
        end = self._commit.submit(line)  # to the writer (inline without one: raises if it fails)
        if trial is None:
            _own.advance_own(self._state, payload, digest)
        else:
            self._state = trial
        self.segments[-1].size += len(line)
        if self.segments[-1].size >= self.segment_bytes:
            self.rotate()
        return LedgerRecord(payload, digest, end)

    async def wait_durable(self, record: LedgerRecord) -> None:
        """Return once *record* meets the policy's acknowledgement rule (raises if it cannot)."""
        await self._commit.wait(record.end_offset)

    async def wait_log_durable(self) -> None:
        """Once every record that changed the log (entries, truncations) meets that rule;
        commit markers and other records written after the last one are not waited for."""
        await self._commit.wait(self.log_end)

    # ── verification ─────────────────────────────────────────────────

    def verify(self) -> VerifyReport:
        """Re-read every segment from disk and check them independently of in-memory state
        (after ``settle`` while the writer runs: the files hold every record appended)."""
        return _segs.verify_directory(self.directory, self._state, self.path, self.anchor)


from miniredis import ledger_append as _own  # noqa: E402  # own-record fast path (P9)
from miniredis import ledger_segments as _segs  # noqa: E402  # segments build on this module
