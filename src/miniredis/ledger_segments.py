"""The ledger as a sequence of segment files (P7): compaction deletes whole old segments.

Files, in ``<data-dir>``: ``ledger.jsonl`` is segment 0 (the single file of earlier
versions, so an existing data directory needs no migration), then
``ledger-000001.jsonl``, ``ledger-000002.jsonl``, ... The ledger appends to the
highest-numbered one and starts the next once it reaches ``segment_bytes``.

Every segment after segment 0 starts with a header record, version 3::

    {"v":3,"kind":"segment","index":N,"reset":false,"state":{...},"prev":<hex>,"hash":<hex>}

``state`` is the verifier's chain state right before the segment's first record: the
chain head, the last position, the record count, the committed position and the head
right after it, and the uncommitted entries since, each with the head right after it
(``ledger.ChainState``). The header is chain-neutral: ``prev`` must equal the state's
head and the head stays unchanged, like a ``commit`` record, so every node still
builds the same chain whatever its segment sizes. Its hash covers its content.

A scan starts from the oldest segment present. If that is segment 0 it starts at
genesis; otherwise the first header gives the state, so a segment can be checked
after the older ones were deleted. Each later non-reset header must equal the state
the scan reached. What anchors the kept segments is the snapshot: restart (and
VERIFY) check that the log passes the snapshot's record count with exactly the
snapshot's position and chain head (``marks``).

A ``reset`` header (InstallSnapshot, M2) starts the log afresh at a snapshot's
position: the records before it are superseded and dropped by the scan, so a crash
before the older segments are deleted leaves a valid ledger.

Torn tails: only the newest segment may end in an incomplete record; it is moved to
``<name>.torn-<ms>`` and the file truncated, as before. A newest segment left empty
by that (its header was torn) is deleted.
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from miniredis.ledger import (
    LEDGER_FILE,
    ChainState,
    LedgerCorruptionError,
    LedgerRecord,
    LedgerWriteError,
    VerifyReport,
    WriteLedger,
    canonical_json,
    check_record,
    record_hash,
)

logger = logging.getLogger(__name__)

HEADER_VERSION = 3
DEFAULT_SEGMENT_BYTES = 16 * 1024 * 1024
_NAME = re.compile(r"^ledger-(\d{6})\.jsonl$")
Position = tuple[int, int]


def make_ledger(config: Any) -> WriteLedger | None:
    """The node's ledger (M20), in segments of ``ledger_segment_bytes``; None in memory."""
    if not config.data_dir:
        return None
    return WriteLedger(
        config.data_dir, config.fsync_policy, config.fsync_interval_ms, config.ledger_segment_bytes
    )


def segment_name(index: int) -> str:
    return LEDGER_FILE if index == 0 else f"ledger-{index:06d}.jsonl"


def list_segments(directory: Path) -> list[tuple[int, Path]]:
    """The segment files in *directory*, oldest first."""
    found = []
    for path in directory.iterdir() if directory.exists() else ():
        if path.name == LEDGER_FILE:
            found.append((0, path))
        elif match := _NAME.match(path.name):
            found.append((int(match.group(1)), path))
    return sorted(found)


def state_to_json(state: ChainState) -> dict[str, Any]:
    return {
        "head": state.head,
        "epoch": state.epoch,
        "seq": state.seq,
        "records": state.records,
        "committed": list(state.committed),
        "committed_head": state.committed_head,
        "tail": [[list(position), head] for position, head in state.tail],
        "tail_records": list(state.tail_records),
    }


def state_from_json(obj: Any) -> ChainState:
    try:
        return ChainState(
            str(obj["head"]),
            int(obj["epoch"]),
            int(obj["seq"]),
            int(obj["records"]),
            (int(obj["committed"][0]), int(obj["committed"][1])),
            str(obj["committed_head"]),
            [((int(p[0]), int(p[1])), str(h)) for p, h in obj["tail"]],
            [int(r) for r in obj["tail_records"]],
        )
    except (KeyError, TypeError, ValueError, IndexError) as exc:
        raise ValueError(f"invalid segment state: {exc!r}") from None


def header_line(index: int, state: ChainState, reset: bool = False) -> bytes:
    payload = {
        "v": HEADER_VERSION,
        "kind": "segment",
        "index": index,
        "reset": reset,
        "state": state_to_json(state),
        "prev": state.head,
    }
    return canonical_json({**payload, "hash": record_hash(payload)}) + b"\n"


def _check_header(index: int, obj: Any) -> tuple[ChainState, bool]:
    if not isinstance(obj, dict) or obj.get("kind") != "segment" or obj.get("v") != HEADER_VERSION:
        raise LedgerCorruptionError(1, f"segment {index} does not start with a segment header")
    payload = {k: v for k, v in obj.items() if k != "hash"}
    if set(payload) != {"v", "kind", "index", "reset", "state", "prev"}:
        raise LedgerCorruptionError(1, f"fields {sorted(payload)} do not match a segment header")
    if record_hash(payload) != obj["hash"]:
        raise LedgerCorruptionError(1, "hash does not match record content (modified segment header)")
    if payload["index"] != index:
        raise LedgerCorruptionError(1, f"segment header names segment {payload['index']}, file is {index}")
    try:
        state = state_from_json(payload["state"])
    except ValueError as exc:
        raise LedgerCorruptionError(1, str(exc)) from None
    if payload["prev"] != state.head:
        raise LedgerCorruptionError(1, "segment header's prev is not its state's head")
    return state, bool(payload["reset"])


@dataclass
class Segment:
    index: int
    path: Path
    first_record: int  # records before this segment (its header's state.records)
    size: int = 0
    open: bool = False  # still open for writing or for its last fsync: never deleted


@dataclass
class ScanResult:
    records: list[LedgerRecord]
    state: ChainState
    segments: list[Segment]
    torn: int = 0  # bytes of an incomplete record at the end of the newest segment
    end: int = 0  # logical offset after the last complete record (ledger_fsync offsets)
    # record count -> (committed position, head right after it) once the scan reached it
    marks: dict[int, tuple[Position, str]] = field(default_factory=dict)

    @property
    def first_record(self) -> int:
        """Records the oldest kept segment starts after (0: the log starts at genesis)."""
        return self.segments[0].first_record if self.segments else 0


class SegmentError(LedgerCorruptionError):
    """A corruption located in one segment file."""

    def __init__(self, path: Path, line_no: int, reason: str) -> None:
        super().__init__(line_no, f"{path.name}: {reason}" if path.name != LEDGER_FILE else reason)
        self.path = path


def scan_segments(directory: Path, marks: Iterable[int] = (), *, allow_torn: bool = True) -> ScanResult:
    """Validate every segment in *directory*, oldest first (raises ``SegmentError``)."""
    wanted = set(marks)
    state = ChainState()
    result = ScanResult([], state, [])
    files = list_segments(directory)
    offset = 0  # logical: bytes in the segments scanned so far

    def mark() -> None:
        if state.records in wanted:
            result.marks[state.records] = (state.committed, state.committed_head)

    for position, (index, path) in enumerate(files):
        data = path.read_bytes()
        complete = data.rfind(b"\n") + 1
        torn = len(data) - complete
        if torn and (position != len(files) - 1 or not allow_torn):
            raise SegmentError(path, data[:complete].count(b"\n") + 1, f"incomplete record ({torn} bytes)")
        lines = data[:complete].split(b"\n")[:-1]
        start = 0
        if index > 0:
            if not lines:
                if position == len(files) - 1:  # its header was torn: an unused newest segment
                    result.segments.append(Segment(index, path, state.records, len(data)))
                    result.torn = torn
                    break
                raise SegmentError(path, 1, "empty segment")
            try:
                header, reset = _check_header(index, _decode(lines[0], 1))
            except LedgerCorruptionError as exc:
                raise SegmentError(path, exc.line_no, exc.reason) from None
            if reset:  # a snapshot install: everything before is superseded
                result.records.clear()
                result.segments.clear()
                result.marks.clear()
            elif position > 0 and state_to_json(header) != state_to_json(state):
                raise SegmentError(path, 1, "segment header does not continue the previous segment")
            if reset or position == 0:
                state = result.state = header
            start = 1
        segment = Segment(index, path, state.records, complete)
        result.segments.append(segment)
        mark()
        line_offset = offset + (len(lines[0]) + 1 if start else 0)
        for line_no, line in enumerate(lines[start:], start=start + 1):
            line_offset += len(line) + 1
            try:
                record = check_record(state, line_no, _decode(line, line_no))
            except LedgerCorruptionError as exc:
                raise SegmentError(path, exc.line_no, exc.reason) from None
            result.records.append(LedgerRecord(record.payload, record.hash, line_offset))
            mark()
        offset += complete
        result.torn = torn
    result.end = offset
    return result


def verify_directory(
    directory: Path, expected: ChainState, path: Path, anchor: Callable[[], Any] | None = None
) -> VerifyReport:
    """VERIFY: re-read every segment; the result must match the running ledger's state.
    With *anchor* (P7): returns (snapshot description, its record count, position, chain
    head) after checking the snapshot file; the kept log must pass that record count at
    exactly that position and head."""
    snapshot = None
    try:
        snapshot = anchor() if anchor is not None else None
    except Exception as exc:  # noqa: BLE001  # the snapshot file is unreadable or corrupt
        return VerifyReport(False, 0, 0, 0, "", None, f"snapshot: {exc}", path=str(path))
    try:
        scan = scan_segments(directory, [snapshot[1]] if snapshot else ())
    except LedgerCorruptionError as exc:
        where = str(getattr(exc, "path", path))
        return VerifyReport(False, 0, 0, 0, "", exc.line_no, exc.reason, path=where)
    state = scan.state
    report = VerifyReport(scan.torn == 0, state.records, state.epoch, state.seq, state.head, path=str(path))
    if scan.torn:
        report.first_invalid_line = state.records + 1
        report.error, report.torn_tail_bytes = f"incomplete trailing record ({scan.torn} bytes)", scan.torn
    if len(scan.segments) > 1 or scan.first_record:
        report.segments = [s.path.name for s in scan.segments]
    if snapshot is not None:
        report.snapshot, records, position, head = snapshot
        if scan.marks.get(records) != (position, head):
            report.ok = False
            report.error = (
                f"the log does not continue snapshot {report.snapshot.get('file')} "
                f"(record {records}: expected {position} with head {head[:12]}, found {scan.marks.get(records)})"
            )
            return report
    elif scan.first_record:
        report.ok, report.error = False, "the log starts after genesis but no snapshot anchors it"
        return report
    if report.ok and (report.records, report.head_hash) != (expected.records, expected.head):
        report.ok = False
        report.error = (
            f"file has {report.records} records ending at {report.head_hash[:12]}, but this node "
            f"committed {expected.records} records ending at {expected.head[:12]} "
            "(file truncated or rewritten while running)"
        )
    return report


def _decode(line: bytes, line_no: int) -> Any:
    try:
        return json.loads(line.decode("ascii"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise LedgerCorruptionError(line_no, f"unparsable record: {exc}") from None


def remove_superseded(directory: Path, kept: list[Segment]) -> None:
    """Delete the segment files older than the first one a scan kept: a reset header
    (an installed snapshot) superseded them, and a crash came before their deletion."""
    first = kept[0].index if kept else None
    for index, path in list_segments(directory):
        if first is not None and index < first:
            logger.info("Deleting superseded ledger segment %s", path.name)
            path.unlink(missing_ok=True)


def discard_torn_tail(result: ScanResult) -> None:
    """Move an incomplete trailing record aside and truncate the newest segment to its
    last complete record; delete the newest segment if nothing is left in it."""
    if not result.segments:
        return
    newest = result.segments[-1]
    if result.torn:
        data = newest.path.read_bytes()
        complete = len(data) - result.torn
        torn_path = newest.path.with_name(f"{newest.path.name}.torn-{int(time.time() * 1000)}")
        torn_path.write_bytes(data[complete:])
        with open(newest.path, "r+b") as handle:
            handle.truncate(complete)
            handle.flush()
            os.fsync(handle.fileno())
        newest.size = complete
        logger.warning(
            "Ledger %s: discarded interrupted trailing append (%d bytes, saved to %s)",
            newest.path,
            result.torn,
            torn_path.name,
        )
        result.torn = 0
    if newest.index > 0 and newest.size == 0:
        newest.path.unlink()
        result.segments.pop()
        sync_directory(newest.path.parent)


def retired(segment: Segment) -> Callable[[], None]:
    """Called on the loop once the writer fsynced and closed the retired *segment*'s
    file; from then on it may be deleted."""

    def closed() -> None:
        segment.open = False

    return closed


def sync_directory(directory: Path) -> None:
    """Make created, renamed or deleted directory entries durable. Windows cannot open a
    directory for fsync; NTFS journals the metadata change, so it is skipped there."""
    if sys.platform == "win32":
        return
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def delete_before(segments: list[Segment], keep_from_record: int, active: int) -> list[Segment]:
    """Delete, oldest first, every segment holding only records before *keep_from_record*
    (1-based record number), never the *active* one nor one whose retired file waits for
    its last fsync. A crash part-way leaves the newer segments, a valid suffix. Returns
    the deleted segments."""
    deleted = []
    while (
        len(segments) > 1
        and segments[0].index != active
        and not segments[0].open
        and segments[1].first_record < keep_from_record
    ):
        segment = segments.pop(0)
        try:
            segment.path.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            segments.insert(0, segment)
            raise LedgerWriteError(f"cannot delete {segment.path.name}: {exc}") from exc
        deleted.append(segment)
    if deleted:
        sync_directory(deleted[0].path.parent)
    return deleted


class DirLock:
    """Exclusive OS-level lock on <dir>/LOCK, released when the process exits."""

    def __init__(self, directory: Path) -> None:
        from miniredis.ledger import LedgerError

        self._file = open(directory / "LOCK", "a+b")  # noqa: SIM115  # handle intentionally outlives this scope (closed in release())
        try:
            if sys.platform == "win32":
                import msvcrt

                self._file.seek(0)
                msvcrt.locking(self._file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self._file.close()
            raise LedgerError(f"data directory {directory} is in use by another process") from exc

    def release(self) -> None:
        try:
            if sys.platform == "win32":
                import msvcrt

                self._file.seek(0)
                msvcrt.locking(self._file.fileno(), msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
        self._file.close()
