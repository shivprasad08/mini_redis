"""Snapshot files on disk (P7): written off the event loop, kept two deep, pinned while sent.

``<data-dir>/snapshots/snap-<term>-<seq>.snap`` (``state_snapshot_codec`` layout). A
snapshot is written by a worker thread:

1. the content, its checksum and this node's trailer go to ``.<name>.tmp``;
2. fsync the temp file;
3. rename it to its name (atomic);
4. fsync the directory (skipped on Windows, see ``ledger_segments.sync_directory``);
5. read it back in pieces and check both checksums: only then is it *confirmed*
   (in pieces: copying a whole large file holds the GIL, which stalls the loop).

A crash before step 3 leaves a temp file (removed at the next start) and the previous
snapshots untouched; after it, the file is complete. The caller cuts the log only
once ``write`` returned (confirmed), and only up to the *previous* snapshot, so a
corrupt newest snapshot can still be replaced by the previous one plus the log.

Kept: the two newest snapshots. A snapshot being streamed to a follower
(InstallSnapshot) is pinned and deleted only once its last stream ends.

A node without a data directory keeps its snapshots' content in memory instead
(``directory=None``): it never restarts from them, but its leader side sends them.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import struct
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from miniredis.ledger_segments import sync_directory
from miniredis.state_snapshot import SnapshotState
from miniredis.state_snapshot_codec import (
    CHUNK,
    DIGEST,
    encode,
    local_trailer,
    parse_trailer,
    read_meta,
    split,
)

logger = logging.getLogger(__name__)

SNAPSHOT_DIR = "snapshots"
KEEP = 2
_NAME = re.compile(r"^snap-(\d{20})-(\d{20})\.snap$")
Position = tuple[int, int]


def file_name(position: Position) -> str:
    return f"snap-{position[0]:020d}-{position[1]:020d}.snap"


@dataclass
class SnapshotInfo:
    position: Position
    path: Path | None  # None: held in memory
    size: int
    local: dict[str, Any] = field(default_factory=dict)  # this node's trailer (ledger anchor)
    content: bytes | None = None  # memory-only snapshots


class SnapshotFiles:
    def __init__(self, directory: str | os.PathLike[str] | None) -> None:
        self.directory = Path(directory) / SNAPSHOT_DIR if directory is not None else None
        self.fault: Callable[[str], None] | None = None  # tests: raise at a named step (a crash)
        self.piece_hook: Callable[[], None] | None = None  # tests: runs on the thread before each piece
        self._pins: dict[Position, int] = {}
        self._doomed: set[Position] = set()  # pruned while pinned: deleted when unpinned
        self._memory: dict[Position, SnapshotInfo] = {}
        self._executor: ThreadPoolExecutor | None = None

    # ── listing ──────────────────────────────────────────────────────

    def positions(self) -> list[Position]:
        """Snapshots present, newest first."""
        if self.directory is None:
            return sorted(self._memory, reverse=True)
        found = []
        for path in self.directory.iterdir() if self.directory.exists() else ():
            if match := _NAME.match(path.name):
                found.append((int(match.group(1)), int(match.group(2))))
        return sorted(found, reverse=True)

    def path(self, position: Position) -> Path:
        assert self.directory is not None
        return self.directory / file_name(position)

    def read(self, position: Position) -> tuple[bytes, dict[str, Any] | None]:
        """(content with its checksum, local trailer); raises SnapshotFormatError."""
        if self.directory is None:
            info = self._memory[position]
            assert info.content is not None
            return info.content, info.local
        return split(self.path(position).read_bytes())

    def remove_temporary(self) -> None:
        """At start: temp files of writes a crash interrupted."""
        if self.directory is not None and self.directory.exists():
            for path in self.directory.glob(".*.tmp"):
                path.unlink(missing_ok=True)

    def quarantine(self, position: Position, reason: str) -> None:
        """Move a snapshot that cannot be used aside (kept for investigation)."""
        if self.directory is None:
            self._memory.pop(position, None)
            return
        path = self.path(position)
        target = path.with_name(path.name + ".bad")
        logger.error("Snapshot %s is unusable (%s); moved to %s", path.name, reason, target.name)
        os.replace(path, target)

    # ── writing ──────────────────────────────────────────────────────

    async def write(self, snap: SnapshotState, local: dict[str, Any]) -> SnapshotInfo:
        """Serialize *snap* on a worker thread, make it durable and confirm it."""
        if self.directory is None:
            data = b"".join(encode(snap))
            content = data + hashlib.sha256(data).digest()
            info = SnapshotInfo(snap.position, None, len(content), dict(local), content)
            self._memory[snap.position] = info
            return info
        if self._executor is None:
            self._executor = ThreadPoolExecutor(1, thread_name_prefix="snapshot-writer")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, self._write_sync, snap, local)

    def _step(self, name: str) -> None:
        if self.fault is not None:
            self.fault(name)

    def _write_sync(self, snap: SnapshotState, local: dict[str, Any]) -> SnapshotInfo:
        assert self.directory is not None
        self.directory.mkdir(parents=True, exist_ok=True)
        final = self.path(snap.position)
        tmp = self.directory / f".{final.name}.tmp"
        digest = hashlib.sha256()
        length = DIGEST
        with open(tmp, "wb") as handle:
            for piece in encode(snap):
                if self.piece_hook is not None:
                    self.piece_hook()
                digest.update(piece)
                handle.write(piece)
                length += len(piece)
                self._step("writing")
            handle.write(digest.digest())
            handle.write(local_trailer(local))
            handle.flush()
            os.fsync(handle.fileno())
        self._step("written")
        os.replace(tmp, final)
        self._step("renamed")
        sync_directory(self.directory)
        self._step("durable")
        return self._confirm(snap.position, local, length)

    def _confirm(self, position: Position, local: dict[str, Any], length: int) -> SnapshotInfo:
        """Read the file back in pieces: the content (*length* bytes, checksum included)
        must hash to its checksum, and the trailer and position be what was written."""
        path = self.path(position)
        digest = hashlib.sha256()
        with open(path, "rb") as handle:
            first = handle.read(min(CHUNK, length - DIGEST))
            digest.update(first)
            remaining = length - DIGEST - len(first)
            while remaining > 0 and (piece := handle.read(min(CHUNK, remaining))):
                digest.update(piece)
                remaining -= len(piece)
            stored = handle.read(DIGEST)
            trailer = parse_trailer(handle.read())
        try:
            meta_position = read_meta(first)["position"]
        except (ValueError, struct.error):
            meta_position = None
        if remaining or stored != digest.digest() or trailer != local or meta_position != list(position):
            raise OSError(f"snapshot {file_name(position)} did not read back as written")
        return SnapshotInfo(position, path, path.stat().st_size, dict(local))

    async def write_received(self, position: Position, content: bytes, local: dict[str, Any]) -> SnapshotInfo:
        """InstallSnapshot (M2): a leader's content, checked, made durable with this
        node's trailer."""
        if self.directory is None:
            split(content)  # raises SnapshotFormatError
            info = SnapshotInfo(position, None, len(content), dict(local), content)
            self._memory[position] = info
            return info
        if self._executor is None:
            self._executor = ThreadPoolExecutor(1, thread_name_prefix="snapshot-writer")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, self._write_received_sync, position, content, local)

    def _write_received_sync(self, position: Position, content: bytes, local: dict[str, Any]) -> SnapshotInfo:
        assert self.directory is not None
        split(content)  # the content's own checksum, before anything is written
        self.directory.mkdir(parents=True, exist_ok=True)
        final = self.path(position)
        tmp = self.directory / f".{final.name}.tmp"
        with open(tmp, "wb") as handle:
            handle.write(content)
            handle.write(local_trailer(local))
            handle.flush()
            os.fsync(handle.fileno())
        self._step("written")
        os.replace(tmp, final)
        sync_directory(self.directory)
        self._step("durable")
        return self._confirm(position, local, len(content))

    # ── keeping, pinning, deleting ───────────────────────────────────

    def prune(self, keep: int = KEEP) -> list[Position]:
        """Delete all but the *keep* newest snapshots; a pinned one is deleted when its
        last stream ends. Returns the positions deleted now."""
        deleted = []
        for position in self.positions()[keep:]:
            if self._pins.get(position):
                self._doomed.add(position)
                continue
            self._delete(position)
            deleted.append(position)
        return deleted

    def drop_older_than(self, position: Position) -> None:
        """An installed snapshot replaces the log: older snapshots no longer anchor it."""
        for older in self.positions():
            if older < position:
                if self._pins.get(older):
                    self._doomed.add(older)
                else:
                    self._delete(older)

    def _delete(self, position: Position) -> None:
        self._doomed.discard(position)
        if self.directory is None:
            self._memory.pop(position, None)
            return
        self.path(position).unlink(missing_ok=True)

    def pin(self, position: Position) -> None:
        self._pins[position] = self._pins.get(position, 0) + 1

    def unpin(self, position: Position) -> None:
        count = self._pins.get(position, 0) - 1
        if count > 0:
            self._pins[position] = count
            return
        self._pins.pop(position, None)
        if position in self._doomed:
            self._delete(position)

    def pinned(self, position: Position) -> bool:
        return bool(self._pins.get(position))

    async def close(self) -> None:
        if self._executor is not None:
            executor, self._executor = self._executor, None
            await asyncio.get_running_loop().run_in_executor(None, executor.shutdown, True)
