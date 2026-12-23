"""Durable Raft term and vote: ``<data-dir>/raft_state.json``.

``{"v": 1, "term": T, "voted_for": "node-b" | null}``. Written to a temporary
file, fsynced, renamed over the old one, and the directory fsynced (POSIX), so a
crash leaves either the old or the new state. ``save`` returns only once the
state is durable; the election calls it before any reply or message that
depends on the new term or vote.

Without a data directory the state lives in memory only. A restarted in-memory
node then remembers neither its term nor its vote (nor its data), so it can vote
twice in one term: in-memory mode is not safe across restarts.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

STATE_FILE = "raft_state.json"


class RaftStateStore:
    def __init__(self, directory: str | os.PathLike[str] | None) -> None:
        self._dir = Path(directory) if directory is not None else None
        self.writes = 0  # durable saves performed (tests)

    @property
    def durable(self) -> bool:
        return self._dir is not None

    def load(self) -> tuple[int, str | None]:
        if self._dir is None:
            return 0, None
        try:
            data = json.loads((self._dir / STATE_FILE).read_text(encoding="utf-8"))
        except FileNotFoundError:
            return 0, None
        if data.get("v") != 1 or not isinstance(data.get("term"), int):
            raise ValueError(f"unreadable {self._dir / STATE_FILE}: {data!r}")
        return data["term"], data.get("voted_for")

    def save(self, term: int, voted_for: str | None) -> None:
        if self._dir is None:
            return
        self._dir.mkdir(parents=True, exist_ok=True)
        tmp = self._dir / (STATE_FILE + ".tmp")
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump({"v": 1, "term": term, "voted_for": voted_for}, handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self._dir / STATE_FILE)
        if os.name == "posix":  # make the rename itself durable
            fd = os.open(self._dir, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        self.writes += 1
