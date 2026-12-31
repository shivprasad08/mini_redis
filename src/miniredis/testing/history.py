"""Record a client history for the linearizability checker.

A :class:`RecordingClient` sends GET / SET / DEL over RESP to one node and writes
one JSON line per operation through a :class:`HistoryRecorder`:

``{"client_id", "op", "key", "value", "invoke_ts", "complete_ts", "result",
"output", "error", "node"}``

Times are ``time.monotonic_ns()`` on the recording host: the invocation is taken
just before the request is sent, the completion just after the reply is parsed.
``result`` is classified as:

* ``ok``      the server replied without an error.
* ``fail``    the write definitely did not happen: an error reply sent before
  the write was replicated (``not primary``, ``minority partition``, quorum
  failures, argument errors), or the connection could not be opened, so nothing
  was sent. Reads that fail are recorded as ``fail`` too (the checker drops them).
* ``unknown`` the request was sent but its outcome is not known: a timeout, a
  lost connection, or an error reply raised after replication had started
  (``write not persisted``, ``applied but not durable``, ``UNCERTAIN``, and the
  Raft log's ``write outcome unknown``: the entry may still be committed).
  ``complete_ts`` is ``null``.

The error text is kept, so the checker can count quorum failures either way
(``--quorum-error-as``). Each line is flushed as soon as the operation ends, so a
history survives a crash of the recording process.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import IO, Any

from miniredis.protocol import CommandParser, ErrorReply, encode_array, encode_bulk_string
from miniredis.testing.linearizability import FAIL, OK, UNKNOWN

HISTORY_DIR = Path("artifacts") / "histories"

# Error replies sent after the write may already have reached a replica or the store.
UNKNOWN_ERRORS = ("not durable", "not persisted", "UNCERTAIN", "outcome unknown")


def default_history_path(name: str) -> Path:
    """``artifacts/histories/<name>.jsonl`` (the directory is created)."""
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    return HISTORY_DIR / f"{name}.jsonl"


def classify_error(message: str) -> str:
    """``unknown`` for an error that may follow a partly applied write, else ``fail``."""
    return UNKNOWN if any(marker in message for marker in UNKNOWN_ERRORS) else FAIL


class HistoryRecorder:
    """Appends operations to a JSONL file and keeps them in memory."""

    def __init__(self, path: str | Path | None, clock: Callable[[], int] = time.monotonic_ns) -> None:
        self.path = Path(path) if path is not None else None
        self.clock = clock
        self.records: list[dict[str, Any]] = []
        self._fh: IO[str] | None = None
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = open(self.path, "w", encoding="utf-8")  # noqa: SIM115  # closed in close()

    def record(self, entry: dict[str, Any]) -> None:
        self.records.append(entry)
        if self._fh is not None:
            self._fh.write(json.dumps(entry, sort_keys=True) + "\n")
            self._fh.flush()

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def __enter__(self) -> HistoryRecorder:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class RecordingClient:
    """One logical client: one connection at a time, one operation at a time.

    After an unknown outcome the connection is dropped (a late reply must not be
    read as the answer to the next request) and reopened on the next operation.
    """

    def __init__(
        self,
        client_id: str,
        host: str,
        port: int,
        recorder: HistoryRecorder,
        timeout_s: float = 1.0,
        connect_timeout_s: float = 1.0,
    ) -> None:
        self.client_id = client_id
        self.host, self.port = host, port
        self.recorder = recorder
        self.timeout_s = timeout_s
        self.connect_timeout_s = connect_timeout_s
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._parser = CommandParser()

    @property
    def node(self) -> str:
        return f"{self.host}:{self.port}"

    async def get(self, key: str) -> dict[str, Any]:
        return await self._run("get", key, None, [b"GET", key.encode()])

    async def set(self, key: str, value: str) -> dict[str, Any]:
        return await self._run("set", key, value, [b"SET", key.encode(), value.encode()])

    async def delete(self, key: str) -> dict[str, Any]:
        return await self._run("del", key, None, [b"DEL", key.encode()])

    async def close(self) -> None:
        writer, self._reader, self._writer = self._writer, None, None
        self._parser = CommandParser()
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass  # already gone: closing is best effort

    async def _connect(self) -> None:
        if self._writer is None:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(self.host, self.port), self.connect_timeout_s
            )

    async def _read_reply(self) -> Any:
        assert self._reader is not None
        while True:
            reply = self._parser.try_parse_response()
            if reply is not CommandParser._INCOMPLETE:
                return reply
            chunk = await self._reader.read(65536)
            if not chunk:
                raise ConnectionResetError("connection closed by the server")
            self._parser.feed(chunk)

    async def _run(self, op: str, key: str, value: str | None, args: list[bytes]) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "client_id": self.client_id,
            "op": op,
            "key": key,
            "value": value,
            "node": self.node,
            "output": None,
            "error": "",
        }
        entry["invoke_ts"] = self.recorder.clock()
        result, reply, error = await self.exchange(args)
        if result != OK:
            return self.finish(entry, result, error)
        return self.finish_ok(entry, reply)

    async def exchange(self, args: list[bytes]) -> tuple[str, Any, str]:
        """Send one command and read its reply, recording nothing: (result, reply, error)."""
        try:
            await self._connect()
        except (OSError, TimeoutError) as exc:  # nothing was sent
            await self.close()
            return FAIL, None, f"connect: {exc!r}"
        assert self._writer is not None
        try:
            self._writer.write(encode_array([encode_bulk_string(a) for a in args]))
            await self._writer.drain()
            reply = await asyncio.wait_for(self._read_reply(), self.timeout_s)
        except (OSError, TimeoutError) as exc:
            await self.close()
            return UNKNOWN, None, f"{type(exc).__name__}: {exc}"
        if isinstance(reply, ErrorReply):
            message = str(reply)
            return classify_error(message), None, message
        return OK, reply, ""

    def finish_ok(self, entry: dict[str, Any], reply: Any) -> dict[str, Any]:
        op = entry["op"]
        if op == "get":
            entry["value"] = None if reply is None else bytes(reply).decode("utf-8", errors="replace")
        elif op == "del":
            entry["output"] = reply if isinstance(reply, int) else None
        return self.finish(entry, OK, "")

    def finish(self, entry: dict[str, Any], result: str, error: str) -> dict[str, Any]:
        entry["complete_ts"] = None if result == UNKNOWN else self.recorder.clock()
        entry["result"] = result
        entry["error"] = error
        if result != OK and entry["op"] == "get":
            entry["value"] = None
        self.recorder.record(entry)
        return entry
