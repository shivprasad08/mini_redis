"""The chaos workload: N clients doing GET / SET / DEL on a few keys, recorded.

Every client sends each operation to the node it believes is primary (a shared
tracker polls ``ROLE`` on every node), like the smart client. With ``reads="any"``
GETs go to a random node instead, to measure stale replica reads.

With ``sessions`` (P6) each client opens a session (``SESSION OPEN``) and sends every
SET and DEL as ``REQ <id> <seq> <ack> ...``; a write whose outcome is unknown is sent
again with the same seq to whichever node leads, at most ``SESSION_ATTEMPTS`` times in
all, and is recorded as one operation from its first send to its last reply. An expired
session is replaced (the write it refused was not applied).

Every SET writes a value no other operation writes (``<client>-<n>``), which the
checker relies on to bound unknown writes.
"""

from __future__ import annotations

import asyncio
import json
import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from miniredis.protocol import CommandParser, encode_array, encode_bulk_string
from miniredis.sessions import EXPIRED
from miniredis.testing.history import HistoryRecorder, RecordingClient
from miniredis.testing.linearizability import FAIL, OK, UNKNOWN

SESSION_ATTEMPTS = 4


@dataclass
class Session:
    """One chaos client's session: its id once opened, and its last seq."""

    id: bytes | None = None
    seq: int = 0


@dataclass
class Endpoint:
    node: str
    host: str
    port: int


async def request(endpoint: Endpoint, *args: str, timeout_s: float = 0.5) -> object:
    """Send one command on a fresh connection; the parsed reply, or None on any failure."""
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(endpoint.host, endpoint.port), timeout_s
        )
    except (OSError, TimeoutError):
        return None
    try:
        writer.write(encode_array([encode_bulk_string(a.encode()) for a in args]))
        await writer.drain()
        parser = CommandParser()
        while (reply := parser.try_parse_response()) is CommandParser._INCOMPLETE:
            chunk = await asyncio.wait_for(reader.read(65536), timeout_s)
            if not chunk:
                return None
            parser.feed(chunk)
        return reply
    except (OSError, TimeoutError):
        return None
    finally:
        writer.close()


async def request_json(endpoint: Endpoint, *args: str, timeout_s: float = 0.5) -> dict | None:
    reply = await request(endpoint, *args, timeout_s=timeout_s)
    try:
        return json.loads(reply) if isinstance(reply, bytes) else None
    except ValueError:
        return None


class PrimaryTracker:
    """Polls ``ROLE`` on every node; ``primary`` is the write-accepting primary with the
    highest epoch, or None while there is none."""

    def __init__(self, endpoints: list[Endpoint], interval_s: float = 0.2) -> None:
        self.endpoints = endpoints
        self.interval_s = interval_s
        self.primary: str | None = None
        self.roles: dict[str, dict | None] = {}
        self.changed = asyncio.Event()

    async def poll_once(self) -> None:
        results = await asyncio.gather(*(request_json(e, "ROLE") for e in self.endpoints))
        self.roles = {e.node: r for e, r in zip(self.endpoints, results, strict=True)}
        candidates = [
            (r.get("epoch", 0), node)
            for node, r in self.roles.items()
            if r and r.get("role") == "primary" and r.get("accepts_writes")
        ]
        primary = max(candidates)[1] if candidates else None
        if primary != self.primary:
            self.primary = primary
            self.changed.set()

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            await self.poll_once()
            try:
                await asyncio.wait_for(stop.wait(), self.interval_s)
            except TimeoutError:
                pass


class Workload:
    def __init__(
        self,
        endpoints: list[Endpoint],
        recorder: HistoryRecorder,
        tracker: PrimaryTracker,
        rng: random.Random,
        clients: int = 10,
        keys: int = 5,
        reads: str = "primary",
        op_timeout_s: float = 1.0,
        sessions: bool = False,
    ) -> None:
        self.endpoints = {e.node: e for e in endpoints}
        self.recorder = recorder
        self.tracker = tracker
        self.clients = clients
        self.keys = [f"k{i}" for i in range(keys)]
        self.reads = reads
        self.op_timeout_s = op_timeout_s
        self.sessions = sessions
        self.stats = {"sessions_opened": 0, "session_retries": 0}
        # One generator per client, derived from the run's seed (the operation mix
        # is reproducible; the interleaving is not).
        self._rngs = [random.Random(rng.random()) for _ in range(clients)]

    async def run(self, stop: asyncio.Event) -> None:
        await asyncio.gather(*(self._client(i, stop) for i in range(self.clients)))

    async def _client(self, index: int, stop: asyncio.Event) -> None:
        rng, name = self._rngs[index], f"c{index}"
        connections: dict[str, RecordingClient] = {}
        written = 0
        session = Session()

        def connection(node: str) -> RecordingClient:
            if node not in connections:
                e = self.endpoints[node]
                connections[node] = RecordingClient(
                    name, e.host, e.port, self.recorder, timeout_s=self.op_timeout_s, connect_timeout_s=0.5
                )
            return connections[node]

        try:
            while not stop.is_set():
                kind = rng.choices(["get", "set", "del"], weights=[5, 4, 1])[0]
                key = rng.choice(self.keys)
                node = self._pick_node(kind, rng)
                if node is None:
                    await asyncio.sleep(0.05)  # no primary known: nothing is invoked
                    continue
                client = connection(node)
                if kind == "set":
                    written += 1
                if kind == "get":
                    entry = await client.get(key)
                elif self.sessions:
                    value = f"{name}-{written}" if kind == "set" else None
                    entry = await self._session_write(session, client, connection, kind, key, value)
                elif kind == "set":
                    entry = await client.set(key, f"{name}-{written}")
                else:
                    entry = await client.delete(key)
                if entry["result"] != "ok":
                    await asyncio.sleep(0.05 + rng.random() * 0.05)
        finally:
            await asyncio.gather(*(c.close() for c in connections.values()))

    async def _session_write(
        self,
        session: Session,
        first: RecordingClient,
        connection: Callable[[str], RecordingClient],
        kind: str,
        key: str,
        value: str | None,
    ) -> dict[str, Any]:
        """One SET or DEL as a session request, recorded once over all its attempts."""
        entry: dict[str, Any] = {
            "client_id": first.client_id, "op": kind, "key": key, "value": value,
            "node": first.node, "output": None, "error": "",
        }  # fmt: skip
        entry["invoke_ts"] = first.recorder.clock()
        if session.id is None:
            result, reply, error = await first.exchange([b"SESSION", b"OPEN"])
            if result != OK:  # no session; this write was never sent
                return first.finish(entry, FAIL, f"SESSION OPEN: {error}")
            session.id, session.seq = bytes(reply), 0
            self.stats["sessions_opened"] += 1
        session.seq += 1
        seq = session.seq
        raw = [b"SET", key.encode(), (value or "").encode()] if kind == "set" else [b"DEL", key.encode()]
        args = [b"REQ", session.id, b"%d" % seq, b"%d" % (seq - 1), *raw]
        client, sent_unknown, error = first, False, ""
        for attempt in range(SESSION_ATTEMPTS):
            if attempt:
                self.stats["session_retries"] += 1
                await asyncio.sleep(0.1)
                leader = self.tracker.primary
                client = connection(leader) if leader else client
            result, reply, error = await client.exchange(args)
            if result == OK:
                entry["node"] = client.node
                return client.finish_ok(entry, reply)
            if EXPIRED in error:
                session.id = None  # a new session next time
                break
            sent_unknown = sent_unknown or result == UNKNOWN
            if not sent_unknown:
                break  # refused before anything was sent: not applied, as without sessions
        return first.finish(entry, UNKNOWN if sent_unknown else FAIL, error)

    def _pick_node(self, kind: str, rng: random.Random) -> str | None:
        if kind == "get" and self.reads == "any":
            return rng.choice(sorted(self.endpoints))
        return self.tracker.primary


def counts(records: list[dict]) -> dict[str, int]:
    out: dict[str, int] = {}
    for record in records:
        out[record["result"]] = out.get(record["result"], 0) + 1
    out["total"] = len(records)
    return out
