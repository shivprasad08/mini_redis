"""The chaos workload: N clients doing GET / SET / DEL on a few keys, recorded.

Every client sends each operation to the node it believes is primary (a shared
tracker polls ``ROLE`` on every node), like the smart client. With ``reads="any"``
GETs go to a random node instead, to measure stale replica reads.

Every SET writes a value no other operation writes (``<client>-<n>``), which the
checker relies on to bound unknown writes.
"""

from __future__ import annotations

import asyncio
import json
import random
from dataclasses import dataclass

from miniredis.protocol import CommandParser, encode_array, encode_bulk_string
from miniredis.testing.history import HistoryRecorder, RecordingClient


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
    ) -> None:
        self.endpoints = {e.node: e for e in endpoints}
        self.recorder = recorder
        self.tracker = tracker
        self.clients = clients
        self.keys = [f"k{i}" for i in range(keys)]
        self.reads = reads
        self.op_timeout_s = op_timeout_s
        # One generator per client, derived from the run's seed (the operation mix
        # is reproducible; the interleaving is not).
        self._rngs = [random.Random(rng.random()) for _ in range(clients)]

    async def run(self, stop: asyncio.Event) -> None:
        await asyncio.gather(*(self._client(i, stop) for i in range(self.clients)))

    async def _client(self, index: int, stop: asyncio.Event) -> None:
        rng, name = self._rngs[index], f"c{index}"
        connections: dict[str, RecordingClient] = {}
        written = 0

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
                if kind == "get":
                    entry = await client.get(key)
                elif kind == "set":
                    written += 1
                    entry = await client.set(key, f"{name}-{written}")
                else:
                    entry = await client.delete(key)
                if entry["result"] != "ok":
                    await asyncio.sleep(0.05 + rng.random() * 0.05)
        finally:
            await asyncio.gather(*(c.close() for c in connections.values()))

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
