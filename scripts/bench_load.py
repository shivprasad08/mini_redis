"""Load generator worker for the P9 throughput benchmark (run by bench_throughput.py).

    python scripts/bench_load.py <spec.json> <result.json>

Open loop (``mode: open``): request *i* is scheduled at ``start + i / rate`` whatever
the replies do; its latency is measured from that scheduled time, so time spent queued
behind slow replies counts (no coordinated omission). Each request takes an idle
connection from a pool (the server answers a connection's commands one at a time),
opening a new one up to ``max_connections``; past ``max_inflight`` outstanding
requests the generator sheds new ones and counts them. Windows' 15.6 ms timer tick is
raised to 1 ms (``timeBeginPeriod``, this process only), and whatever is due at each
wake-up is sent at once with its own scheduled time.

Closed loop (``mode: closed``): ``clients`` connections each send back to back; the
latency is the service time, as a closed-loop benchmark reports it.

Workload: ``read_fraction`` of GETs (to ``read_ports`` in turn), the rest SETs of
``value_size`` bytes (to ``write_port``), keys uniform over ``keyspace``. With
``sessions`` each connection opens a client session and wraps its SETs in ``REQ``.

The result holds one record per request scheduled after the warm-up:
``[scheduled, done, latency, service, is_write, ok]`` (seconds from the measured
window's start), the errors by reply, the shed count, the generator's own lag
(scheduled time to the moment it started the request) and its CPU time.
"""

from __future__ import annotations

import asyncio
import collections
import json
import os
import random
import sys
import time
from typing import Any

REPLY_TIMEOUT_S = 10.0


def _timer_resolution_1ms() -> None:
    if sys.platform == "win32":
        import ctypes

        ctypes.WinDLL("winmm").timeBeginPeriod(1)


def encode(*parts: bytes) -> bytes:
    out = [b"*%d\r\n" % len(parts)]
    for part in parts:
        out.append(b"$%d\r\n%s\r\n" % (len(part), part))
    return b"".join(out)


async def read_reply(reader: asyncio.StreamReader) -> bytes | list[Any] | None:
    """One RESP reply: simple strings and errors keep their prefix, bulk strings come
    back bare (None for nil), integers as b':n'."""
    line = await reader.readline()
    if not line:
        raise ConnectionError("connection closed")
    kind, body = line[:1], line[1:-2]
    if kind in (b"+", b"-", b":"):
        return line[:-2]
    if kind == b"$":
        size = int(body)
        if size < 0:
            return None
        data = await reader.readexactly(size + 2)
        return data[:-2]
    if kind == b"*":
        return [await read_reply(reader) for _ in range(int(body))]
    raise ConnectionError(f"unexpected reply {line!r}")


class Conn:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader, self.writer = reader, writer
        self.session: bytes | None = None
        self.seq = 0

    async def call(self, command: bytes) -> bytes | list[Any] | None:
        self.writer.write(command)
        await self.writer.drain()
        return await asyncio.wait_for(read_reply(self.reader), REPLY_TIMEOUT_S)

    def close(self) -> None:
        self.writer.close()


class Pool:
    """Idle connections to one port; grows on demand up to *cap*."""

    def __init__(self, port: int, cap: int, sessions: bool) -> None:
        self.port, self.cap, self.sessions = port, cap, sessions
        self.idle: collections.deque[Conn] = collections.deque()
        self.total = 0
        self.waiters: collections.deque[asyncio.Future[Conn | None]] = collections.deque()

    async def _open(self) -> Conn:
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        conn = Conn(reader, writer)
        if self.sessions:
            reply = await conn.call(encode(b"SESSION", b"OPEN"))
            if not isinstance(reply, bytes) or reply.startswith(b"-"):
                raise ConnectionError(f"SESSION OPEN failed: {reply!r}")
            conn.session = reply
        return conn

    async def get(self) -> Conn:
        while True:
            if self.idle:
                return self.idle.popleft()
            if self.total < self.cap:
                self.total += 1
                try:
                    return await self._open()
                except BaseException:
                    self.total -= 1
                    self._wake(None)
                    raise
            waiter: asyncio.Future[Conn | None] = asyncio.get_running_loop().create_future()
            self.waiters.append(waiter)
            conn = await waiter
            if conn is not None:
                return conn  # handed over by put(); None: a slot freed, try again

    def _wake(self, conn: Conn | None) -> bool:
        while self.waiters:
            waiter = self.waiters.popleft()
            if not waiter.done():
                waiter.set_result(conn)
                return True
        return False

    def put(self, conn: Conn) -> None:
        if not self._wake(conn):
            self.idle.append(conn)

    def discard(self, conn: Conn) -> None:
        conn.close()
        self.total -= 1
        self._wake(None)  # a waiter may open a new connection in its place

    async def prefill(self, count: int) -> None:
        opened = await asyncio.gather(*(self._open() for _ in range(count)))
        self.total += len(opened)
        self.idle.extend(opened)

    def close(self) -> None:
        for conn in self.idle:
            conn.close()


class Worker:
    def __init__(self, spec: dict[str, Any]) -> None:
        self.spec = spec
        self.rng = random.Random(spec["seed"])
        self.value = (b"v" * spec["value_size"])[: spec["value_size"]]
        self.records: list[list[float]] = []
        self.errors: collections.Counter[str] = collections.Counter()
        self.shed = 0
        self.gen_lag: list[float] = []
        self.inflight = 0
        cap = spec["max_connections"]
        self.write_pool = Pool(spec["write_port"], cap, spec["sessions"])
        self.read_pools = [Pool(p, cap, False) for p in spec["read_ports"]]
        self.next_read = 0
        self.t0 = 0.0  # perf_counter of the measured window's start

    def _command(self, is_write: bool, conn: Conn) -> bytes:
        key = b"key:%d" % self.rng.randrange(self.spec["keyspace"])
        if not is_write:
            return encode(b"GET", key)
        if conn.session is None:
            return encode(b"SET", key, self.value)
        conn.seq += 1
        return encode(b"REQ", conn.session, b"%d" % conn.seq, b"%d" % (conn.seq - 1), b"SET", key, self.value)

    async def one(self, scheduled: float, is_write: bool) -> None:
        started = time.perf_counter()
        self.gen_lag.append(started - scheduled)
        if is_write:
            pool = self.write_pool
        else:
            pool = self.read_pools[self.next_read % len(self.read_pools)]
            self.next_read += 1
        ok = False
        sent = started
        try:
            conn = await pool.get()
            sent = time.perf_counter()
            try:
                reply = await conn.call(self._command(is_write, conn))
            except BaseException:
                pool.discard(conn)
                raise
            pool.put(conn)
            if isinstance(reply, bytes) and reply.startswith(b"-"):
                self.errors[reply[:60].decode(errors="replace")] += 1
            else:
                ok = True
        except TimeoutError:
            self.errors["timeout"] += 1
        except (ConnectionError, OSError, asyncio.IncompleteReadError) as exc:
            self.errors[f"connection: {type(exc).__name__}"] += 1
        finally:
            self.inflight -= 1
        done = time.perf_counter()
        # Every request, warm-up included: a warm-up request completing inside the
        # window counts toward achieved throughput (bench_stats.summarize_requests).
        self.records.append(
            [scheduled - self.t0, done - self.t0, done - scheduled, done - sent, float(is_write), float(ok)]
        )

    async def open_loop(self) -> None:
        spec = self.spec
        rate = spec["rate"]
        interval = 1.0 / rate
        start = time.perf_counter() + (spec["start_at"] - time.time()) + spec["phase"] * interval
        self.t0 = start + spec["warmup_s"]
        total = int(rate * (spec["warmup_s"] + spec["duration_s"]))
        pending: dict[asyncio.Task[None], tuple[float, bool]] = {}
        i = 0
        while i < total:
            now = time.perf_counter()
            due = start + i * interval
            if due > now:
                await asyncio.sleep(min(due - now, 0.001))
                continue
            while i < total and start + i * interval <= now:
                scheduled = start + i * interval
                i += 1
                is_write = self.rng.random() >= spec["read_fraction"]
                if self.inflight >= spec["max_inflight"]:
                    if scheduled >= self.t0:
                        self.shed += 1
                    continue
                self.inflight += 1
                task = asyncio.create_task(self.one(scheduled, is_write))
                pending[task] = (scheduled, is_write)
                task.add_done_callback(lambda t: pending.pop(t, None))
        if pending:
            await asyncio.wait(list(pending), timeout=REPLY_TIMEOUT_S + 5)
        now = time.perf_counter()
        for task, (scheduled, is_write) in list(pending.items()):
            task.cancel()  # still waiting for a connection: recorded as unfinished, elapsed time as a lower bound
            self.errors["unfinished at the end of the step"] += 1
            self.records.append(
                [scheduled - self.t0, now - self.t0, now - scheduled, 0.0, float(is_write), 0.0]
            )

    async def closed_loop(self) -> None:
        spec = self.spec
        start = time.perf_counter() + (spec["start_at"] - time.time())
        self.t0 = start + spec["warmup_s"]
        end = self.t0 + spec["duration_s"]
        await asyncio.sleep(max(0.0, start - time.perf_counter()))

        async def client() -> None:
            while time.perf_counter() < end:
                self.inflight += 1
                await self.one(time.perf_counter(), self.rng.random() >= spec["read_fraction"])

        await asyncio.gather(*(client() for _ in range(spec["clients"])))

    async def run(self) -> dict[str, Any]:
        spec = self.spec
        prefill = spec.get("prefill_connections", 0)
        if prefill:
            await self.write_pool.prefill(prefill if spec["read_fraction"] < 1 else 0)
            for pool in self.read_pools:
                if spec["read_fraction"] > 0:
                    await pool.prefill(max(1, prefill // len(self.read_pools)))
        cpu_before = os.times()
        if spec["mode"] == "open":
            await self.open_loop()
        else:
            await self.closed_loop()
        cpu_after = os.times()
        self.write_pool.close()
        for pool in self.read_pools:
            pool.close()
        lag = sorted(self.gen_lag)
        return {
            "records": self.records,
            "errors": dict(self.errors),
            "shed": self.shed,
            "connections": self.write_pool.total + sum(p.total for p in self.read_pools),
            "gen_lag_ms_p99": round(lag[int(0.99 * (len(lag) - 1))] * 1000, 3) if lag else None,
            "gen_lag_ms_max": round(lag[-1] * 1000, 3) if lag else None,
            "cpu_s": (cpu_after.user + cpu_after.system) - (cpu_before.user + cpu_before.system),
        }


def main() -> None:
    spec_path, result_path = sys.argv[1], sys.argv[2]
    with open(spec_path, encoding="utf-8") as f:
        spec = json.load(f)
    _timer_resolution_1ms()  # the default (proactor) loop: no 512-socket select() limit
    result = asyncio.run(Worker(spec).run())
    with open(result_path, "w", encoding="utf-8") as f:
        json.dump(result, f, separators=(",", ":"))


if __name__ == "__main__":
    main()
