"""Event-loop lag when fsync threads wake one asyncio loop (standalone; no miniredis import).

Models the ledger after PR #25: each of ``--ledgers`` files is written and flushed on the
event loop, then fsynced on its own single-thread executor; the loop is woken when the
fsync returns. ``--writers`` coroutines each append one record to ``--fanout`` ledgers per
operation and wait until all are durable (a quorum write touching several nodes), while
``--echo`` loopback TCP clients exchange small request/reply messages on the same loop
(client and peer traffic). A 5 ms monitor measures how late the loop wakes.

``--wakeup`` selects how a finished fsync reaches the loop:

* ``future``   ``loop.run_in_executor`` (one ``call_soon_threadsafe`` per fsync), as in PR #25;
* ``coalesce`` the thread records the durable offset and calls ``call_soon_threadsafe``
  only if no wake-up is already pending (one wake-up per batch);
* ``inline``   fsync on the event loop (before PR #25).

    python scripts/wakeup_stall.py --loop proactor --wakeup future --seconds 30
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


class Ledger:
    def __init__(self, path: Path, wakeup: str, loop: asyncio.AbstractEventLoop) -> None:
        self.file = open(path, "ab")  # noqa: SIM115
        self.wakeup, self.loop = wakeup, loop
        self.written = self.durable = 0
        self.waiters: list[tuple[int, asyncio.Future[None]]] = []
        self.dirty = asyncio.Event()
        self.pool = ThreadPoolExecutor(1)
        self.lock = threading.Lock()
        self.wake_pending = False
        self.thread_durable = 0
        self.wakeups = 0
        self.task = loop.create_task(self.run()) if wakeup != "inline" else None

    def append(self, line: bytes) -> int:
        self.file.write(line)
        self.file.flush()
        self.written += len(line)
        if self.wakeup == "inline":
            os.fsync(self.file.fileno())
            self.durable = self.written
        else:
            self.dirty.set()
        return self.written

    async def wait(self, end: int) -> None:
        if end <= self.durable:
            return
        fut = self.loop.create_future()
        self.waiters.append((end, fut))
        await fut

    def release(self) -> None:
        keep = []
        for end, fut in self.waiters:
            if end <= self.durable:
                if not fut.done():
                    fut.set_result(None)
            else:
                keep.append((end, fut))
        self.waiters = keep

    async def run(self) -> None:
        while True:
            await self.dirty.wait()
            self.dirty.clear()
            target = self.written
            if target <= self.durable:
                continue
            if self.wakeup == "future":
                await self.loop.run_in_executor(self.pool, os.fsync, self.file.fileno())
                self.wakeups += 1
                self.durable = max(self.durable, target)
                self.release()
            else:  # coalesce: the thread wakes the loop only if no wake-up is pending
                done = asyncio.Event()
                self.pool.submit(self._sync_and_wake, target, done)
                await done.wait()

    def _sync_and_wake(self, target: int, done: asyncio.Event) -> None:
        os.fsync(self.file.fileno())
        with self.lock:
            self.thread_durable = max(self.thread_durable, target)
            if self.wake_pending:
                return
            self.wake_pending = True
        self.loop.call_soon_threadsafe(self._on_wake, done)

    def _on_wake(self, done: asyncio.Event) -> None:
        with self.lock:
            self.wake_pending = False
            self.durable = max(self.durable, self.thread_durable)
        self.wakeups += 1
        self.release()
        done.set()


async def echo_server(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(256):
            writer.write(data)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        writer.close()


async def run(args: argparse.Namespace) -> dict:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    lags: list[float] = []
    ops = [0]
    with tempfile.TemporaryDirectory(prefix="wakeup-stall-") as tmp:
        ledgers = [Ledger(Path(tmp) / f"l{i}.jsonl", args.wakeup, loop) for i in range(args.ledgers)]
        server = await asyncio.start_server(echo_server, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        async def monitor() -> None:
            while not stop.is_set():
                start = time.perf_counter()
                await asyncio.sleep(0.005)
                lags.append(max(0.0, (time.perf_counter() - start - 0.005) * 1000))

        async def writer(i: int) -> None:
            n = 0
            while not stop.is_set():
                chosen = [ledgers[(i + k) % len(ledgers)] for k in range(args.fanout)]
                line = b'{"seq":%d,"w":%d,"pad":"%s"}\n' % (n, i, b"x" * 120)
                ends = [(lg, lg.append(line)) for lg in chosen]
                await asyncio.gather(*(lg.wait(end) for lg, end in ends))
                ops[0] += 1
                n += 1

        async def echo_client() -> None:
            reader, w = await asyncio.open_connection("127.0.0.1", port)
            while not stop.is_set():
                w.write(b"*1\r\n$4\r\nPING\r\n")
                await w.drain()
                await reader.read(256)
            w.close()

        def spin() -> None:  # pure-Python CPU work competing for the GIL
            x = 0
            while not stop_flag.is_set():
                for i in range(1000):
                    x += i

        stop_flag = threading.Event()
        spinners = [threading.Thread(target=spin, daemon=True) for _ in range(args.spin)]
        for t in spinners:
            t.start()
        tasks = [asyncio.create_task(monitor())]
        tasks += [asyncio.create_task(writer(i)) for i in range(args.writers)]
        tasks += [asyncio.create_task(echo_client()) for _ in range(args.echo)]
        started = time.perf_counter()
        await asyncio.sleep(args.seconds)
        stop.set()
        stop_flag.set()
        await asyncio.wait(tasks, timeout=10)
        elapsed = time.perf_counter() - started
        server.close()
        for lg in ledgers:
            if lg.task:
                lg.task.cancel()
            lg.pool.shutdown(wait=True)
            lg.file.close()
    s = sorted(lags)
    return {
        "python": sys.version.split()[0],
        "loop": type(loop).__name__,
        "wakeup": args.wakeup,
        "ledgers": args.ledgers,
        "writers": args.writers,
        "fanout": args.fanout,
        "echo": args.echo,
        "spin": args.spin,
        "ops_per_s": round(ops[0] / elapsed, 1),
        "lag_p50_ms": round(s[len(s) // 2], 2),
        "lag_p99_ms": round(s[int(len(s) * 0.99)], 2),
        "lag_max_ms": round(s[-1], 1),
        "stalls_over_100ms": sum(1 for x in s if x > 100),
        "stalls_over_500ms": sum(1 for x in s if x > 500),
        "mean_lag_ms": round(statistics.fmean(s), 3),
        "wakeups": sum(lg.wakeups for lg in ledgers),
    }


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--loop", choices=("proactor", "selector"), default="proactor")
    p.add_argument("--wakeup", choices=("future", "coalesce", "inline"), default="future")
    p.add_argument("--ledgers", type=int, default=3)
    p.add_argument("--writers", type=int, default=8)
    p.add_argument("--fanout", type=int, default=3)
    p.add_argument("--echo", type=int, default=4)
    p.add_argument("--spin", type=int, default=0, help="CPU-bound Python threads")
    p.add_argument("--seconds", type=float, default=20)
    args = p.parse_args()
    if sys.platform == "win32":
        policy = (
            asyncio.WindowsProactorEventLoopPolicy()
            if args.loop == "proactor"
            else asyncio.WindowsSelectorEventLoopPolicy()
        )
        asyncio.set_event_loop_policy(policy)
    result = asyncio.run(run(args))
    result["platform"] = platform.platform()
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
