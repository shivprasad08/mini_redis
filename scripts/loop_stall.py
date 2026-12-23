"""Event-loop stalls and Raft step-downs of an in-process three-node cluster under write load.

All three nodes share one event loop, as in the test suite, each with a data directory
(``--fsync always`` by default, quorum writes). A monitor coroutine asks to wake every 5 ms
and records how late it woke (the event-loop lag). Every ``os.fsync`` is timed and
attributed to its caller (ledger, Raft state, membership) and to the thread it ran on.
Leader step-downs and elections are counted from the Raft log messages. *clients*
coroutines write ``SET`` back to back to the leader, following it when it changes.

``--slow-fsync-ms`` adds that long to every ledger fsync (a slower disk, as on CI runners).
Afterwards it times ``--raft-state-saves`` saves of the Raft term/vote file in a temporary
directory: the cost each election pays on the event loop.

    python scripts/loop_stall.py                      # 30 s, 8 clients
    python scripts/loop_stall.py --seconds 60 --clients 16 --fsync batch

Prints a summary and writes ``artifacts/stall/stall-<time>.json``. Dev-only: it imports
the test cluster from ``tests/``, so run it from the repository root with
``PYTHONPATH="src;."`` (``src:.`` on POSIX).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import platform
import statistics
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for entry in (str(ROOT / "src"), str(ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from miniredis.election.raft_state import RaftStateStore  # noqa: E402
from miniredis.protocol import CommandParser, encode_array, encode_bulk_string  # noqa: E402
from tests.test_leader_recovery import NODE_IDS, steer_election  # noqa: E402
from tests.test_persistence import PersistentCluster  # noqa: E402

TICK_S = 0.005
THRESHOLDS_MS = (50, 150, 500)  # 150 ms = the heartbeat interval H, 500 ms = the lease margin


class FsyncTimer:
    """Wraps ``os.fsync``: duration, calling module and thread of every call."""

    def __init__(self, ledger_delay_ms: float = 0.0) -> None:
        self.calls: list[tuple[str, bool, float]] = []
        self.ledger_delay_s = ledger_delay_ms / 1000
        self._real = os.fsync
        self._main = threading.main_thread()

    def __enter__(self) -> FsyncTimer:
        def timed(fd: int) -> None:
            caller = Path(sys._getframe(1).f_code.co_filename).stem
            if caller in ("threading", "thread", "ledger_fsync"):
                caller = "ledger"  # the ledger's fsync thread (or run_in_executor in older code)
            start = time.perf_counter()
            try:
                if caller == "ledger" and self.ledger_delay_s:
                    time.sleep(self.ledger_delay_s)  # --slow-fsync-ms: a slower disk
                self._real(fd)
            finally:
                on_loop = threading.current_thread() is self._main
                self.calls.append((caller, on_loop, (time.perf_counter() - start) * 1000))

        os.fsync = timed
        return self

    def __exit__(self, *exc: object) -> None:
        os.fsync = self._real

    def summary(self) -> dict[str, dict[str, float]]:
        out: dict[str, dict[str, float]] = {}
        for caller in sorted({c for c, _, _ in self.calls}):
            for on_loop in (True, False):
                ms = sorted(d for c, o, d in self.calls if c == caller and o == on_loop)
                if ms:
                    out[f"{caller} ({'event loop' if on_loop else 'thread'})"] = stats(ms) | {
                        "total_ms": round(sum(ms), 1)
                    }
        return out


class RaftEvents(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.INFO)
        self.step_downs: list[str] = []
        self.elected = 0

    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        if "stepping down as leader" in message:
            self.step_downs.append(message)
        elif "elected leader for term" in message:
            self.elected += 1


def stats(values: list[float]) -> dict[str, float]:
    ordered = sorted(values)

    def pct(p: float) -> float:
        return round(ordered[min(len(ordered) - 1, int(p * len(ordered)))], 2)

    return {
        "n": len(ordered),
        "p50": pct(0.50),
        "p99": pct(0.99),
        "p999": pct(0.999),
        "max": round(ordered[-1], 2),
        "mean": round(statistics.fmean(ordered), 3),
    }


async def monitor_lag(stop: asyncio.Event, lags: list[float]) -> None:
    while not stop.is_set():  # perf_counter: Windows' monotonic clock ticks every ~15.6 ms
        start = time.perf_counter()
        await asyncio.sleep(TICK_S)
        lags.append(max(0.0, (time.perf_counter() - start - TICK_S) * 1000))


async def writer(cluster: PersistentCluster, index: int, stop: asyncio.Event, out: dict) -> None:
    parser, conn, port = CommandParser(), None, None
    n = 0
    while not stop.is_set():
        leaders = cluster.primaries()
        if len(leaders) != 1:
            await asyncio.sleep(0.01)
            continue
        if conn is None or port != cluster.tcp[leaders[0]]:
            if conn is not None:
                conn[1].close()
            port = cluster.tcp[leaders[0]]
            conn, parser = await asyncio.open_connection("127.0.0.1", port), CommandParser()
        reader, w = conn
        start = time.perf_counter()
        w.write(encode_array([encode_bulk_string(b"SET"), encode_bulk_string(f"k{index}".encode()),
                              encode_bulk_string(str(n).encode())]))  # fmt: skip
        try:
            await w.drain()
            while (reply := parser.try_parse_response()) is CommandParser._INCOMPLETE:
                chunk = await asyncio.wait_for(reader.read(65536), 10)
                if not chunk:
                    raise ConnectionError("closed")
                parser.feed(chunk)
        except (OSError, TimeoutError, ConnectionError):
            out["errors"] += 1
            conn = None
            continue
        n += 1
        if reply == "OK" or reply == b"OK":
            out["ok"] += 1
            out["latency_ms"].append((time.perf_counter() - start) * 1000)
        else:
            out["refused"][str(reply)[:60]] = out["refused"].get(str(reply)[:60], 0) + 1
            await asyncio.sleep(0.005)
    if conn is not None:
        conn[1].close()


def time_raft_state_saves(count: int) -> dict[str, float]:
    with tempfile.TemporaryDirectory(prefix="raft-state-") as tmp:
        store = RaftStateStore(tmp)
        ms = []
        for term in range(1, count + 1):
            start = time.perf_counter()
            store.save(term, "node-a")
            ms.append((time.perf_counter() - start) * 1000)
    return stats(ms)


async def run(args: argparse.Namespace) -> dict:
    events = RaftEvents()
    raft_log = logging.getLogger("miniredis.election.raft")
    raft_log.addHandler(events)
    raft_log.setLevel(logging.INFO)
    raft_log.propagate = False
    with tempfile.TemporaryDirectory(prefix="loop-stall-") as tmp, FsyncTimer(args.slow_fsync_ms) as fsyncs:
        cluster = PersistentCluster(Path(tmp), fsync_policy=args.fsync, write_mode=args.write_mode)
        await cluster.start(*NODE_IDS)
        try:
            await steer_election(cluster, "node-a", timeout=20)
            term_before = max(n.election.election_epoch for n in cluster.nodes.values())
            fsyncs.calls.clear()
            events.step_downs.clear()
            events.elected = 0
            stop, lags = asyncio.Event(), []
            out = {"ok": 0, "errors": 0, "refused": {}, "latency_ms": []}
            tasks = [asyncio.create_task(monitor_lag(stop, lags))]
            tasks += [asyncio.create_task(writer(cluster, i, stop, out)) for i in range(args.clients)]
            started = time.perf_counter()
            await asyncio.sleep(args.seconds)
            stop.set()
            await asyncio.gather(*tasks)
            elapsed = time.perf_counter() - started
            term_after = max(n.election.election_epoch for n in cluster.nodes.values())
        finally:
            await cluster.close()
    return {
        "seconds": round(elapsed, 2),
        "loop_lag_ms": stats(lags),
        "stalls_over_ms": {str(t): sum(1 for x in lags if x > t) for t in THRESHOLDS_MS},
        "fsync_ms": fsyncs.summary(),
        "step_downs": len(events.step_downs),
        "step_down_reasons": sorted({m.split(": ", 1)[-1] for m in events.step_downs}),
        "elections_won": events.elected,
        "term_increase": term_after - term_before,
        "writes_ok": out["ok"],
        "writes_per_s": round(out["ok"] / elapsed, 1),
        "write_latency_ms": stats(out["latency_ms"]) if out["latency_ms"] else {},
        "write_errors": out["errors"],
        "write_refusals": out["refused"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--seconds", type=float, default=30.0)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--fsync", choices=("always", "batch", "interval"), default="always")
    parser.add_argument("--write-mode", choices=("quorum", "async"), default="quorum")
    parser.add_argument(
        "--slow-fsync-ms", type=float, default=0.0, help="add this much to every ledger fsync"
    )
    parser.add_argument("--raft-state-saves", type=int, default=200)
    parser.add_argument("--label", default="")
    args = parser.parse_args()
    logging.basicConfig(level=logging.ERROR)
    report = asyncio.run(run(args))
    report["raft_state_save_ms"] = time_raft_state_saves(args.raft_state_saves)
    report["config"] = {k: v for k, v in vars(args).items()}
    report["host"] = {
        "platform": platform.platform(),
        "python": sys.version.split()[0],
        "cpus": os.cpu_count(),
    }
    out = ROOT / "artifacts" / "stall"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"stall-{time.strftime('%Y%m%d-%H%M%S')}{'-' + args.label if args.label else ''}.json"
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    lag = report["loop_lag_ms"]
    print(f"loop lag ms: p50 {lag['p50']} p99 {lag['p99']} p99.9 {lag['p999']} max {lag['max']}")
    print(f"stalls over 50/150/500 ms: {report['stalls_over_ms']}")
    for name, s in report["fsync_ms"].items():
        print(
            f"fsync {name}: n={s['n']} p50 {s['p50']} p99 {s['p99']} max {s['max']} total {s['total_ms']} ms"
        )
    print(f"step-downs {report['step_downs']} {report['step_down_reasons']}; elections won "
          f"{report['elections_won']}; term +{report['term_increase']}")  # fmt: skip
    print(f"writes ok {report['writes_ok']} ({report['writes_per_s']}/s), latency {report['write_latency_ms']}, "
          f"errors {report['write_errors']}, refusals {report['write_refusals']}")  # fmt: skip
    rs = report["raft_state_save_ms"]
    print(f"raft state save ms: p50 {rs['p50']} p99 {rs['p99']} max {rs['max']}")
    print(f"written {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
