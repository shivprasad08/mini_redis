"""P7: what taking a snapshot costs the event loop, against the keyspace size.

For each size: a store of N keys (16-byte keys, 100-byte values, every 10th with a
TTL), a session table and a few transactions, then

* capture: the synchronous pause on the loop (``StateMachine.capture``);
* write: serialization, fsync, rename and read-back on the worker thread, while a
  probe on the loop sleeps 5 ms at a time and records how late it wakes (the loop's
  lag: the worker holds the GIL while it serializes Python objects);
* restore: decode the file and restore it into an empty store (restart time).

Usage: python scripts/bench_snapshot.py [--sizes 10000,100000,1000000] [--runs 3] [--out PATH]
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import statistics
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from miniredis.sessions import Session  # noqa: E402
from miniredis.state_snapshot import StateMachine  # noqa: E402
from miniredis.state_snapshot_codec import decode  # noqa: E402
from miniredis.state_snapshot_files import SnapshotFiles  # noqa: E402
from miniredis.storage import Store  # noqa: E402
from miniredis.txn.participant import Participant  # noqa: E402
from miniredis.txn.types import Txn  # noqa: E402

PROBE_S = 0.005


def build(size: int) -> tuple[Store, Participant]:
    store = Store(clock=lambda: 1_700_000_000.0)
    value = b"v" * 100
    for i in range(size):
        key = b"key-%012d" % i
        store._data[key] = value
        if i % 10 == 0:
            store._expiries[key] = 1_700_000_000.0 + i
    for c in range(1_000):
        store.sessions.sessions[f"1.{c}"] = Session(c, 1, {q: b"+OK" for q in range(1, 9)})
    participant = Participant("n", None, lambda: 0)
    for t in range(100):
        participant.txns[f"t{t}"] = Txn(f"t{t}", "c", 1, [("SET", b"a%d" % t, b"x")], ["n", "m"])
    return store, participant


async def probe(lags: list[float], stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    while not stop.is_set():
        start = loop.time()
        await asyncio.sleep(PROBE_S)
        lags.append((loop.time() - start - PROBE_S) * 1000)


async def one(size: int, directory: Path) -> dict[str, float]:
    store, participant = build(size)
    machine = StateMachine(store, None, participant)
    started = time.perf_counter()
    snap = machine.capture((1, size), "h" * 64, (1, size), (1, size))
    capture_ms = (time.perf_counter() - started) * 1000

    files = SnapshotFiles(directory)
    lags: list[float] = []
    stop = asyncio.Event()
    prober = asyncio.create_task(probe(lags, stop))
    await asyncio.sleep(0.05)
    baseline = len(lags)
    started = time.perf_counter()
    info = await files.write(snap, {"records": size})
    write_ms = (time.perf_counter() - started) * 1000
    stop.set()
    await prober
    during = sorted(lags[baseline:]) or [0.0]

    started = time.perf_counter()
    content, _ = files.read(info.position)
    fresh = StateMachine(Store(), None, Participant("n", None, lambda: 0))
    fresh.restore(decode(content))
    restore_ms = (time.perf_counter() - started) * 1000
    await files.close()
    return {
        "capture_ms": capture_ms,
        "write_ms": write_ms,
        "bytes": info.size,
        "lag_max_ms": during[-1],
        "lag_p99_ms": during[int(len(during) * 0.99) - 1 if len(during) > 1 else 0],
        "lag_over_50ms": sum(1 for lag in during if lag > 50),
        "restore_ms": restore_ms,
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes", default="10000,100000,1000000")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--out", default="")
    parser.add_argument(
        "--no-gc", action="store_true", help="diagnosis: garbage collection off while measuring"
    )
    args = parser.parse_args()
    if args.no_gc:
        gc.disable()
    results = {}
    for size in (int(s) for s in args.sizes.split(",")):
        runs = []
        for _ in range(args.runs):
            with tempfile.TemporaryDirectory() as tmp:
                runs.append(await one(size, Path(tmp)))
        summary = {name: statistics.median(r[name] for r in runs) for name in runs[0]}
        summary["capture_ms_max"] = max(r["capture_ms"] for r in runs)
        summary["lag_max_ms_max"] = max(r["lag_max_ms"] for r in runs)
        results[size] = summary
        print(
            f"{size:>9} keys: capture {summary['capture_ms']:.1f} ms (max {summary['capture_ms_max']:.1f}), "
            f"write {summary['write_ms']:.0f} ms, {summary['bytes'] / 1e6:.1f} MB, loop lag during write "
            f"max {summary['lag_max_ms']:.1f} ms (worst run {summary['lag_max_ms_max']:.1f}), "
            f"p99 {summary['lag_p99_ms']:.1f} ms, >50 ms {summary['lag_over_50ms']:.0f}; "
            f"restore {summary['restore_ms']:.0f} ms",
            flush=True,
        )
    if args.out:
        Path(args.out).write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
