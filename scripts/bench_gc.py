"""P9 M2f (item (s)): full (gen-2) GC pauses on the event loop with 1M keys, with and
without ``gc.freeze()`` after the state is loaded.

Each run, in a fresh process: 1M keys set through ``Store.set`` (so the Merkle tree's
per-bucket key sets hold them, as on a node), 1,000 sessions, then optionally
``gc.collect(); gc.freeze()`` (what a node does after loading its state). Then a write
load on the event loop: 5,000 SETs/s for 20 s (a quarter of them new keys), each also
allocating a small tracked object kept in a bounded in-memory log (50k entries) and
some short-lived garbage, with one snapshot capture in the middle (P7 saw its worst
pauses there). Recorded: every gen-2 collection's duration (``gc.callbacks``), all GC
time, and the loop's lag (a probe sleeping 5 ms).

Arm "grown" (the long-running case): the process freezes at startup with nothing
loaded, then the 1M keys and sessions are written, then the same load: the freeze
covers none of them, only the store's (then empty) containers. Arm "late": the freeze
comes before the store exists, so it covers none of the store at all.

Usage: python scripts/bench_gc.py [--keys 1000000] [--runs 3] [--arms off,freeze,grown] [--out PATH]
(the arms alternate, one process per run; BENCH_GC_SECONDS shortens the load for a smoke test)
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import gc
import json
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

RATE = 5_000
SECONDS = float(__import__("os").environ.get("BENCH_GC_SECONDS", "20"))
TICK_S = 0.01  # the loop yields this long between batches
PROBE_S = 0.005
LOG_KEEP = 50_000


class _Entry:  # a tracked object, as a log entry is
    __slots__ = ("position", "data")

    def __init__(self, position: tuple[int, int], data: list[bytes]) -> None:
        self.position, self.data = position, data


async def _run(keys: int, arm: str) -> dict[str, object]:
    from miniredis.sessions import Session
    from miniredis.state_snapshot import StateMachine
    from miniredis.storage import Store
    from miniredis.txn.participant import Participant

    def freeze() -> float:
        started = time.perf_counter()
        gc.collect()
        gc.freeze()
        return (time.perf_counter() - started) * 1000

    freeze_ms = freeze() if arm == "late" else 0.0  # before the store exists: nothing of it frozen
    store = Store()
    if arm == "grown":  # at startup, nothing loaded yet (the store's containers are frozen, empty)
        freeze_ms = freeze()
    value = b"v" * 100
    for i in range(keys):
        store.set(b"key-%012d" % i, value)
    for c in range(1_000):
        store.sessions.sessions[f"1.{c}"] = Session(c, 1, {q: b"+OK" for q in range(1, 9)})
    participant = Participant("n", None, lambda: 0)
    if arm == "freeze":
        freeze_ms = freeze()

    pauses: dict[int, list[float]] = {0: [], 1: [], 2: []}
    began: list[float] = [0.0]

    def on_gc(phase: str, info: dict[str, int]) -> None:
        if phase == "start":
            began[0] = time.perf_counter()
        else:
            pauses[info["generation"]].append((time.perf_counter() - began[0]) * 1000)

    gc.callbacks.append(on_gc)
    loop = asyncio.get_running_loop()
    lags: list[float] = []
    stop = asyncio.Event()

    async def probe() -> None:
        while not stop.is_set():
            at = loop.time()
            await asyncio.sleep(PROBE_S)
            lags.append((loop.time() - at - PROBE_S) * 1000)

    prober = asyncio.create_task(probe())
    log: collections.deque[_Entry] = collections.deque(maxlen=LOG_KEEP)
    seq, new_key, captured, capture_ms = 0, keys, False, 0.0
    start = loop.time()
    end = start + SECONDS
    while loop.time() < end:
        due = int((loop.time() - start) * RATE)  # paced by elapsed time, not by sleeps
        for _ in range(max(0, due - seq)):
            seq += 1
            if seq % 4 == 0:
                key, new_key = b"key-%012d" % new_key, new_key + 1
            else:
                key = b"key-%012d" % (seq * 7919 % keys)
            store.set(key, value)
            log.append(_Entry((1, seq), [key, value]))
            _ = {"op": "SET", "key": key, "reply": [b"+OK"]}  # short-lived garbage
        if not captured and loop.time() > end - SECONDS / 2:
            captured = True
            at = time.perf_counter()
            StateMachine(store, None, participant).capture((1, seq), "h" * 64, (1, seq), (1, seq))
            capture_ms = (time.perf_counter() - at) * 1000
        await asyncio.sleep(TICK_S)
    stop.set()
    await prober
    gc.callbacks.remove(on_gc)
    full = sorted(pauses[2])
    return {
        "arm": arm,
        "python": sys.version.split()[0],
        "merkle_buckets_tracked": gc.is_tracked(store.merkle._keys[0]),
        "freeze_ms": round(freeze_ms, 1),
        "frozen": gc.get_freeze_count(),
        "writes": seq,
        "gen2_count": len(full),
        "gen2_max_ms": round(full[-1], 1) if full else 0.0,
        "gen2_median_ms": round(full[len(full) // 2], 1) if full else 0.0,
        "gc_total_ms": round(sum(sum(p) for p in pauses.values()), 1),
        "capture_ms": round(capture_ms, 1),  # includes any GC it triggered
        "lag_max_ms": round(max(lags), 1),
        "lag_over_20ms": sum(1 for lag in lags if lag > 20),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--keys", type=int, default=1_000_000)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--out", default="")
    parser.add_argument("--arms", default="off,freeze,grown")
    parser.add_argument("--one", choices=("off", "freeze", "grown", "late"), help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.one:
        print(json.dumps(asyncio.run(_run(args.keys, args.one))))
        return
    results = []
    for i in range(args.runs):
        for arm in args.arms.split(","):
            out = subprocess.run(
                [sys.executable, __file__, "--keys", str(args.keys), "--one", arm],
                capture_output=True,
                text=True,
                check=True,
            )
            result = json.loads(out.stdout.strip().splitlines()[-1])
            result["round"] = i
            results.append(result)
            print(json.dumps(result), flush=True)
    if args.out:
        Path(args.out).write_text(
            json.dumps({"keys": args.keys, "runs": results}, indent=1), encoding="utf-8"
        )


if __name__ == "__main__":
    main()
