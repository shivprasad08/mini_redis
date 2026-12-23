"""Failover time on a 3-node in-process cluster: primary stopped -> a new leader accepts a write.

    python scripts/bench_failover.py [--algo raft|bully|ring] [--runs 10] [--write-mode quorum]

Each run starts a fresh cluster, waits until one leader is followed by both other
nodes and has acknowledged a write, stops the leader (the in-process equivalent of
killing it) and then tries ``SET`` on every remaining node every 20 ms. The time
from the stop to the first ``+OK`` is the failover time. Prints every run and the
median.
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tests.test_leader_recovery import NODE_IDS, LocalCluster  # noqa: E402


async def _wait(predicate, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise TimeoutError("cluster did not settle")
        await asyncio.sleep(0.02)


async def one_run(algo: str, write_mode: str) -> float:
    cluster = LocalCluster(election_algo=algo, write_mode=write_mode)
    try:
        await cluster.start(*NODE_IDS)

        def settled() -> bool:
            leaders = cluster.primaries()
            return len(leaders) == 1 and all(
                cluster.follows(n, leaders[0]) for n in NODE_IDS if n != leaders[0]
            )

        await _wait(settled, 30)
        leader = cluster.primaries()[0]
        for _ in range(100):
            if await cluster.command(leader, "SET", "warm", "1") == b"+OK":
                break
            await asyncio.sleep(0.05)
        started = time.monotonic()
        await cluster.stop(leader)
        others = [n for n in NODE_IDS if n != leader]
        attempt = 0
        while True:
            attempt += 1
            for node in others:
                try:
                    reply = await cluster.command(node, "SET", "after", str(attempt), timeout=1)
                except (TimeoutError, OSError):
                    continue
                if reply == b"+OK":
                    return time.monotonic() - started
            await asyncio.sleep(0.02)
    finally:
        await cluster.close()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--algo", default="raft")
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--write-mode", default="quorum")
    args = parser.parse_args()
    times = []
    for run in range(1, args.runs + 1):
        seconds = await one_run(args.algo, args.write_mode)
        times.append(seconds)
        print(f"run {run}: {seconds:.3f} s", flush=True)
    print(f"{args.algo} / {args.write_mode}: median {statistics.median(times):.3f} s over {len(times)} runs")


if __name__ == "__main__":
    asyncio.run(main())
