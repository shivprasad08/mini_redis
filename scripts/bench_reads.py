"""Read latency by read path on a 3-node in-process cluster (quorum mode), reported only.

    python scripts/bench_reads.py [--reads 2000] [--runs 3]

Paths: a lease read on the leader (``read_consistency = lease``), a ReadIndex read on
the leader (``readindex``: one heartbeat round per read, shared by concurrent reads),
a follower read (the ReadIndex RPC to the leader, then the local apply wait), and a
stale follower read (``READMODE STALE``, no network). Each run starts a fresh cluster,
writes the key, then sends GETs back to back on one persistent connection and checks
that every reply is the value and that the node's ``served`` counter moved for that
path. The three nodes and the client share one event loop, so absolute numbers
include its scheduling; compare the paths with each other. Prints p50 / p99 / mean
per path and writes ``artifacts/bench/reads-<time>.json``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tests.test_leader_recovery import NODE_IDS, LocalCluster  # noqa: E402
from tests.test_raft import wait_for_leader  # noqa: E402

PATHS = ("lease", "read_index", "follower", "stale")


def _resp(*args: str) -> bytes:
    return f"*{len(args)}\r\n".encode() + b"".join(
        f"${len(a.encode())}\r\n".encode() + a.encode() + b"\r\n" for a in args
    )


async def _reply(reader: asyncio.StreamReader) -> bytes:
    header = await asyncio.wait_for(reader.readline(), 5)
    if header.startswith(b"$") and header != b"$-1\r\n":
        return (await asyncio.wait_for(reader.readexactly(int(header[1:-2]) + 2), 5))[:-2]
    return header.rstrip(b"\r\n")


async def _wait(predicate, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise TimeoutError("cluster did not settle")
        await asyncio.sleep(0.02)


async def one_run(path: str, reads: int) -> list[float]:
    cluster = LocalCluster(
        write_mode="quorum", read_consistency="readindex" if path == "read_index" else "lease"
    )
    try:
        await cluster.start(*NODE_IDS)

        lead = await wait_for_leader(cluster, 20)
        await _wait(lambda: cluster.nodes[lead].dispatcher.writes_enabled, 5)
        assert await cluster.command(lead, "SET", "k", "v") == b"+OK"
        target = lead if path in ("lease", "read_index") else next(n for n in NODE_IDS if n != lead)
        await _wait(lambda: cluster.nodes[target].store.get(b"k") == b"v", 5)
        reader, writer = await asyncio.open_connection("127.0.0.1", cluster.tcp[target])
        try:
            if path == "stale":
                writer.write(_resp("READMODE", "STALE", "60000"))
                await writer.drain()
                assert await _reply(reader) == b"+OK"
            before = cluster.nodes[target].dispatcher.reads.served[path]
            samples: list[float] = []
            for _ in range(reads):
                start = time.perf_counter()
                writer.write(_resp("GET", "k"))
                await writer.drain()
                reply = await _reply(reader)
                samples.append((time.perf_counter() - start) * 1000)
                if reply != b"v":
                    raise SystemExit(f"{path}: GET k returned {reply!r}")
            served = cluster.nodes[target].dispatcher.reads.served[path] - before
            if served != reads:
                raise SystemExit(f"{path}: {served} of {reads} reads took this path")
            return samples
        finally:
            writer.close()
    finally:
        await cluster.close()


def _summary(samples: list[float]) -> dict[str, float]:
    ordered = sorted(samples)
    return {
        "p50_ms": round(statistics.median(ordered), 3),
        "p99_ms": round(ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))], 3),
        "mean_ms": round(statistics.fmean(ordered), 3),
    }


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--reads", type=int, default=2000)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    results: dict[str, dict[str, float]] = {}
    for path in PATHS:
        samples: list[float] = []
        for _ in range(args.runs):
            samples += await one_run(path, args.reads)
        results[path] = {**_summary(samples), "reads": len(samples)}
        print(f"{path:>10}: " + "  ".join(f"{k} {v}" for k, v in results[path].items()), flush=True)
    out = Path("artifacts") / "bench" / f"reads-{time.strftime('%Y%m%d-%H%M%S')}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"python": sys.version.split()[0], "results": results}, indent=2) + "\n")
    print(f"written {out}")


if __name__ == "__main__":
    asyncio.run(main())
