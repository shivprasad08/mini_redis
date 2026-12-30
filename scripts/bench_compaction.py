"""P7: bounded resources: disk use and restart time under heavy overwrites.

One single-node Raft cluster with a data directory takes WRITES SETs on a keyspace of
KEYS keys (many clients, pipelined). Every SAMPLE writes it records the data
directory's size; at each RESTART point it stops the node, starts it again from its
data directory and records how long until it serves writes. Runs against main too
(no snapshot settings there: the overrides are applied only where they exist), so the
two curves can be compared.

Usage: python scripts/bench_compaction.py [--writes 2000000] [--keys 100] [--sample 100000]
       [--restarts 500000,1000000,2000000] [--fsync interval] [--out PATH]
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import socket
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, cast

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from miniredis.node import MiniRedisNode, NodeConfig  # noqa: E402

CLIENTS = 16
BATCH = 200


def free_ports(count: int) -> list[int]:
    sockets = [socket.socket() for _ in range(count)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def dir_size(path: Path) -> int:
    total = 0
    for p in path.rglob("*"):
        try:  # a snapshot's temp file may be renamed while this walks
            total += p.stat().st_size if p.is_file() else 0
        except FileNotFoundError:
            pass
    return total


def config(data: Path, ports: list[int], fsync: str) -> NodeConfig:
    fields = {f.name for f in dataclasses.fields(NodeConfig)}
    extra = {
        k: v
        for k, v in {
            "ledger_segment_bytes": 16 * 1024 * 1024,
            "snapshot_log_bytes": 64 * 1024 * 1024,
            "snapshot_log_entries": 100_000,
        }.items()
        if k in fields
    }
    return NodeConfig(
        node_id="solo",
        port=ports[0],
        grpc_port=ports[1],
        role="primary",
        data_dir=str(data),
        fsync_policy=cast(Any, fsync),
        reconcile_interval_seconds=0.2,
        **extra,
    )


async def start(data: Path, ports: list[int], fsync: str) -> tuple[MiniRedisNode, float]:
    started = time.perf_counter()
    node = MiniRedisNode(config(data, ports, fsync))
    await node.start()
    await node.wait_established(60)
    while True:  # the write gate opens once the first lease is held
        if node.dispatcher.writes_enabled:
            break
        await asyncio.sleep(0.005)
    return node, time.perf_counter() - started


async def client(port: int, keys: int, count: int, offset: int) -> None:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    done = 0
    while done < count:
        n = min(BATCH, count - done)
        for i in range(n):
            key = b"k%d" % ((offset + done + i) % keys)
            value = b"v%d" % (offset + done + i)
            writer.write(
                b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n" % (len(key), key, len(value), value)
            )
        await writer.drain()
        for _ in range(n):
            line = await reader.readline()
            if line != b"+OK\r\n":
                raise RuntimeError(f"unexpected reply {line!r}")
        done += n
    writer.close()


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--writes", type=int, default=2_000_000)
    parser.add_argument("--keys", type=int, default=100)
    parser.add_argument("--sample", type=int, default=100_000)
    parser.add_argument("--restarts", default="500000,1000000,2000000")
    parser.add_argument("--fsync", default="interval")
    parser.add_argument("--out", default="")
    args = parser.parse_args()
    restarts = {int(r) for r in args.restarts.split(",") if r}
    samples, restart_times = [], []
    with tempfile.TemporaryDirectory() as tmp:
        data = Path(tmp) / "solo"
        ports = free_ports(2)
        node, first = await start(data, ports, args.fsync)
        written = 0
        began = time.perf_counter()
        while written < args.writes:
            step = min(args.sample, args.writes - written)
            per = step // CLIENTS
            await asyncio.gather(
                *(client(ports[0], args.keys, per, written + c * per) for c in range(CLIENTS))
            )
            written += per * CLIENTS
            size = dir_size(data)
            samples.append(
                {"writes": written, "bytes": size, "elapsed_s": round(time.perf_counter() - began, 1)}
            )
            print(
                f"{written:>9} writes: data dir {size / 1e6:8.1f} MB  ({samples[-1]['elapsed_s']} s)",
                flush=True,
            )
            if written in restarts:
                await node.stop()
                node, took = await start(data, ports, args.fsync)
                restart_times.append(
                    {"writes": written, "restart_s": round(took, 3), "bytes": dir_size(data)}
                )
                print(f"{written:>9} writes: restart took {took:.2f} s", flush=True)
        await node.stop()
    result = {"first_start_s": first, "samples": samples, "restarts": restart_times, "args": vars(args)}
    if args.out:
        Path(args.out).write_text(json.dumps(result, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
