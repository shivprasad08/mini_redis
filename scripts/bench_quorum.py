"""Quorum-mode write throughput at 1 and 50 clients on a local three-node cluster.

Starts three ``python -m miniredis.server`` processes (node-a primary, quorum mode)
on free ports, waits until node-a accepts writes, then for each client count runs
that many clients for ``--seconds``, each on one persistent connection sending
``SET`` back to back. Every reply must be ``+OK``: any other reply or a timeout makes
the script exit 1. Prints a table and writes ``artifacts/bench/quorum-<time>.json``.

    python scripts/bench_quorum.py                       # 1 and 50 clients, 10 s each
    python scripts/bench_quorum.py --clients 1 8 50 --seconds 20 --data-dir   # with the ledger
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import socket
import statistics
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from miniredis.protocol import CommandParser, encode_array, encode_bulk_string  # noqa: E402

NODES = ("node-a", "node-b", "node-c")


def free_ports(count: int) -> list[int]:
    sockets = [socket.socket() for _ in range(count)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def node_args(node: str, tcp: dict[str, int], grpc: dict[str, int], data_dir: Path | None) -> list[str]:
    args = [
        "--node-id",
        node,
        "--port",
        str(tcp[node]),
        "--grpc-port",
        str(grpc[node]),
        "--write-mode",
        "quorum",
    ]
    if node == "node-a":
        args += ["--role", "primary"] + [
            a for o in NODES[1:] for a in ("--replica-of", f"127.0.0.1:{grpc[o]}")
        ]
    else:
        args += [
            "--role",
            "replica",
            "--primary-address",
            f"127.0.0.1:{grpc['node-a']}",
            "--primary-node-id",
            "node-a",
        ]
    for other in NODES:
        if other != node:
            args += ["--peer", f"{other},127.0.0.1:{grpc[other]},127.0.0.1:{tcp[other]}"]
    if data_dir is not None:
        args += ["--data-dir", str(data_dir / node)]
    return args


class Connection:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader, self.writer, self.parser = reader, writer, CommandParser()

    @classmethod
    async def open(cls, port: int) -> Connection:
        return cls(*await asyncio.open_connection("127.0.0.1", port))

    async def call(self, *args: bytes, timeout_s: float = 5.0) -> object:
        self.writer.write(encode_array([encode_bulk_string(a) for a in args]))
        await self.writer.drain()
        while (reply := self.parser.try_parse_response()) is CommandParser._INCOMPLETE:
            chunk = await asyncio.wait_for(self.reader.read(65536), timeout_s)
            if not chunk:
                raise ConnectionError("closed by server")
            self.parser.feed(chunk)
        return reply

    def close(self) -> None:
        self.writer.close()


async def wait_for_primary(port: int, timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            conn = await Connection.open(port)
            reply = await conn.call(b"ROLE", timeout_s=1)
            conn.close()
            role = json.loads(reply) if isinstance(reply, bytes) else {}
            if role.get("role") == "primary" and role.get("accepts_writes"):
                return
        except (OSError, TimeoutError, ValueError):
            pass
        await asyncio.sleep(0.2)
    raise TimeoutError("node-a did not become a write-accepting primary")


async def run_clients(port: int, clients: int, seconds: float) -> dict[str, object]:
    stop = time.monotonic() + seconds
    latencies: list[float] = []
    bad: list[str] = []

    async def client(index: int) -> None:
        conn = await Connection.open(port)
        n = 0
        try:
            while time.monotonic() < stop:
                n += 1
                started = time.perf_counter()
                try:
                    reply = await conn.call(b"SET", f"bench:{clients}:{index}:{n % 100}".encode(), b"x" * 16)
                except (OSError, TimeoutError) as exc:
                    bad.append(repr(exc))
                    return
                latencies.append((time.perf_counter() - started) * 1000)
                if reply != "OK":
                    bad.append(repr(reply))
        finally:
            conn.close()

    started = time.monotonic()
    await asyncio.gather(*(client(i) for i in range(clients)))
    elapsed = time.monotonic() - started
    latencies.sort()
    return {
        "clients": clients,
        "ops": len(latencies),
        "seconds": round(elapsed, 2),
        "ops_per_s": round(len(latencies) / elapsed, 1),
        "p50_ms": round(statistics.median(latencies), 2) if latencies else None,
        "p99_ms": round(latencies[int(len(latencies) * 0.99) - 1], 2) if latencies else None,
        "non_ok": len(bad),
        "first_non_ok": bad[:3],
    }


async def main_async(args: argparse.Namespace) -> int:
    tcp_ports, grpc_ports = free_ports(3), free_ports(3)
    tcp, grpc = dict(zip(NODES, tcp_ports, strict=True)), dict(zip(NODES, grpc_ports, strict=True))
    tmp = Path(tempfile.mkdtemp(prefix="bench-quorum-")) if args.data_dir else None
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    procs = [
        await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "miniredis.server",
            *node_args(n, tcp, grpc, tmp),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            env=env,
        )  # fmt: skip
        for n in NODES
    ]
    try:
        await wait_for_primary(tcp["node-a"])
        results = [await run_clients(tcp["node-a"], c, args.seconds) for c in args.clients]
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                await asyncio.wait_for(p.wait(), 10)
            except TimeoutError:
                p.kill()
    print(f"{'clients':>8} {'ops':>8} {'ops/s':>9} {'p50 ms':>8} {'p99 ms':>8} {'non-OK':>7}")
    for r in results:
        print(
            f"{r['clients']:>8} {r['ops']:>8} {r['ops_per_s']:>9} {r['p50_ms']:>8} {r['p99_ms']:>8} {r['non_ok']:>7}"
        )
    report = {
        "results": results,
        "ledger": bool(args.data_dir),
        "host": {"platform": platform.platform(), "python": sys.version.split()[0], "cpus": os.cpu_count()},
    }
    out = ROOT / "artifacts" / "bench"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"quorum-{time.strftime('%Y%m%d-%H%M%S')}.json"
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"written {path}")
    failed = [r for r in results if r["non_ok"]]
    for r in failed:
        print(f"FAIL: {r['non_ok']} non-OK replies at {r['clients']} clients, e.g. {r['first_non_ok']}")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 50])
    parser.add_argument("--seconds", type=float, default=10.0)
    parser.add_argument("--data-dir", action="store_true", help="persist a ledger (fsync always) per node")
    return asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    sys.exit(main())
