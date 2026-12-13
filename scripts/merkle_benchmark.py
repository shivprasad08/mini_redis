"""
Merkle anti-entropy repair vs full-snapshot catch-up — measured on an in-process cluster.

    python scripts/merkle_benchmark.py [--out docs/merkle_results.md] [--runs 3]

For each key count (1,000 and 10,000) and divergence level (1 % and 10 % of the
keys), a replica is diverged directly in its store (two thirds of the chosen
keys get a different value, one third are deleted), then repaired:

* Merkle repair (``merkle_repair_from_primary``): tree hashes compared, leaf
  buckets compared/differing, keys transferred, serialized bytes of every
  response received, and wall-clock duration.
* Full snapshot (``sync_state_from_primary``): the serialized size of the
  ``SyncSnapshot`` response and the wall-clock duration of the catch-up.

Each measurement is repeated ``--runs`` times (the same divergence recreated
before every run); the table reports the median. After every repair the
replica's Merkle root must equal the primary's, otherwise the script fails.
Nodes run without a data directory (no ledger), so durations exclude fsync.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import logging
import os
import platform
import random
import socket
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from miniredis.election.election import PeerEndpoint  # noqa: E402
from miniredis.node import MiniRedisNode, NodeConfig  # noqa: E402
from miniredis.peer_channel import open_peer_channel  # noqa: E402
from miniredis.replication.proto import replication_pb2, replication_pb2_grpc  # noqa: E402
from miniredis.replication.replicator import merkle_repair_from_primary, sync_state_from_primary  # noqa: E402

NODES = ("node-a", "node-b", "node-c")


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def cpu_name() -> str:
    if sys.platform == "win32":
        try:
            import winreg

            key = winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0")
            return winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
        except OSError:
            pass
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


class Cluster:
    def __init__(self) -> None:
        ports = free_ports(6)
        self.tcp = dict(zip(NODES, ports[:3]))
        self.grpc = dict(zip(NODES, ports[3:]))
        self.nodes: dict[str, MiniRedisNode] = {}

    def config(self, node_id: str) -> NodeConfig:
        primary = node_id == "node-a"
        return NodeConfig(
            node_id=node_id,
            host="127.0.0.1",
            port=self.tcp[node_id],
            grpc_port=self.grpc[node_id],
            role="primary" if primary else "replica",
            replica_of=[f"127.0.0.1:{self.grpc[o]}" for o in NODES if o != node_id] if primary else [],
            primary_address=None if primary else f"127.0.0.1:{self.grpc['node-a']}",
            primary_node_id=None if primary else "node-a",
            peers={
                o: PeerEndpoint(o, f"127.0.0.1:{self.grpc[o]}", f"127.0.0.1:{self.tcp[o]}")
                for o in NODES
                if o != node_id
            },
            reconcile_interval_seconds=1.0,
        )

    async def start(self) -> None:
        self.nodes = {n: MiniRedisNode(self.config(n)) for n in NODES}
        await asyncio.gather(*(node.start() for node in self.nodes.values()))
        await self.wait(
            lambda: (
                self.nodes["node-a"].election.role == "primary"
                and all(self.nodes[n].election.current_primary_id == "node-a" for n in ("node-b", "node-c"))
            ),
            20,
        )

    async def stop(self) -> None:
        await asyncio.gather(*(node.stop() for node in self.nodes.values()), return_exceptions=True)

    @staticmethod
    async def wait(predicate, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while not predicate():
            if time.monotonic() > deadline:
                raise RuntimeError("timed out waiting for the cluster")
            await asyncio.sleep(0.05)

    async def load(self, n: int) -> None:
        """Pipelined SETs to the primary (batches of 500)."""
        reader, writer = await asyncio.open_connection("127.0.0.1", self.tcp["node-a"])
        try:
            for start in range(0, n, 500):
                batch = range(start, min(n, start + 500))
                payload = b"".join(
                    b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n" % (len(k), k, len(v), v)
                    for k, v in (
                        (f"key:{i:06d}".encode(), f"value-{i:06d}-{'x' * 24}".encode()) for i in batch
                    )
                )
                writer.write(payload)
                await writer.drain()
                for _ in batch:
                    assert await reader.readline() == b"+OK\r\n"
        finally:
            writer.close()
        a = self.nodes["node-a"].progress
        await self.wait(
            lambda: (
                self.nodes["node-b"].progress.snapshot().last_applied_sequence
                == a.snapshot().last_applied_sequence
            ),
            60,
        )

    def diverge(self, keys: list[bytes]) -> None:
        store = self.nodes["node-b"].store
        for i, key in enumerate(keys):
            if i % 3 == 2:
                store.delete(key)
            else:
                store.set(key, b"diverged-" + key)

    def roots_match(self) -> bool:
        return self.nodes["node-a"].store.merkle.root == self.nodes["node-b"].store.merkle.root


async def measure(cluster: Cluster, n_keys: int, pct: float, runs: int, seed: int) -> dict:
    b = cluster.nodes["node-b"]
    primary = f"127.0.0.1:{cluster.grpc['node-a']}"
    rnd = random.Random(seed)
    divergent = [f"key:{i:06d}".encode() for i in rnd.sample(range(n_keys), max(1, round(n_keys * pct)))]
    merkle, full = [], []
    for _ in range(runs):
        cluster.diverge(divergent)
        assert not cluster.roots_match()
        result = await merkle_repair_from_primary(
            primary,
            b.store,
            b.replica_servicer,
            b.progress,
            b.lamport_clock,
            "node-b",
            undecided_holder=b.txn.undecided_holder,
        )
        if not result.ok or not cluster.roots_match():
            raise RuntimeError(f"Merkle repair did not converge: {result.reason}")
        merkle.append(result)

        cluster.diverge(divergent)
        channel = open_peer_channel(primary)
        try:  # size of exactly the response a full-snapshot catch-up receives
            resp = await replication_pb2_grpc.ReplicationServiceStub(channel).SyncSnapshot(
                replication_pb2.SyncSnapshotRequest(requester_node_id="benchmark")
            )
            snapshot_bytes = resp.ByteSize()
        finally:
            await channel.close()
        started = time.perf_counter()
        ok = await sync_state_from_primary(
            primary, b.store, b.replica_servicer, b.progress, b.lamport_clock, "node-b"
        )
        duration = (time.perf_counter() - started) * 1000
        if not ok or not cluster.roots_match():
            raise RuntimeError("full snapshot did not converge")
        full.append((snapshot_bytes, duration, len(resp.items)))

    med = statistics.median
    return {
        "keys": n_keys,
        "divergent_pct": pct * 100,
        "divergent_keys": len(divergent),
        "hashes_compared": med(r.hashes_compared for r in merkle),
        "buckets_compared": med(r.buckets_compared for r in merkle),
        "buckets_differing": med(r.buckets_fetched for r in merkle),
        "keys_transferred": med(r.keys_transferred for r in merkle),
        "keys_changed": med(len(r.changed_keys) for r in merkle),
        "merkle_bytes": med(r.bytes_transferred for r in merkle),
        "merkle_ms": med(r.duration_ms for r in merkle),
        "merkle_ms_range": (min(r.duration_ms for r in merkle), max(r.duration_ms for r in merkle)),
        "full_keys": med(f[2] for f in full),
        "full_bytes": med(f[0] for f in full),
        "full_ms": med(f[1] for f in full),
        "full_ms_range": (min(f[1] for f in full), max(f[1] for f in full)),
    }


def render(rows: list[dict], runs: int) -> str:
    env = {
        "Date": dt.datetime.now().astimezone().strftime("%Y-%m-%d %H:%M %Z"),
        "OS": platform.platform(),
        "Python": sys.version.split()[0],
        "CPU": f"{cpu_name()} ({os.cpu_count()} logical cores)",
    }
    lines = ["# Merkle repair vs full snapshot — measured results", ""]
    lines += [f"- **{k}:** {v}" for k, v in env.items()]
    lines += [
        f"- **Method:** `python scripts/merkle_benchmark.py` — in-process 3-node cluster (asyncio + gRPC over "
        f"localhost, no data directory so no fsync); values are 37 bytes, keys 10 bytes. The replica is diverged "
        f"directly in its store (2/3 of the chosen keys changed, 1/3 deleted) and repaired {runs} times per row; "
        f"medians are shown (duration min–max in brackets). Every repair was checked to end with the replica's "
        f"Merkle root equal to the primary's.",
        "- **Bytes** are the serialized protobuf sizes of the responses the replica receives (Merkle: MerkleBegin + "
        "MerkleNodes + MerkleBucket; full: one SyncSnapshotResponse); request bytes and gRPC/HTTP-2 framing are not counted.",
        "",
        "| Keys | Divergent | Hashes compared | Leaf buckets compared | Buckets differing | Keys transferred (Merkle) | "
        "Bytes (Merkle) | Duration (Merkle) | Keys (full) | Bytes (full) | Duration (full) | Bytes saved |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        saved = 1 - r["merkle_bytes"] / r["full_bytes"]
        lines.append(
            f"| {r['keys']:,} | {r['divergent_pct']:g}% ({r['divergent_keys']:,} keys) | {r['hashes_compared']:,.0f} | "
            f"{r['buckets_compared']:,.0f} | {r['buckets_differing']:,.0f} | {r['keys_transferred']:,.0f} | "
            f"{r['merkle_bytes']:,.0f} | {r['merkle_ms']:.1f} ms ({r['merkle_ms_range'][0]:.1f}–{r['merkle_ms_range'][1]:.1f}) | "
            f"{r['full_keys']:,.0f} | {r['full_bytes']:,.0f} | {r['full_ms']:.1f} ms ({r['full_ms_range'][0]:.1f}–{r['full_ms_range'][1]:.1f}) | "
            f"{saved:.0%} |"
        )
    lines += [
        "",
        "Merkle repair transfers whole buckets: with 256 buckets, a divergent key costs its whole bucket "
        "(on average keys/256 entries), and every differing middle node costs 16 leaf hashes. Once most buckets "
        "contain a divergent key, Merkle repair transfers about as much as a full snapshot plus the hashes.",
        "",
    ]
    return "\n".join(lines)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", default=str(ROOT / "docs" / "merkle_results.md"))
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    logging.basicConfig(level=logging.ERROR)
    rows = []
    for n_keys in (1_000, 10_000):
        cluster = Cluster()
        await cluster.start()
        try:
            await cluster.load(n_keys)
            for pct in (0.01, 0.10):
                row = await measure(cluster, n_keys, pct, args.runs, seed=n_keys + int(pct * 100))
                rows.append(row)
                print(
                    f"{n_keys:>6} keys, {pct:>4.0%} divergent: Merkle {row['merkle_bytes']:,.0f} B "
                    f"{row['merkle_ms']:.1f} ms vs full {row['full_bytes']:,.0f} B {row['full_ms']:.1f} ms",
                    flush=True,
                )
        finally:
            await cluster.stop()
    text = render(rows, args.runs)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(text, encoding="utf-8")
    print(f"\nwrote {args.out}")


if __name__ == "__main__":
    asyncio.run(main())
