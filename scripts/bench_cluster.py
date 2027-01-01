"""Local process clusters and measurements for the P9 throughput benchmark.

A cluster is N ``scripts/bench_node.py`` processes (each a real ``miniredis.server``,
Raft, with a data directory), on free ports of 127.0.0.1. ``leader()`` asks every node
for ROLE and returns the node that accepts writes once every other node follows it
(Raft elects whichever node it elects; nothing assumes node-a).
"""

from __future__ import annotations

import asyncio
import json
import os
import platform
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
NODE_SCRIPT = ROOT / "scripts" / "bench_node.py"
NAMES = ("node-a", "node-b", "node-c", "node-d", "node-e")


def free_ports(count: int) -> list[int]:
    sockets = [socket.socket() for _ in range(count)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def encode(*parts: str) -> bytes:
    data = [f"*{len(parts)}\r\n".encode()]
    for part in parts:
        raw = part.encode()
        data.append(b"$%d\r\n%s\r\n" % (len(raw), raw))
    return b"".join(data)


async def command(port: int, *parts: str, timeout: float = 2.0) -> bytes:
    reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), timeout)
    try:
        writer.write(encode(*parts))
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), timeout)
        if line.startswith(b"$"):
            size = int(line[1:-2])
            return b"" if size < 0 else (await asyncio.wait_for(reader.readexactly(size + 2), timeout))[:-2]
        return line[:-2]
    finally:
        writer.close()


@dataclass
class Cluster:
    size: int
    run_dir: Path
    write_mode: str = "quorum"
    fsync: str = "always"
    instrument: bool = True
    procs: dict[str, subprocess.Popen[bytes]] = field(default_factory=dict)
    exits: dict[str, Any] = field(default_factory=dict)  # how each node ended (set by stop)
    tcp: dict[str, int] = field(default_factory=dict)
    grpc: dict[str, int] = field(default_factory=dict)

    @property
    def names(self) -> tuple[str, ...]:
        return NAMES[: self.size]

    def stats_path(self, name: str) -> Path:
        return self.run_dir / f"{name}.stats.jsonl"

    def _args(self, name: str) -> list[str]:
        others = [n for n in self.names if n != name]
        args = [
            "--node-id", name, "--host", "127.0.0.1", "--port", str(self.tcp[name]),
            "--grpc-port", str(self.grpc[name]), "--write-mode", self.write_mode,
            "--election-algo", "raft", "--data-dir", str(self.run_dir / name), "--fsync", self.fsync,
        ]  # fmt: skip
        for other in others:
            args += ["--peer", f"{other},127.0.0.1:{self.grpc[other]},127.0.0.1:{self.tcp[other]}"]
        if name == self.names[0]:
            args += ["--role", "primary"]
            for other in others:
                args += ["--replica-of", f"127.0.0.1:{self.grpc[other]}"]
        else:
            first = self.names[0]
            args += ["--role", "replica", "--primary-address", f"127.0.0.1:{self.grpc[first]}",
                     "--primary-node-id", first]  # fmt: skip
        return args

    async def start(self, timeout: float = 30.0) -> str:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        ports = free_ports(2 * self.size)
        for i, name in enumerate(self.names):
            self.tcp[name], self.grpc[name] = ports[2 * i], ports[2 * i + 1]
        self._spawn()
        return await self.wait_leader(timeout)

    def _spawn(self) -> None:
        env = dict(os.environ)
        env["MINIREDIS_BENCH_INSTRUMENT"] = "1" if self.instrument else "0"
        env["PYTHONUNBUFFERED"] = "1"
        for name in self.names:
            env["MINIREDIS_BENCH_STATS"] = str(self.stats_path(name))
            with open(self.run_dir / f"{name}.log", "wb") as log:  # the child keeps its own handle
                self.procs[name] = subprocess.Popen(
                    [sys.executable, str(NODE_SCRIPT), *self._args(name)],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    env=env,
                )

    async def role(self, name: str) -> dict[str, Any] | None:
        try:
            return dict(json.loads(await command(self.tcp[name], "ROLE", timeout=1.0)))
        except (OSError, TimeoutError, ValueError):
            return None

    async def leader(self) -> str | None:
        roles = {name: await self.role(name) for name in self.names}
        leaders = [n for n, r in roles.items() if r and r.get("accepts_writes")]
        if len(leaders) != 1:
            return None
        leader = leaders[0]
        followers_ok = all(r and r.get("leader_id") == leader for n, r in roles.items() if n != leader)
        return leader if followers_ok else None

    async def wait_leader(self, timeout: float = 30.0) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for name, proc in self.procs.items():
                if proc.poll() is not None:
                    raise RuntimeError(
                        f"{name} exited with {proc.returncode}: see {self.run_dir / (name + '.log')}"
                    )
            leader = await self.leader()
            if leader is not None:
                return leader
            await asyncio.sleep(0.2)
        roles = {name: await self.role(name) for name in self.names}
        raise TimeoutError(f"no leader followed by every node; ROLE: {roles}; ended: {self.dead()}")

    def pids(self) -> dict[str, int]:
        """The interpreter pid each node wrote (the venv launcher on Windows has its own)."""
        out = {}
        for name in self.names:
            last = read_stats(self.stats_path(name))[-1:]
            if last:
                out[name] = int(last[0]["pid"])
        return out

    def dead(self) -> dict[str, int]:
        """Nodes whose process ended on its own (exit codes)."""
        return {name: code for name, proc in self.procs.items() if (code := proc.poll()) is not None}

    async def stop(self) -> None:
        inner = self.pids()
        for name, proc in self.procs.items():
            code = proc.poll()
            self.exits[name] = {"died_on_its_own": code is not None, "exit_code": code}
            if code is None:
                proc.terminate()
            pid = inner.get(name)
            if pid and pid != proc.pid:
                try:
                    os.kill(pid, signal.SIGTERM)
                except OSError:
                    pass
        for proc in self.procs.values():
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        self.procs.clear()


def read_stats(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            try:
                rows.append(json.loads(line))
            except ValueError:
                continue  # a line being written
    return rows


def node_window(path: Path, start: float, end: float) -> dict[str, Any] | None:
    """Counters, CPU and samples of one node over the wall-clock window [start, end)."""
    rows = read_stats(path)
    before = [r for r in rows if r["t"] <= start]
    inside = [r for r in rows if start < r["t"] <= end]
    if not before or not inside:
        return None
    first, last = before[-1], inside[-1]
    seconds = last["t"] - first["t"]
    counters = {k: last["counters"][k] - first["counters"][k] for k in last["counters"]}
    merged: dict[str, list[Any]] = {
        key: []
        for key in (
            "lag_ms",
            "gc_ms",
            "lock_wait_ms",
            "quorum_wait_ms",
            "read_index_ms",
            "follower_read_index_ms",
        )
    }
    for row in inside:
        for key in merged:
            merged[key].extend(row.get(key, []))
    return {
        "seconds": seconds,
        "cpu_percent": round(100.0 * (last["cpu_s"] - first["cpu_s"]) / seconds, 1) if seconds else None,
        "counters": counters,
        **merged,
    }


# ── machine ───────────────────────────────────────────────────────────


def system_times() -> tuple[float, float]:
    """(busy, total) CPU seconds of the whole machine, all cores, since boot."""
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        idle, kernel, user = wintypes.FILETIME(), wintypes.FILETIME(), wintypes.FILETIME()
        ctypes.windll.kernel32.GetSystemTimes(ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user))

        def seconds(ft: Any) -> float:
            return ((ft.dwHighDateTime << 32) | ft.dwLowDateTime) / 1e7

        total = seconds(kernel) + seconds(user)  # kernel time includes idle time
        return total - seconds(idle), total
    with open("/proc/stat", encoding="ascii") as f:
        fields = [float(x) for x in f.readline().split()[1:]]
    idle = fields[3] + (fields[4] if len(fields) > 4 else 0)
    return sum(fields) - idle, sum(fields)


class MachineCpu:
    """Machine-wide CPU use between two points, in busy cores."""

    def __init__(self) -> None:
        self.busy, self.total = system_times()

    def busy_cores(self) -> float:
        busy, total = system_times()
        cores = os.cpu_count() or 1
        spent = total - self.total
        return round(cores * (busy - self.busy) / spent, 2) if spent > 0 else 0.0


def background_cores(seconds: float = 3.0) -> float:
    """Busy cores with nothing of ours running (measured before a sweep)."""
    probe = MachineCpu()
    time.sleep(seconds)
    return probe.busy_cores()


def environment() -> dict[str, Any]:
    info: dict[str, Any] = {
        "python": sys.version.split()[0],
        "implementation": platform.python_implementation(),
        "os": platform.platform(),
        "machine": platform.machine(),
        "logical_cpus": os.cpu_count(),
        "all_nodes_on_one_machine": True,
        "load_generator_on_the_same_machine": True,
    }
    if sys.platform == "win32":
        query = (
            "$p=(Get-CimInstance Win32_Processor).Name;"
            "$m=[math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB,1);"
            "$d=(Get-PhysicalDisk | Select-Object -First 1 | ForEach-Object { $_.FriendlyName + ' ' + $_.MediaType + ' ' + $_.BusType });"
            "$pp=(powercfg /getactivescheme);"
            'Write-Output "$p|$m|$d|$pp"'
        )
        try:
            out = subprocess.run(["powershell", "-NoProfile", "-Command", query], capture_output=True, text=True,
                                 timeout=30).stdout.strip()  # fmt: skip
            cpu, mem, disk, power = (out.split("|") + ["", "", "", ""])[:4]
            info.update(cpu=cpu, ram_gb=mem, disk=disk, power_scheme=power.strip())
        except (OSError, subprocess.SubprocessError):
            pass
    else:
        info["cpu"] = platform.processor()
    try:
        sha = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=ROOT
        ).stdout
        dirty = subprocess.run(
            ["git", "status", "--porcelain", "--", "src"], capture_output=True, text=True, cwd=ROOT
        )
        info["git"] = sha.strip() + (" (src modified)" if dirty.stdout.strip() else "")
    except OSError:
        pass
    return info
