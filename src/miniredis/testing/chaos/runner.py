"""One chaos run: build, start the cluster, run workload + nemesis, check, report."""

from __future__ import annotations

import asyncio
import json
import os
import platform
import random
import re
import socket
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from miniredis.testing.chaos.compose import IMAGE, TOXIPROXY_IMAGE, Topology, node_names, render
from miniredis.testing.chaos.nemesis import (
    COOLDOWN_S,
    Nemesis,
    docker,
    item_a_schedule,
    schedule,
    stress_schedule,
)
from miniredis.testing.chaos.toxiproxy import Toxiproxy
from miniredis.testing.chaos.workload import Endpoint, PrimaryTracker, Workload, counts, request_json
from miniredis.testing.history import HistoryRecorder, RecordingClient
from miniredis.testing.linearizability import check, load_jsonl
from miniredis.testing.linearizability_report import render as render_verdict
from miniredis.testing.linearizability_report import verdict_json

EXIT_CODES = {"linearizable": 0, "violation": 1, "inconclusive": 2}
EXIT_INFRA = 3


@dataclass
class RunConfig:
    nodes: int = 3
    duration_s: float = 120.0
    seed: int = 0
    nemeses: list[str] = field(default_factory=list)
    write_mode: str = "quorum"
    clients: int = 10
    keys: int = 5
    reads: str = "primary"
    quorum_error_as: str = "fail"
    budget_s: float = 60.0
    out_dir: Path = Path("artifacts") / "chaos"
    build: bool = True
    keep: bool = False
    preflight: bool = True
    subnet_base: str = "10.231"
    stress: bool = False  # a repeated fault shape instead of a random schedule
    stress_shape: str = "p"  # "p" (stress_schedule) or "item-a" (item_a_schedule)
    project: str = "miniredis-chaos"  # container name prefix, one per concurrent run
    repo: Path = Path(".")
    sessions: bool = False  # P6: clients send writes in sessions (REQ), retrying unknown outcomes
    snapshot_entries: int = 0  # P7: nodes snapshot every this many entries (0: their default)
    snapshot_trailing: int = 0  # P7: entries kept after a snapshot (0: their default)

    def node_args(self) -> list[str]:
        args: list[str] = []
        if self.snapshot_entries:
            args += ["--snapshot-log-entries", str(self.snapshot_entries)]
        if self.snapshot_trailing:
            args += ["--snapshot-trailing-entries", str(self.snapshot_trailing)]
        return args


def free_ports(count: int) -> list[int]:
    sockets = [socket.socket() for _ in range(count)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


class Run:
    def __init__(self, config: RunConfig) -> None:
        self.config = config
        stamp = time.strftime("%Y%m%d-%H%M%S")
        self.dir = config.out_dir / f"{stamp}-n{config.nodes}-{config.write_mode}-s{config.seed}"
        (self.dir / "logs").mkdir(parents=True, exist_ok=True)
        names = node_names(config.nodes)
        *client_ports, api_port = free_ports(config.nodes + 1)
        self.topology = Topology(
            names,
            dict(zip(names, client_ports, strict=True)),
            api_port,
            config.subnet_base,
            config.write_mode,
            config.project,
            config.node_args(),
        )
        self.compose_file = self.dir / "docker-compose.chaos.yml"
        self.endpoints = [Endpoint(n, "127.0.0.1", self.topology.host_ports[n]) for n in names]
        self.toxiproxy = Toxiproxy(api_port)
        self.notes: list[str] = []
        self.peaks: dict[str, dict[str, float]] = {}

    def say(self, message: str) -> None:
        print(f"[chaos {time.strftime('%H:%M:%S')}] {message}", flush=True)

    async def compose(self, *args: str, check: bool = True) -> str:
        return await docker("compose", "-f", str(self.compose_file), *args, check=check)

    async def execute(self) -> int:
        cfg = self.config
        if cfg.stress:
            shapes = {"p": stress_schedule, "item-a": item_a_schedule}
            faults = shapes[cfg.stress_shape](cfg.seed, cfg.duration_s)
        else:
            faults = schedule(cfg.seed, self.topology.nodes, cfg.duration_s, cfg.nemeses)
        (self.dir / "run.json").write_text(
            json.dumps({**asdict(cfg), "out_dir": str(cfg.out_dir), "repo": str(cfg.repo),
                        "schedule": [asdict(f) for f in faults]}, indent=2),
            encoding="utf-8",
        )  # fmt: skip
        self.compose_file.write_text(render(self.topology), encoding="utf-8")
        verdict: dict[str, Any] = {}
        try:
            if cfg.build:
                self.say(f"building {IMAGE}")
                await docker("build", "-q", "-t", IMAGE, str(cfg.repo))
            await self.compose("down", "-v", "--remove-orphans", check=False)
            self.say(f"starting {len(self.topology.nodes)} nodes + toxiproxy ({cfg.write_mode} mode)")
            await self.compose("up", "-d")
            await self.toxiproxy.wait_ready()
            await self.toxiproxy.create(self.topology.proxies())
            tracker = PrimaryTracker(self.endpoints)
            await self.wait_for_primary(tracker, 90)
            if cfg.preflight:
                await self.preflight(tracker)
            verdict = await self.workload(tracker, faults)
        except Exception as exc:  # report what happened, then clean up
            self.say(f"run failed: {exc!r}")
            verdict = {"status": "error", "error": repr(exc)}
        finally:
            await self.collect_logs()
            if not cfg.keep:
                await self.compose("down", "-v", "--remove-orphans", check=False)
        verdict.update(await self.metadata())
        (self.dir / "verdict.json").write_text(json.dumps(verdict, indent=2), encoding="utf-8")
        self.say(f"verdict: {verdict['status']} -> {self.dir}")
        return EXIT_CODES.get(verdict["status"], EXIT_INFRA)

    async def wait_for_primary(self, tracker: PrimaryTracker, timeout_s: float) -> str:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            await tracker.poll_once()
            if tracker.primary and all(tracker.roles.values()):
                return tracker.primary
            await asyncio.sleep(0.5)
        raise TimeoutError(f"no write-accepting primary within {timeout_s:.0f} s: {tracker.roles}")

    async def preflight(self, tracker: PrimaryTracker) -> None:
        """Check that the proxies really carry the cluster's traffic: cut one replica
        off and wait until the primary reports it unreachable, then heal."""
        primary = await self.wait_for_primary(tracker, 30)
        victim = next(n for n in reversed(self.topology.nodes) if n != primary)
        endpoint = next(e for e in self.endpoints if e.node == primary)

        async def status() -> str | None:
            report = await request_json(endpoint, "STALENESS", timeout_s=5)
            entry = next((e for e in (report or {}).get("nodes", []) if e.get("node_id") == victim), None)
            return entry.get("status") if entry else None

        for a, b in self.topology.links():
            if victim in (a, b):
                await self.toxiproxy.blackhole(self.topology.proxy_name(a, b))
        try:
            await self.until(lambda: status(), lambda s: s == "UNREACHABLE", 20, f"{victim} unreachable")
        finally:
            await self.toxiproxy.reset()
        await self.until(lambda: status(), lambda s: s not in (None, "UNREACHABLE"), 30, f"{victim} back")
        await self.wait_for_primary(tracker, 60)
        self.notes.append(f"preflight: cutting {victim}'s links made it UNREACHABLE from {primary}; healed")
        self.say(self.notes[-1])

    async def until(self, probe, accept, timeout_s: float, what: str) -> None:
        deadline = time.monotonic() + timeout_s
        last = None
        while time.monotonic() < deadline:
            last = await probe()
            if accept(last):
                return
            await asyncio.sleep(0.5)
        raise TimeoutError(f"preflight: {what} not seen within {timeout_s:.0f} s (last: {last})")

    async def workload(self, tracker: PrimaryTracker, faults) -> dict[str, Any]:
        cfg = self.config
        history_path = self.dir / "history.jsonl"
        stop, nemesis_stop = asyncio.Event(), asyncio.Event()
        with HistoryRecorder(history_path) as recorder:
            nemesis = Nemesis(
                self.topology, self.toxiproxy, self.dir / "timeline.jsonl", lambda: tracker.primary
            )
            workload = Workload(
                self.endpoints, recorder, tracker, random.Random(cfg.seed),
                clients=cfg.clients, keys=cfg.keys, reads=cfg.reads, sessions=cfg.sessions,
            )  # fmt: skip
            self.say(f"workload: {cfg.clients} clients, {cfg.keys} keys, {cfg.duration_s:.0f} s, "
                     f"{len(faults)} faults ({', '.join(f.kind for f in faults) or 'none'})")  # fmt: skip
            started = time.monotonic_ns()
            tasks = [
                asyncio.create_task(tracker.run(stop)),
                asyncio.create_task(workload.run(stop)),
                asyncio.create_task(nemesis.run(faults, started, nemesis_stop)),
                asyncio.create_task(self.sample_resources(stop)),
            ]
            try:
                await asyncio.sleep(cfg.duration_s)
            finally:
                nemesis_stop.set()
                await tasks[2]  # heals everything
                await asyncio.sleep(min(COOLDOWN_S, 5))
                stop.set()
                await asyncio.gather(*tasks, return_exceptions=True)
            await self.final_reads(recorder, tracker)
            records = list(recorder.records)
        self.say(f"history: {counts(records)}; checking")
        verdict = check(
            load_jsonl(str(history_path)), budget_s=cfg.budget_s, quorum_error_as=cfg.quorum_error_as
        )
        (self.dir / "verdict.txt").write_text(render_verdict(verdict) + "\n", encoding="utf-8")
        print(render_verdict(verdict))
        return {
            **verdict_json(verdict),
            "operations": counts(records),
            "sessions": workload.stats,
            "faults": nemesis.events,
        }

    async def final_reads(self, recorder: HistoryRecorder, tracker: PrimaryTracker) -> None:
        """After healing, read every key once from the primary: lost writes show up."""
        try:
            primary = await self.wait_for_primary(tracker, 60)
        except TimeoutError:
            self.notes.append("no primary after healing: final reads skipped")
            return
        endpoint = next(e for e in self.endpoints if e.node == primary)
        client = RecordingClient("final", endpoint.host, endpoint.port, recorder, timeout_s=5)
        for i in range(self.config.keys):
            await client.get(f"k{i}")
        await client.close()

    async def sample_resources(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            out = await docker("stats", "--no-stream", "--format", "{{json .}}", check=False)
            for line in out.splitlines():
                try:
                    stat = json.loads(line)
                except ValueError:
                    continue
                name = stat.get("Name", "")
                if not name.startswith(self.topology.project):
                    continue
                peak = self.peaks.setdefault(name, {"cpu_percent": 0.0, "memory_mib": 0.0})
                peak["cpu_percent"] = max(peak["cpu_percent"], _percent(stat.get("CPUPerc", "0%")))
                peak["memory_mib"] = max(peak["memory_mib"], _mib(stat.get("MemUsage", "0MiB").split("/")[0]))
            try:
                await asyncio.wait_for(stop.wait(), 2.0)
            except TimeoutError:
                pass

    async def collect_logs(self) -> None:
        for node in [*self.topology.nodes, "toxiproxy"]:
            name = f"{self.topology.project}-{node}"
            text = await docker("logs", "--timestamps", name, check=False)
            (self.dir / "logs" / f"{node}.log").write_text(text, encoding="utf-8")

    async def metadata(self) -> dict[str, Any]:
        cfg = self.config
        image = (await docker("image", "inspect", "-f", "{{.Id}}", IMAGE, check=False)).strip()
        server = (await docker("version", "--format", "{{.Server.Version}}", check=False)).strip()
        return {
            "run": {
                "seed": cfg.seed, "nodes": cfg.nodes, "duration_s": cfg.duration_s,
                "write_mode": cfg.write_mode, "nemeses": cfg.nemeses, "stress": cfg.stress, "stress_shape": cfg.stress_shape, "clients": cfg.clients,
                "keys": cfg.keys, "reads": cfg.reads, "directory": str(self.dir),
                "sessions": cfg.sessions, "node_args": cfg.node_args(),
                "seed_reproduces": "the fault schedule and the operation mix, not the outcome",
            },
            "notes": self.notes,
            "host": {
                "platform": platform.platform(), "machine": platform.machine(),
                "python": sys.version.split()[0], "cpus": os.cpu_count(),
            },
            "containers": {"image": IMAGE, "image_id": image, "toxiproxy_image": TOXIPROXY_IMAGE,
                           "docker_server": server, "peak": self.peaks},
        }  # fmt: skip


def _percent(text: str) -> float:
    try:
        return float(text.strip().rstrip("%"))
    except ValueError:
        return 0.0


_UNITS = {"b": 1 / 2**20, "kib": 1 / 1024, "kb": 1 / 1024, "mib": 1, "mb": 1, "gib": 1024, "gb": 1024}


def _mib(text: str) -> float:
    match = re.match(r"\s*([\d.]+)\s*([a-zA-Z]+)", text)
    if not match:
        return 0.0
    return float(match.group(1)) * _UNITS.get(match.group(2).lower(), 0.0)
