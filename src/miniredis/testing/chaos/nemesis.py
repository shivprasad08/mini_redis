"""Fault schedule and the nemesis that applies it.

The schedule is a pure function of the seed, the node list, the duration and the
enabled nemeses: the same arguments give the same faults at the same offsets. The
outcome still differs between runs (thread timing, elections), and the target of
``isolate-primary`` and ``pause-primary`` is whichever node is primary when the fault starts.

Faults never overlap: each one is healed before the next starts, and the last is
healed before the cool-down at the end of the run.
"""

from __future__ import annotations

import asyncio
import json
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import IO, Any

from miniredis.testing.chaos.compose import Topology
from miniredis.testing.chaos.toxiproxy import Toxiproxy

NEMESES = ("kill", "pause", "partition", "isolate-primary", "latency", "restart")
# Only in stress_schedule(): adding a kind to NEMESES would change every seeded schedule.
STRESS_KINDS = ("pause-primary", "isolate-primary")
# Only in item_a_schedule(): the primary keeps a link to one follower, all others refuse.
ISOLATE_BUT_ONE = "isolate-primary-but-one"
WARMUP_S = 5.0
COOLDOWN_S = 10.0


@dataclass
class Fault:
    start_s: float  # offset from the start of the workload
    end_s: float  # heal time (== start_s for an instant fault)
    kind: str
    targets: list[str] = field(default_factory=list)
    params: dict[str, Any] = field(default_factory=dict)


def schedule(seed: int, nodes: list[str], duration_s: float, nemeses: list[str]) -> list[Fault]:
    rng = random.Random(seed)
    faults: list[Fault] = []
    t = WARMUP_S
    while nemeses:
        t += rng.uniform(3.0, 8.0)  # quiet period
        kind = rng.choice(nemeses)
        length = 0.0 if kind == "restart" else rng.uniform(5.0, 15.0)
        if t + length > duration_s - COOLDOWN_S:
            break
        fault = Fault(round(t, 3), round(t + length, 3), kind)
        if kind in ("kill", "pause", "restart"):
            fault.targets = [rng.choice(nodes)]
        elif kind == "partition":
            shuffled = rng.sample(nodes, len(nodes))
            minority = shuffled[: (len(nodes) - 1) // 2 or 1]
            fault.targets = sorted(minority)
            fault.params = {"minority": sorted(minority), "majority": sorted(set(nodes) - set(minority))}
        elif kind == "latency":
            latency = rng.choice([50, 100, 200, 400])
            fault.params = {"latency_ms": latency, "jitter_ms": latency // 2}
        faults.append(fault)
        t += length
    return faults


def stress_schedule(seed: int, duration_s: float) -> list[Fault]:
    """The fault shape that triggered item (p) (nightly run 49141811033, seed 2), repeated:
    400 ms +/- 200 ms latency on every link for 18-24 s, a gap of 1-3 s, then the current
    primary paused or isolated for 8-11 s, then 3-5 s to settle. The latency makes elections
    race (probes time out while the primary is alive); removing the primary makes the
    cluster adopt whatever the race's winner had. The latency lasts longer than in the
    original run (12 s) because an election takes 5-15 s to start: with 10-14 s, half of the
    latency faults saw no election at all."""
    rng = random.Random(f"stress-{seed}")
    faults: list[Fault] = []
    t = WARMUP_S
    while True:
        slow_end = t + rng.uniform(18.0, 24.0)
        cut = slow_end + rng.uniform(1.0, 3.0)
        cut_end = cut + rng.uniform(8.0, 11.0)
        kind = rng.choice(STRESS_KINDS)
        if cut_end > duration_s - COOLDOWN_S:
            return faults
        latency = {"latency_ms": 400, "jitter_ms": 200}
        faults.append(Fault(round(t, 3), round(slow_end, 3), "latency", params=latency))
        faults.append(Fault(round(cut, 3), round(cut_end, 3), kind))
        t = cut_end + rng.uniform(3.0, 5.0)


def item_a_schedule(seed: int, duration_s: float) -> list[Fault]:
    """The fault shape of item (a) (a write answered "quorum not reached" was applied),
    repeated: after 4-7 s of quiet, the current primary keeps its links to one follower
    (chosen by the seed) and every other link to or from it refuses connections, for
    6-9 s. Its writes then reach that follower alone and fail their quorum at once (the
    other sends are refused, well inside the client's 1 s timeout), until its lease ends;
    the follower holding those writes has the longest history, so it is elected next.
    Before Raft log replication the follower applied them on receipt."""
    rng = random.Random(f"item-a-{seed}")
    faults: list[Fault] = []
    t = WARMUP_S
    while True:
        t += rng.uniform(4.0, 7.0)
        end = t + rng.uniform(6.0, 9.0)
        if end > duration_s - COOLDOWN_S:
            return faults
        faults.append(Fault(round(t, 3), round(end, 3), ISOLATE_BUT_ONE, params={"partner": rng.random()}))
        t = end


async def docker(*args: str, check: bool = True) -> str:
    proc = await asyncio.create_subprocess_exec(
        "docker", *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
    )
    out, _ = await proc.communicate()
    text = out.decode(errors="replace")
    if check and proc.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed ({proc.returncode}): {text.strip()}")
    return text


class Nemesis:
    def __init__(
        self,
        topology: Topology,
        toxiproxy: Toxiproxy,
        timeline_path: Path,
        current_primary: Callable[[], str | None],
        clock: Callable[[], int] = time.monotonic_ns,
    ) -> None:
        self.topology = topology
        self.toxiproxy = toxiproxy
        self.current_primary = current_primary
        self.clock = clock
        self._timeline: IO[str] = open(timeline_path, "w", encoding="utf-8")  # noqa: SIM115  # closed in run()
        self.events: list[dict[str, Any]] = []

    def log(self, event: str, fault: Fault, **extra: Any) -> None:
        entry = {"ts": self.clock(), "wall": time.time(), "event": event, **asdict(fault), **extra}
        self.events.append(entry)
        self._timeline.write(json.dumps(entry) + "\n")
        self._timeline.flush()

    async def run(self, faults: list[Fault], started_ns: int, stop: asyncio.Event) -> None:
        try:
            for fault in faults:
                if not await self._sleep_until(started_ns, fault.start_s, stop):
                    return
                heal = await self._start(fault)
                if fault.end_s > fault.start_s:
                    await self._sleep_until(started_ns, fault.end_s, stop)
                if heal is not None:
                    await heal()
                    self.log("heal", fault)
        finally:
            await self.heal_everything()
            self._timeline.close()

    async def _sleep_until(self, started_ns: int, offset_s: float, stop: asyncio.Event) -> bool:
        delay = started_ns / 1e9 + offset_s - self.clock() / 1e9
        if delay > 0:
            try:
                await asyncio.wait_for(stop.wait(), delay)
            except TimeoutError:
                return True
        return not stop.is_set()

    async def _start(self, fault: Fault) -> Callable[[], Awaitable[Any]] | None:
        topo, proxy = self.topology, self.toxiproxy
        if fault.kind in STRESS_KINDS:
            primary = self.current_primary()
            fault.targets = [primary] if primary else []
        if fault.kind == ISOLATE_BUT_ONE:
            primary = self.current_primary()
            others = sorted(n for n in topo.nodes if n != primary)
            partner = others[min(int(fault.params["partner"] * len(others)), len(others) - 1)]
            fault.targets = [primary, partner] if primary else []
        self.log("start", fault)
        if fault.kind == "kill":
            name = topo.container(fault.targets[0])
            await docker("kill", name)
            return lambda: docker("start", name)
        if not fault.targets and fault.kind in (*STRESS_KINDS, ISOLATE_BUT_ONE):
            return None  # no primary to hit
        if fault.kind in ("pause", "pause-primary"):
            name = topo.container(fault.targets[0])
            await docker("pause", name)
            return lambda: docker("unpause", name)
        if fault.kind == "restart":
            await docker("restart", "-t", "1", topo.container(fault.targets[0]))
            return None
        if fault.kind in ("partition", "isolate-primary"):
            cut = set(fault.targets)
            for a, b in topo.links():
                if (a in cut) != (b in cut):
                    await proxy.blackhole(topo.proxy_name(a, b))
            return proxy.reset
        if fault.kind == ISOLATE_BUT_ONE:
            primary, partner = fault.targets
            for a, b in topo.links():
                if primary in (a, b) and partner not in (a, b):
                    await proxy.set_enabled(topo.proxy_name(a, b), False)  # refused, not held
            return proxy.reset
        if fault.kind == "latency":
            attributes = {"latency": fault.params["latency_ms"], "jitter": fault.params["jitter_ms"]}
            for a, b in topo.links():
                await proxy.add_toxic(topo.proxy_name(a, b), "latency", "latency", attributes)
            return proxy.reset
        raise ValueError(f"unknown nemesis {fault.kind!r}")

    async def heal_everything(self) -> None:
        """Undo any fault still in place (also after an error or Ctrl-C)."""
        await self.toxiproxy.reset()
        for node in self.topology.nodes:
            name = self.topology.container(node)
            state = (await docker("inspect", "-f", "{{.State.Status}}", name, check=False)).strip()
            if state == "paused":
                await docker("unpause", name, check=False)
            elif state in ("exited", "created"):
                await docker("start", name, check=False)
