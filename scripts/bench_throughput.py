"""P9 throughput benchmark: offered-rate sweeps on a local process cluster.

    python scripts/bench_throughput.py sweep --workload writes --nodes 3 --value-size 100
    python scripts/bench_throughput.py sweep --workload mixed --sessions --reads followers
    python scripts/bench_throughput.py matrix                # the milestone-1 matrix, resumable
    python scripts/bench_throughput.py closed --clients 1 16 64
    python scripts/bench_throughput.py overhead --rate 150   # wrappers on/off, py-spy on/off
    python scripts/bench_throughput.py profile --rate 200    # py-spy on the leader and a follower
    python scripts/bench_throughput.py report artifacts/bench/p9/matrix.json

Every run starts a fresh cluster of ``scripts/bench_node.py`` processes (Raft, data
directories, the chosen write mode and fsync policy), preloads the key space, and
drives it with ``scripts/bench_load.py`` workers in their own processes.

A sweep raises the offered rate by ``--factor`` per step (open loop: requests are sent
at the offered rate whatever the replies do; latency from the scheduled send time).
Each step has a warm-up and a measured window and reports achieved throughput,
p50/p99/p99.9 latency, errors, and the nodes' counters per acknowledged write. The
sweep stops two steps after the cluster falls behind; the saturation point is the
highest offered rate at which achieved >= 95% of offered and p99 <= 5 x the first
step's p99 (``bench_stats.saturation_point``).

Noise: before each sweep the machine must be quiet (at most 2.5 busy cores for 3 s,
waiting up to 60 s; this machine idles at 1.3-2.3, mostly system time). During a step,
busy cores not used by the nodes or the generator count as background; a step whose
background exceeds the pre-sweep level by more than 1.5 cores is noted and run again
once.

Results: ``artifacts/bench/p9/<name>.json`` and ``.md``. All numbers come from one
machine running every node and the generator; they are relative, not absolute.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import subprocess
import sys
import time
import zlib
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bench_cluster as bc  # noqa: E402
import bench_stats as stats  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "artifacts" / "bench" / "p9"
LOAD_SCRIPT = ROOT / "scripts" / "bench_load.py"
KEYSPACE = 1000


@dataclass(frozen=True)
class Config:
    workload: str = "writes"  # writes | mixed (90% GET / 10% SET)
    sessions: bool = False
    value_size: int = 100
    nodes: int = 3
    mode: str = "quorum"
    fsync: str = "always"
    reads: str = "leader"  # leader | followers (GETs spread over the followers: ReadIndex)

    @property
    def read_fraction(self) -> float:
        return 0.9 if self.workload == "mixed" else 0.0

    def label(self) -> str:
        parts = [self.workload, f"{self.value_size}B", f"{self.nodes}n", self.mode, f"fsync-{self.fsync}"]
        parts.append("sessions" if self.sessions else "no-sessions")
        if self.workload == "mixed":
            parts.append(f"reads-{self.reads}")
        return " ".join(parts)

    def start_rate(self) -> float:
        if self.workload == "mixed":
            return 200.0
        return 100.0 if self.mode == "async" or self.fsync != "always" else 50.0


@dataclass
class Timing:
    warmup_s: float = 3.0
    duration_s: float = 15.0
    factor: float = 1.4
    max_steps: int = 18
    quiet_cores: float = 2.5  # this machine idles at 1.3-2.3 busy cores (mostly system time)
    noise_cores: float = 1.5  # background during a step above the pre-sweep level
    gen_procs: int = 0  # 0: one per 2,000 requests/s, at least 1, at most 4


def _gen_procs(timing: Timing, rate: float) -> int:
    return timing.gen_procs or max(1, min(4, math.ceil(rate / 2000)))


async def wait_quiet(timing: Timing) -> float:
    """Busy cores before a run; waits up to 60 s for the machine to go quiet."""
    deadline = time.monotonic() + 60
    while True:
        busy = await asyncio.to_thread(bc.background_cores, 3.0)
        if busy <= timing.quiet_cores or time.monotonic() > deadline:
            if busy > timing.quiet_cores:
                print(f"  note: machine still busy ({busy} cores) after 60 s; running anyway", flush=True)
            return busy
        print(f"  machine busy ({busy} cores in use); waiting", flush=True)


async def preload(cluster: bc.Cluster, leader: str, value_size: int) -> None:
    value = "v" * value_size
    port = cluster.tcp[leader]

    async def loader(part: int) -> None:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            for key in range(part, KEYSPACE, 32):
                writer.write(bc.encode("SET", f"key:{key}", value))
                await writer.drain()
                line = await asyncio.wait_for(reader.readline(), 10)
                if not line.startswith(b"+OK"):
                    raise RuntimeError(f"preload SET failed: {line!r}")
        finally:
            writer.close()

    await asyncio.gather(*(loader(i) for i in range(32)))


async def current_leader(cluster: bc.Cluster, timeout: float = 15.0) -> str:
    return await cluster.wait_leader(timeout)


def _ports(cluster: bc.Cluster, leader: str, cfg: Config) -> tuple[int, list[int]]:
    if cfg.reads == "followers":
        return cluster.tcp[leader], [cluster.tcp[n] for n in cluster.names if n != leader]
    return cluster.tcp[leader], [cluster.tcp[leader]]


async def run_load(
    cluster: bc.Cluster, leader: str, cfg: Config, timing: Timing, *, rate: float = 0.0, clients: int = 0,
    tag: str = "step",
) -> dict[str, Any]:  # fmt: skip
    """One measured step: generator workers, then node counters for the same window."""
    write_port, read_ports = _ports(cluster, leader, cfg)
    procs = _gen_procs(timing, rate) if rate else 1
    start_at = time.time() + 2.0 + (1.0 if cfg.sessions else 0.0)
    work = cluster.run_dir / "load"
    work.mkdir(exist_ok=True)
    running = []
    # MINIREDIS_BENCH_GEN_OUTSTANDING: the generator's outstanding requests in all (one per
    # connection), default 512 per process; raise it so the generator, not the server, is
    # never what bounds the backlog (admission-control runs).
    total = int(os.environ.get("MINIREDIS_BENCH_GEN_OUTSTANDING", "0"))
    gen_connections = math.ceil(total / procs) if total else 512
    for k in range(procs):
        spec = {
            "mode": "open" if rate else "closed",
            "rate": rate / procs if rate else 0.0,
            "clients": clients,
            "phase": k / procs,
            "start_at": start_at,
            "warmup_s": timing.warmup_s,
            "duration_s": timing.duration_s,
            "read_fraction": cfg.read_fraction,
            "value_size": cfg.value_size,
            "sessions": cfg.sessions,
            "keyspace": KEYSPACE,
            "write_port": write_port,
            "read_ports": read_ports,
            "max_connections": gen_connections,
            "max_inflight": max(4000, 2 * gen_connections),
            "prefill_connections": max(8, min(128, int((rate / procs) * 0.05))) if rate else 0,
            "seed": zlib.crc32(f"{tag}-{k}-{rate}-{clients}".encode()),
        }
        spec_path, result_path = work / f"{tag}-{k}.spec.json", work / f"{tag}-{k}.result.json"
        spec_path.write_text(json.dumps(spec), encoding="utf-8")
        running.append((launch_worker(spec_path, result_path), result_path))
    window_start = start_at + timing.warmup_s
    window_end = window_start + timing.duration_s
    await asyncio.sleep(max(0.0, window_start - time.time()))
    machine = bc.MachineCpu()
    await asyncio.sleep(max(0.0, window_end - time.time()))
    busy_cores = machine.busy_cores()
    results = []
    for proc, path in running:
        code = await asyncio.to_thread(proc.wait)
        if code != 0:
            raise RuntimeError(f"load worker exited with {code}")
        results.append(json.loads(path.read_text(encoding="utf-8")))
        path.unlink()
    await asyncio.sleep(1.2)  # the nodes' next per-second record closes the window
    records = [r for res in results for r in res["records"]]
    errors: dict[str, int] = {}
    for res in results:
        for k, v in res["errors"].items():
            errors[k] = errors.get(k, 0) + v
    summary = stats.summarize_requests(records, (0.0, timing.duration_s), sum(r["shed"] for r in results))
    nodes = {
        name: bc.node_window(cluster.stats_path(name), window_start, window_end) for name in cluster.names
    }
    follower = next(n for n in cluster.names if n != leader)
    ours = sum((w or {}).get("cpu_percent") or 0.0 for w in nodes.values()) / 100.0
    gen_cpu = sum(r["cpu_s"] for r in results) / (timing.warmup_s + timing.duration_s)
    step = {
        "offered_per_s": rate or None,
        "clients": clients or None,
        "window": [round(window_start, 3), round(window_end, 3)],  # wall clock, to match other logs
        **summary,
        "errors_by_reply": errors,
        "generator": {
            "processes": procs,
            "connections": sum(r["connections"] for r in results),
            "lag_ms_p99": max((r["gen_lag_ms_p99"] or 0.0) for r in results),
            "lag_ms_max": max((r["gen_lag_ms_max"] or 0.0) for r in results),
            "cpu_cores": round(gen_cpu, 2),
        },
        "machine": {
            "busy_cores": busy_cores,
            "ours_cores": round(ours + gen_cpu, 2),
            "background_cores": round(max(0.0, busy_cores - ours - gen_cpu), 2),
        },
        "leader": leader,
        "leader_stats": derive(nodes.get(leader)),
        "follower_stats": derive(nodes.get(follower)),
        "all_nodes_cpu_percent": {n: (w or {}).get("cpu_percent") for n, w in nodes.items()},
    }
    return step


def launch_worker(spec_path: Path, result_path: Path) -> subprocess.Popen[bytes]:
    return subprocess.Popen([sys.executable, str(LOAD_SCRIPT), str(spec_path), str(result_path)])


def derive(window: dict[str, Any] | None) -> dict[str, Any] | None:
    """Per-write ratios and distributions from one node's window."""
    if window is None:
        return None
    c = window["counters"]
    writes = c.get("commit_ok", 0) or 0
    nonempty = c.get("append_sent", 0) - c.get("append_sent_empty", 0)

    def per_write(key: str) -> float | None:
        return round(c.get(key, 0) / writes, 3) if writes else None

    gc_by_gen: dict[int, list[float]] = {0: [], 1: [], 2: []}
    for generation, ms in window["gc_ms"]:
        gc_by_gen.setdefault(int(generation), []).append(ms / 1000.0)
    return {
        "cpu_percent": window["cpu_percent"],
        "acked_writes": writes,
        "commits": c.get("commits", 0),
        "per_write": {
            "append_entries_sent": per_write("append_sent"),
            "append_entries_received": per_write("append_recv"),
            "fsyncs": per_write("fsyncs"),
            "commit_lock_acquires": round(c.get("commit_lock_acquires", 0) / c["commits"], 3) if c.get("commits") else None,
            "apply_lock_acquires": per_write("apply_lock_acquires"),
            "proposals": per_write("proposals"),
        },
        "entries_per_append_entries": round(c.get("append_sent_entries", 0) / nonempty, 3) if nonempty > 0 else None,
        "empty_append_entries": c.get("append_sent_empty", 0),
        "bytes_per_append_entries": round(c.get("append_sent_bytes", 0) / c["append_sent"], 1) if c.get("append_sent") else None,
        "append_entries_received": c.get("append_recv", 0),
        "entries_per_received_append": round(c.get("append_recv_entries", 0) / c["append_recv"], 3) if c.get("append_recv") else None,
        "fsyncs": c.get("fsyncs", 0),
        "fsync_ms_mean": round(1000 * c["fsync_s"] / c["fsyncs"], 3) if c.get("fsyncs") else None,
        "commit_ms_mean": round(1000 * c["commit_s"] / c["commits"], 3) if c.get("commits") else None,
        "quorum_wait_ms": stats.distribution([x / 1000 for x in window["quorum_wait_ms"]]),
        "lock_wait_ms": stats.distribution([x / 1000 for x in window["lock_wait_ms"]]),
        "durable_wait_ms_mean": round(1000 * c["durable_wait_s"] / c["durable_waits"], 3) if c.get("durable_waits") else None,
        "loop_lag_ms": stats.distribution([x / 1000 for x in window["lag_ms"]]),
        "loop_lag_over_50ms": sum(1 for x in window["lag_ms"] if x > 50),
        "writes_in_flight": {
            "mean": round(sum(window["in_flight"]) / len(window["in_flight"]), 1) if window["in_flight"] else None,
            "max": max(window["in_flight"], default=None),
        },
        "gc_pauses_ms": {f"gen{g}": stats.distribution(v) for g, v in gc_by_gen.items()},
        "gc_ms_per_s": round(1000 * c.get("gc_s", 0) / window["seconds"], 3) if window["seconds"] else None,
        "read_index_served": c.get("read_index_served", 0),
        "read_index_lease_share": round(c["read_index_lease"] / c["read_index_served"], 3) if c.get("read_index_served") else None,
        "read_index_ms": stats.distribution([x / 1000 for x in window.get("read_index_ms", [])]),
        "follower_read_index": c.get("follower_read_index", 0),
        "follower_read_index_failed": c.get("follower_read_index_failed", 0),
        "follower_read_index_ms": stats.distribution([x / 1000 for x in window.get("follower_read_index_ms", [])]),
    }  # fmt: skip


def as_step(s: dict[str, Any]) -> stats.Step:
    return stats.Step(
        offered=s["offered_per_s"], achieved=s["achieved_per_s"], p50_ms=s["latency_ms"]["p50"],
        p99_ms=s["latency_ms"]["p99"], error_rate=s["error_rate"],
    )  # fmt: skip


async def measured_step(
    cluster: bc.Cluster, cfg: Config, timing: Timing, rate: float, tag: str, baseline: float
) -> dict[str, Any]:
    leader = await current_leader(cluster)
    step = await run_load(cluster, leader, cfg, timing, rate=rate, tag=tag)
    if step["machine"]["background_cores"] > baseline + timing.noise_cores:
        print(
            f"    noisy ({step['machine']['background_cores']} background cores): running the step again",
            flush=True,
        )
        await wait_quiet(timing)
        leader = await current_leader(cluster)
        again = await run_load(cluster, leader, cfg, timing, rate=rate, tag=tag + "-rerun")
        again["rerun_after_noise"] = step["machine"]
        step = again
        step["noisy"] = step["machine"]["background_cores"] > baseline + timing.noise_cores
    if step["leader"] != leader:
        step["leader_changed"] = True
    return step


async def with_cluster(
    cfg: Config, run_dir: Path, instrument: bool = True, src: str | None = None
) -> tuple[bc.Cluster, str]:
    cluster = bc.Cluster(
        cfg.nodes, run_dir, write_mode=cfg.mode, fsync=cfg.fsync, instrument=instrument, src=src
    )
    try:
        leader = await cluster.start()
        if src is not None:
            wrong = {n: p for n, p in cluster.loaded_from().items() if not Path(p).is_relative_to(Path(src))}
            if wrong:
                raise RuntimeError(f"nodes did not load miniredis from {src}: {wrong}")
        await preload(cluster, leader, cfg.value_size)
    except BaseException:
        await cluster.stop()
        raise
    return cluster, leader


async def sweep(
    cfg: Config,
    timing: Timing,
    run_dir: Path,
    start_rate: float | None = None,
    src: str | None = None,
    fixed_steps: int | None = None,
) -> dict[str, Any]:
    """Raise the offered rate until the stop rule (or exactly *fixed_steps* steps: A/B runs,
    so both sides see the same rates)."""
    print(f"sweep: {cfg.label()}" + (f" (src {src})" if src else ""), flush=True)
    background = await wait_quiet(timing)
    cluster, leader = await with_cluster(cfg, run_dir, src=src)
    steps: list[dict[str, Any]] = []
    started = time.time()
    try:
        rate = start_rate or cfg.start_rate()
        while len(steps) < (fixed_steps or timing.max_steps):
            step = await measured_step(cluster, cfg, timing, rate, f"r{rate:.0f}", background)
            steps.append(step)
            ls = step["leader_stats"] or {}
            print(
                f"  offered {rate:8.1f}/s  achieved {step['achieved_per_s']:8.1f}/s  p50 {step['latency_ms']['p50']} ms"
                f"  p99 {step['latency_ms']['p99']} ms  p99.9 {step['latency_ms']['p99.9']} ms  err {step['error_rate']:.2%}"
                f"  leader cpu {ls.get('cpu_percent')}%  bg {step['machine']['background_cores']}",
                flush=True,
            )
            if fixed_steps is None and stats.should_stop([as_step(s) for s in steps]):
                break
            rate = round(rate * timing.factor, 1)
    except (TimeoutError, RuntimeError) as exc:
        await cluster.stop()
        raise RuntimeError(f"{exc}; node exits: {cluster.exits}") from exc
    except BaseException:
        await cluster.stop()
        raise
    await cluster.stop()
    return {
        "config": asdict(cfg),
        "label": cfg.label(),
        "node_exits": cluster.exits,
        "timing": asdict(timing),
        "background_cores_before": background,
        "started": started,
        "steps": steps,
        "saturation": stats.saturation_point([as_step(s) for s in steps]),
    }


async def ab(
    cfg: Config,
    timing: Timing,
    run_dir: Path,
    sides: dict[str, str],
    repeats: int,
    start_rate: float | None,
    steps: int = 5,
) -> dict[str, Any]:
    """The M2 measuring rule: the same sweep on two source trees, interleaved A, B, A, B...
    (fresh clusters), compared by ceiling (the highest achieved rate), with the spread.
    Every run offers the same *steps* rates (no stop rule: where a sweep stops would
    decide its ceiling). A run whose cluster fails to start is retried once."""
    runs: list[dict[str, Any]] = []
    for i in range(repeats):
        for side, src in sides.items():
            print(f"ab {i + 1}/{repeats}: side {side}", flush=True)
            try:
                result = await sweep(
                    cfg, timing, run_dir / f"{side}{i}", start_rate, src=src, fixed_steps=steps
                )
            except (TimeoutError, RuntimeError) as exc:
                print(f"  failed ({exc}); retrying once", flush=True)
                result = await sweep(
                    cfg, timing, run_dir / f"{side}{i}r", start_rate, src=src, fixed_steps=steps
                )
            runs.append({"side": side, "round": i, "src": src, **_ceiling(result), "steps": _steps(result)})
    summary = {}
    for side in sides:
        summary[side] = {
            key: _spread(sorted(r[key] for r in runs if r["side"] == side))
            for key in ("ceiling", "write_ceiling")
        }
    return {
        "config": asdict(cfg),
        "label": cfg.label() + " A/B",
        "sides": sides,
        "runs": runs,
        "summary": summary,
    }


def _spread(values: list[float]) -> dict[str, Any]:
    median = values[len(values) // 2]
    spread = round(100.0 * (values[-1] - values[0]) / median, 1) if median else None
    return {"values": values, "median": median, "spread_percent": spread}


def _steps(result: dict[str, Any]) -> list[dict[str, Any]]:
    """Every step of a sweep, in brief (the ceiling alone hides where and how it broke)."""
    return [
        {
            "offered": s["offered_per_s"],
            "achieved": s["achieved_per_s"],
            "writes": s.get("achieved_writes_per_s"),
            "error_rate": s.get("error_rate"),
            "goodput_1s": s.get("goodput_1s_per_s"),  # successes within 1 s of their schedule, /s
            "goodput_500ms": s.get("goodput_500ms_per_s"),
            "errors_by_reply": s.get("errors_by_reply"),
            "p50_ms": s["latency_ms"].get("p50"),
            "p99_ms": s["latency_ms"].get("p99"),
            "leader_cpu_percent": (s["leader_stats"] or {}).get("cpu_percent"),
            "entries_per_append_entries": (s["leader_stats"] or {}).get("entries_per_append_entries"),
            "per_write": (s["leader_stats"] or {}).get("per_write"),
            "background_cores": s["machine"]["background_cores"],
        }
        for s in result["steps"]
    ]


def _ceiling(result: dict[str, Any]) -> dict[str, Any]:
    """A sweep's ceiling (and its write ceiling) and what the step that reached it cost."""
    top = max(result["steps"], key=lambda s: s["achieved_per_s"])
    ls = top["leader_stats"] or {}
    return {
        "ceiling": top["achieved_per_s"],
        "write_ceiling": max(s.get("achieved_writes_per_s", 0.0) for s in result["steps"]),
        "at_offered": top["offered_per_s"],
        "p99_ms": top["latency_ms"]["p99"],
        "leader_cpu_percent": ls.get("cpu_percent"),
        "per_write": ls.get("per_write"),
        "entries_per_append_entries": ls.get("entries_per_append_entries"),
        "background_cores": top["machine"]["background_cores"],
        "node_exits": result["node_exits"],
    }


def ab_markdown(doc: dict[str, Any]) -> str:
    lines = [f"# {doc['label']}", ""]
    lines += ["| Side | Source | Measure | Values (/s) | Median | Spread |", "|---|---|---|---|---|---|"]
    for side, s in doc["summary"].items():
        for key in ("ceiling", "write_ceiling"):
            v = s[key]
            values = ", ".join(f"{c:g}" for c in v["values"])
            lines.append(
                f"| {side} | `{doc['sides'][side]}` | {key} | {values} | {v['median']:g} | {v['spread_percent']}% |"
            )
    lines += [
        "",
        "| Run | Side | Ceiling | Write ceiling | p99 ms | Leader CPU % | Entries/AE | Background cores |",
    ]
    lines += ["|---|---|---|---|---|---|---|---|"]
    for i, r in enumerate(doc["runs"]):
        lines.append(
            f"| {i + 1} | {r['side']} | {r['ceiling']:g} | {r['write_ceiling']:g} | {r['p99_ms']} | "
            f"{r['leader_cpu_percent']} | {r['entries_per_append_entries']} | {r['background_cores']} |"
        )
    return "\n".join(lines) + "\n"


async def closed(cfg: Config, timing: Timing, run_dir: Path, clients: list[int]) -> dict[str, Any]:
    print(f"closed loop: {cfg.label()}", flush=True)
    await wait_quiet(timing)
    cluster, leader = await with_cluster(cfg, run_dir)
    steps = []
    try:
        for count in clients:
            leader = await current_leader(cluster)
            step = await run_load(cluster, leader, cfg, timing, clients=count, tag=f"c{count}")
            steps.append(step)
            print(
                f"  clients {count:4d}  achieved {step['achieved_per_s']:8.1f}/s  p50 {step['latency_ms']['p50']} ms"
                f"  p99 {step['latency_ms']['p99']} ms",
                flush=True,
            )
    finally:
        await cluster.stop()
    return {
        "config": asdict(cfg),
        "label": cfg.label() + " closed loop",
        "timing": asdict(timing),
        "steps": steps,
    }


# ── overhead and profiling ────────────────────────────────────────────


def pyspy_exe() -> str:
    exe = Path(sys.executable).with_name("py-spy.exe" if sys.platform == "win32" else "py-spy")
    return str(exe) if exe.exists() else "py-spy"


def start_pyspy(
    pid: int, out: Path, seconds: float, fmt: str, native: bool = False
) -> subprocess.Popen[bytes]:
    args = [pyspy_exe(), "record", "--pid", str(pid), "--duration", str(int(seconds)), "--rate", "100",
            "--format", fmt, "--threads", "-o", str(out)]  # fmt: skip
    # Default: Python frames only, sampled without pausing the target (--nonblocking).
    # --native (gRPC's C core, GC) needs py-spy's blocking mode, which pauses the target
    # for every sample: at 100 Hz that cut a leader from ~210 to ~23 writes/s (P9 M1).
    args.append("--native" if native else "--nonblocking")
    return subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


async def overhead(
    cfg: Config,
    timing: Timing,
    run_dir: Path,
    rate: float,
    rounds: int,
    *,
    wrappers: bool = True,
    native: bool = False,
) -> dict[str, Any]:
    """The same rate with and without the bench_node wrappers (fresh clusters, order
    ABBA...), then with and without py-spy attached to the leader and a follower."""
    results: dict[str, list[dict[str, Any]]] = {"wrappers": [], "plain": [], "py-spy": [], "no py-spy": []}
    order = []
    for r in range(rounds if wrappers else 0):
        order += [True, False] if r % 2 == 0 else [False, True]
    for i, instrument in enumerate(order):
        name = "wrappers" if instrument else "plain"
        print(f"overhead {i + 1}/{len(order)}: {name}", flush=True)
        await wait_quiet(timing)
        cluster, leader = await with_cluster(cfg, run_dir / f"o{i}-{name}", instrument=instrument)
        try:
            step = await run_load(cluster, leader, cfg, timing, rate=rate, tag=f"o{i}")
        finally:
            await cluster.stop()
        results[name].append(_brief(step))
        print(
            f"  achieved {step['achieved_per_s']}/s p50 {step['latency_ms']['p50']} p99 {step['latency_ms']['p99']}",
            flush=True,
        )
    await wait_quiet(timing)
    cluster, leader = await with_cluster(cfg, run_dir / "o-pyspy")
    try:
        for i in range(2 * rounds):
            attach = i % 2 == 1 if (i // 2) % 2 == 0 else i % 2 == 0
            leader = await current_leader(cluster)
            spies = []
            if attach:
                pids = cluster.pids()
                follower = next(n for n in cluster.names if n != leader)
                seconds = timing.warmup_s + timing.duration_s + 3
                spies = [
                    start_pyspy(pids[n], run_dir / f"o-spy-{i}-{n}.txt", seconds, "raw", native)
                    for n in (leader, follower)
                ]
            step = await run_load(cluster, leader, cfg, timing, rate=rate, tag=f"s{i}")
            for spy in spies:
                _, err = await asyncio.to_thread(spy.communicate)
                if spy.returncode:
                    raise RuntimeError(f"py-spy failed: {err.decode(errors='replace')[-300:]}")
            results["py-spy" if attach else "no py-spy"].append(_brief(step))
            print(
                f"  py-spy {'on ' if attach else 'off'} achieved {step['achieved_per_s']}/s p99 {step['latency_ms']['p99']}",
                flush=True,
            )
    finally:
        await cluster.stop()
    return {
        "config": asdict(cfg),
        "label": cfg.label() + f" overhead at {rate:g}/s",
        "rate": rate,
        "py_spy_native": native,
        "results": results,
    }


def _brief(step: dict[str, Any]) -> dict[str, Any]:
    ls = step["leader_stats"] or {}
    return {
        "achieved_per_s": step["achieved_per_s"],
        "latency_ms": step["latency_ms"],
        "error_rate": step["error_rate"],
        "leader_cpu_percent": step["all_nodes_cpu_percent"].get(step["leader"]),
        "loop_lag_ms": ls.get("loop_lag_ms"),
        "background_cores": step["machine"]["background_cores"],
    }


async def profile(
    cfg: Config, timing: Timing, run_dir: Path, rate: float, seconds: float, *, native: bool = False
) -> dict[str, Any]:
    """py-spy on the leader and one follower at *rate*: raw stacks (bucketed here),
    then an SVG flame graph of each in a second window at the same rate."""
    await wait_quiet(timing)
    cluster, leader = await with_cluster(cfg, run_dir)
    long = replace(timing, duration_s=seconds)
    out: dict[str, Any] = {
        "config": asdict(cfg),
        "label": cfg.label() + f" profile at {rate:g}/s",
        "rate": rate,
        "py_spy_native": native,
    }
    try:
        for fmt in ("raw", "flamegraph"):
            leader = await current_leader(cluster)
            follower = next(n for n in cluster.names if n != leader)
            pids = cluster.pids()
            files = {
                n: run_dir
                / f"{n}-{'leader' if n == leader else 'follower'}.{'txt' if fmt == 'raw' else 'svg'}"
                for n in (leader, follower)
            }
            task = asyncio.create_task(run_load(cluster, leader, cfg, long, rate=rate, tag=f"p-{fmt}"))
            await asyncio.sleep(2.0 + (1.0 if cfg.sessions else 0.0) + timing.warmup_s)
            spies = [start_pyspy(pids[n], path, seconds - 1, fmt, native) for n, path in files.items()]
            step = await task
            for spy in spies:
                _, err = await asyncio.to_thread(spy.communicate)
                if spy.returncode:
                    raise RuntimeError(f"py-spy failed: {err.decode(errors='replace')[-300:]}")
            out[fmt] = {"step": step, "files": {n: str(p) for n, p in files.items()}}
            if fmt == "raw":
                out["buckets"] = {}
                for n, path in files.items():
                    samples = stats.parse_raw(path.read_text(encoding="utf-8", errors="replace").splitlines())
                    role = "leader" if n == leader else "follower"
                    out["buckets"][role] = stats.bucket_samples(samples)
                    out["buckets"][role]["inclusive_event_loop"] = stats.inclusive_share(samples, INCLUSIVE)
            print(
                f"  {fmt}: achieved {step['achieved_per_s']}/s p99 {step['latency_ms']['p99']} ms", flush=True
            )
    finally:
        await cluster.stop()
    return out


INCLUSIVE = (
    "handle_connection", "handle_command", "commit (", "_commit_logged", "propose (", "_send_once", "AppendEntries (",
    "_apply", "encode_record", "append (", "read_guard", "ReadIndex", "_dump", "lamport", "tick (", "heartbeat",
)  # fmt: skip


# ── the milestone-1 matrix ────────────────────────────────────────────


def matrix_configs() -> list[tuple[str, Config]]:
    configs: list[tuple[str, Config]] = []
    for nodes in (3, 5):
        for workload in ("writes", "mixed"):
            for sessions in (False, True):
                for size in (100, 4096):
                    configs.append(("quorum", Config(workload, sessions, size, nodes)))
    for nodes in (3, 5):
        for size in (100, 4096):
            configs.append(("async", Config("writes", False, size, nodes, mode="async")))
    configs.append(("fsync-batch", Config("writes", False, 100, 3, fsync="batch")))
    configs.append(("fsync-batch", Config("mixed", False, 100, 3, fsync="batch")))
    configs.append(("follower-reads", Config("mixed", False, 100, 3, reads="followers")))
    for _ in range(2):  # repeats of the headline configurations: run-to-run spread
        configs.append(("repeat", Config("writes", False, 100, 3)))
        configs.append(("repeat", Config("mixed", False, 100, 3)))
    return configs


async def matrix(timing: Timing, path: Path) -> None:
    done = (
        json.loads(path.read_text(encoding="utf-8"))
        if path.exists()
        else {"environment": bc.environment(), "sweeps": []}
    )
    configs = matrix_configs()
    for index, (group, cfg) in enumerate(configs):
        if index < len(done["sweeps"]):
            continue  # resumable: finished sweeps are kept
        run_dir = path.parent / path.stem / f"{index:02d}"
        failures = []
        result: dict[str, Any] | None = None
        for attempt in range(2):  # a failed sweep is kept (with why) and run once more
            try:
                result = await sweep(
                    cfg, timing, run_dir if attempt == 0 else run_dir.with_name(run_dir.name + "-retry")
                )
                break
            except (TimeoutError, RuntimeError) as exc:
                print(f"  sweep failed: {exc}", flush=True)
                failures.append({"attempt": attempt, "error": str(exc)[:2000]})
        if result is None:
            result = {"config": asdict(cfg), "label": cfg.label(), "steps": [], "failed": True,
                      "saturation": stats.saturation_point([])}  # fmt: skip
        result["failures"] = failures
        result["group"] = group
        done["sweeps"].append(result)
        path.write_text(json.dumps(done, indent=1), encoding="utf-8")
        path.with_suffix(".md").write_text(markdown(done), encoding="utf-8")
        print(f"[{index + 1}/{len(configs)}] saved {path}", flush=True)


# ── report ────────────────────────────────────────────────────────────


def _f(value: Any, digits: int = 1) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def markdown(doc: dict[str, Any]) -> str:
    env = doc.get("environment", {})
    lines = ["# P9 throughput benchmark", ""]
    if env:
        lines += [
            f"- Machine: {env.get('cpu')}, {env.get('logical_cpus')} logical CPUs, {env.get('ram_gb')} GB RAM, "
            f"disk {env.get('disk')}; {env.get('os')}; Python {env.get('python')}; git {env.get('git')}",
            "- Every node and the load generator run on this one machine: the numbers are relative, not absolute.",
            "",
        ]
    summary = ["| # | Group | Configuration | Saturation (offered/s) | Achieved there (/s) | Max achieved (/s) | Why it stopped |",
               "|---|---|---|---|---|---|---|"]  # fmt: skip
    for i, s in enumerate(doc.get("sweeps", [])):
        sat = s["saturation"]
        summary.append(
            f"| {i} | {s.get('group', '')} | {s['label']} | {_f(sat['saturation_offered'])} | "
            f"{_f(sat['saturation_achieved'])} | {_f(sat['max_achieved'])} | {sat['reason']} |"
        )
    lines += ["## Saturation", "", *summary, ""]
    for i, s in enumerate(doc.get("sweeps", [])):
        lines += [f"## {i}. {s['label']}", "", *step_table(s["steps"]), ""]
    return "\n".join(lines) + "\n"


def step_table(steps: list[dict[str, Any]]) -> list[str]:
    rows = [
        "| Offered/s | Achieved/s | p50 ms | p99 ms | p99.9 ms | n | Errors | Leader CPU % | AE sent/write | "
        "Leader fsyncs/write | Follower fsyncs/write | Entries/AE | Lock wait p50/p99 ms | Quorum wait p50 ms | "
        "Loop lag p99/max ms | GC gen2 max ms | Background cores | Generator lag p99 ms |",
        "|" + "---|" * 18,
    ]
    for s in steps:
        ls, fs = s.get("leader_stats") or {}, s.get("follower_stats") or {}
        pw, fpw = ls.get("per_write") or {}, fs.get("per_write") or {}
        lock, lag = ls.get("lock_wait_ms") or {}, ls.get("loop_lag_ms") or {}
        gc2 = (ls.get("gc_pauses_ms") or {}).get("gen2") or {}
        rows.append(
            f"| {_f(s['offered_per_s'])} | {_f(s['achieved_per_s'])} | {_f(s['latency_ms']['p50'], 2)} | "
            f"{_f(s['latency_ms']['p99'], 2)} | {_f(s['latency_ms']['p99.9'], 2)} | {s['latency_ms']['n']} | "
            f"{s['error_rate']:.2%} | {_f(ls.get('cpu_percent'))} | {_f(pw.get('append_entries_sent'), 2)} | "
            f"{_f(pw.get('fsyncs'), 2)} | {_f(fpw.get('fsyncs') if fpw.get('fsyncs') is not None else None, 2)} | "
            f"{_f(ls.get('entries_per_append_entries'), 2)} | {_f(lock.get('p50'), 2)}/{_f(lock.get('p99'), 2)} | "
            f"{_f((ls.get('quorum_wait_ms') or {}).get('p50'), 2)} | {_f(lag.get('p99'), 2)}/{_f(lag.get('max'), 1)} | "
            f"{_f(gc2.get('max'), 1)} | {_f(s['machine']['background_cores'], 2)} | "
            f"{_f(s['generator']['lag_ms_p99'], 1)} |"
        )
    return rows


# ── command line ──────────────────────────────────────────────────────


def _config(args: argparse.Namespace) -> Config:
    return Config(
        args.workload, args.sessions, args.value_size, args.nodes, args.mode, args.fsync, args.reads
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("sweep", "closed", "overhead", "profile", "matrix", "ab"):
        p = sub.add_parser(name)
        p.add_argument("--workload", choices=("writes", "mixed"), default="writes")
        p.add_argument("--sessions", action="store_true")
        p.add_argument("--value-size", type=int, default=100)
        p.add_argument("--nodes", type=int, choices=(3, 5), default=3)
        p.add_argument("--mode", choices=("quorum", "async"), default="quorum")
        p.add_argument("--fsync", choices=("always", "batch"), default="always")
        p.add_argument("--reads", choices=("leader", "followers"), default="leader")
        p.add_argument("--warmup", type=float, default=3.0)
        p.add_argument("--duration", type=float, default=15.0)
        p.add_argument("--factor", type=float, default=1.4)
        p.add_argument("--start-rate", type=float)
        p.add_argument("--rate", type=float, default=100.0)
        p.add_argument("--rounds", type=int, default=3)
        p.add_argument("--seconds", type=float, default=30.0)
        p.add_argument("--clients", type=int, nargs="+", default=[1, 16, 64])
        p.add_argument("--gen-procs", type=int, default=0)
        p.add_argument("--name", default=None)
        p.add_argument("--native", action="store_true", help="py-spy --native (blocking: slows the target)")
        p.add_argument("--no-wrapper-rounds", action="store_true", help="overhead: py-spy on/off only")
        p.add_argument("--a-src", help="ab: side A's src/ directory (e.g. a git worktree of the base)")
        p.add_argument("--b-src", default=str(bc.ROOT / "src"), help="ab: side B's src/ (default: this tree)")
        p.add_argument("--repeats", type=int, default=3, help="ab: rounds of A then B")
        p.add_argument("--steps", type=int, default=5, help="ab: offered rates per run (no stop rule)")
        p.add_argument(
            "--fixed-steps", type=int, default=None, help="sweep: exactly this many rates (no stop rule)"
        )
    rep = sub.add_parser("report")
    rep.add_argument("path", type=Path)
    args = parser.parse_args()
    if args.cmd == "report":
        doc = json.loads(args.path.read_text(encoding="utf-8"))
        print(markdown(doc if "sweeps" in doc else {"sweeps": [doc]}))
        return 0
    timing = Timing(
        warmup_s=args.warmup, duration_s=args.duration, factor=args.factor, gen_procs=args.gen_procs
    )
    cfg = _config(args)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")
    name = args.name or f"{args.cmd}-{stamp}"
    path = OUT_DIR / f"{name}.json"
    run_dir = OUT_DIR / name
    if args.cmd == "matrix":
        asyncio.run(matrix(timing, path))
        return 0
    if args.cmd == "ab":
        if not args.a_src:
            parser.error("ab needs --a-src")
        sides = {"A": str(Path(args.a_src).resolve()), "B": str(Path(args.b_src).resolve())}
        doc = {
            "environment": bc.environment(),
            **asyncio.run(ab(cfg, timing, run_dir, sides, args.repeats, args.start_rate, args.steps)),
        }
        path.with_suffix(".md").write_text(ab_markdown(doc), encoding="utf-8")
        path.write_text(json.dumps(doc, indent=1), encoding="utf-8")
        print(ab_markdown(doc))
        print(f"saved {path}")
        return 0
    if args.cmd == "sweep":
        doc: dict[str, Any] = {
            "environment": bc.environment(),
            "sweeps": [
                asyncio.run(sweep(cfg, timing, run_dir, args.start_rate, fixed_steps=args.fixed_steps))
            ],
        }
        path.with_suffix(".md").write_text(markdown(doc), encoding="utf-8")
    elif args.cmd == "closed":
        doc = {"environment": bc.environment(), **asyncio.run(closed(cfg, timing, run_dir, args.clients))}
    elif args.cmd == "overhead":
        doc = {
            "environment": bc.environment(),
            **asyncio.run(
                overhead(
                    cfg,
                    timing,
                    run_dir,
                    args.rate,
                    args.rounds,
                    wrappers=not args.no_wrapper_rounds,
                    native=args.native,
                )
            ),
        }
    else:
        doc = {
            "environment": bc.environment(),
            **asyncio.run(profile(cfg, timing, run_dir, args.rate, args.seconds, native=args.native)),
        }
    path.write_text(json.dumps(doc, indent=1), encoding="utf-8")
    print(f"saved {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
