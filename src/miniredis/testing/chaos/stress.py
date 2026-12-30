"""``python -m miniredis.testing.chaos.stress``: many chaos runs of one fault shape.

The before/after proofs for item (p) (an election rolls back acknowledged quorum writes)
and item (a) (a write answered "quorum not reached" is applied). ``--shape p`` (default):
3 nodes in quorum mode under ``nemesis.stress_schedule``: link latency with jitter, then
the primary paused or isolated, repeated. ``--shape item-a``: 5 nodes in quorum mode under
``nemesis.item_a_schedule``: the primary keeps one follower and loses every other link. Seeds are consecutive, so the same
command on two commits runs the same schedules. Runs go in parallel, each on its own
networks and container names; use the same ``--parallel`` on both sides of a comparison.

Each run ends as one of:

* ``linearizable``
* ``violation``: not linearizable even if refused quorum writes may have been applied
* ``item (a) only``: not linearizable only because a write answered "quorum not reached"
  was visible; Raft log replication (P5) fixes that, leader election does not
* ``inconclusive``: the checker ran out of its budget
* ``error``: the run itself failed; it says nothing about the cluster

Exit status: 0 every run linearizable or item (a) only, 1 some violation, 2 some run
inconclusive, 3 some run failed (the first that applies, in the order 1, 3, 2).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import IO

from miniredis.testing.chaos.compose import IMAGE
from miniredis.testing.chaos.nemesis import docker
from miniredis.testing.linearizability import load_jsonl
from miniredis.testing.zones import conflicts

LINEARIZABLE, VIOLATION, ITEM_A = "linearizable", "violation", "item (a) only"
INCONCLUSIVE, ERROR = "inconclusive", "error"
OUTCOMES = (LINEARIZABLE, VIOLATION, ITEM_A, INCONCLUSIVE, ERROR)
REPO = Path(__file__).resolve().parents[4]
SHAPE_NODES = {"p": 3, "item-a": 5}


@dataclass
class Outcome:
    seed: int
    outcome: str
    checker: str  # the run's own verdict, refused writes counted as not applied
    conflicts: int = 0  # values the zone test proves inconsistent
    ok_operations: int = 0
    primaries_hit: int = 0  # pause/isolate faults that found a primary
    detail: str = ""
    directory: str = ""
    installs: int = 0  # P7: InstallSnapshots completed (follower log lines)
    session_retries: int = 0  # P6: session writes re-sent after an unknown outcome


def classify(checker: str, found: int, recheck: str | None) -> str:
    """The outcome from the run's verdict, the zone test and (for a violation without a
    conflict) the verdict with refused quorum writes counted as unknown."""
    if checker == LINEARIZABLE:
        return LINEARIZABLE
    if checker not in (VIOLATION, INCONCLUSIVE):
        return ERROR
    if found:
        return VIOLATION
    if checker == INCONCLUSIVE:
        return INCONCLUSIVE
    return {LINEARIZABLE: ITEM_A, VIOLATION: VIOLATION}.get(recheck or "", INCONCLUSIVE)


def exit_code(outcomes: list[Outcome]) -> int:
    seen = {o.outcome for o in outcomes}
    return 1 if VIOLATION in seen else 3 if ERROR in seen else 2 if INCONCLUSIVE in seen else 0


def report(outcomes: list[Outcome], header: str) -> str:
    total = Counter(o.outcome for o in outcomes)
    lines = [
        header,
        "",
        f"{len(outcomes)} runs: " + ", ".join(f"{total[name]} {name}" for name in OUTCOMES),
        "",
        f"InstallSnapshots: {sum(o.installs for o in outcomes)}; "
        f"session retries: {sum(o.session_retries for o in outcomes)}",
        "",
        "| Seed | Outcome | Checker | Conflicts | ok ops | Primaries hit | Installs | First conflict |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for o in sorted(outcomes, key=lambda o: o.seed):
        lines.append(
            f"| {o.seed} | {o.outcome} | {o.checker} | {o.conflicts} | {o.ok_operations} "
            f"| {o.primaries_hit} | {o.installs} | {o.detail} |"
        )
    return "\n".join(lines) + "\n"


def append(log: Path) -> IO[bytes]:
    return open(log, "ab")


async def python(log: Path, *args: str) -> int:
    with append(log) as fh:
        proc = await asyncio.create_subprocess_exec(sys.executable, "-m", *args, stdout=fh, stderr=fh)
        return await proc.wait()


def installs(directory: Path) -> int:
    """InstallSnapshots the run's followers completed, from their logs."""
    marker = "installed the leader's snapshot"
    return sum(
        path.read_text(encoding="utf-8", errors="replace").count(marker)
        for path in (directory / "logs").glob("node-*.log")
    )


async def judge(seed: int, directory: Path, log: Path, budget_s: float) -> Outcome:
    outcome = await _judge(seed, directory, log, budget_s)
    outcome.installs = installs(directory)
    return outcome


async def _judge(seed: int, directory: Path, log: Path, budget_s: float) -> Outcome:
    verdict = json.loads((directory / "verdict.json").read_text(encoding="utf-8"))
    checker, history = verdict["status"], directory / "history.jsonl"
    if checker not in (LINEARIZABLE, VIOLATION, INCONCLUSIVE):
        return Outcome(seed, ERROR, checker, detail=verdict.get("error", ""), directory=str(directory))
    found = conflicts(load_jsonl(str(history)))
    recheck = None
    if checker == VIOLATION and not found:
        target = directory / "recheck_unknown.json"
        await python(
            log, "miniredis.testing.linearizability_report", str(history),
            "--quorum-error-as", "unknown", "--budget", str(budget_s), "--json", str(target),
        )  # fmt: skip
        if target.exists():
            recheck = json.loads(target.read_text(encoding="utf-8"))["status"]
    hit = [e for e in verdict["faults"] if e["event"] == "start" and "-primary" in e["kind"]]
    return Outcome(
        seed,
        classify(checker, len(found), recheck),
        checker,
        len(found),
        verdict["operations"].get("ok", 0),
        sum(bool(e["targets"]) for e in hit),
        found[0].describe() if found else "",
        str(directory),
        session_retries=verdict.get("sessions", {}).get("session_retries", 0),
    )


async def one(seed: int, slot: int, args: argparse.Namespace, out: Path) -> Outcome:
    log, runs = out / f"seed-{seed}.log", out / f"seed-{seed}"
    await python(
        log, "miniredis.testing.chaos", "--stress", "--no-build", "--nemesis", "none",
        "--seed", str(seed), "--duration", str(args.duration), "--budget", str(args.budget),
        "--stress-shape", args.shape, "--nodes", str(SHAPE_NODES[args.shape]), "--reads", args.reads,
        "--out", str(runs), "--project", f"{args.project}{slot}", "--subnet-base", f"10.{231 + slot}",
        "--snapshot-entries", str(args.snapshot_entries), "--snapshot-trailing", str(args.snapshot_trailing),
        *(["--sessions"] if args.sessions else []),
    )  # fmt: skip
    verdicts = sorted(runs.glob("*/verdict.json"))
    if not verdicts:
        return Outcome(seed, ERROR, "none", detail=f"no verdict, see {log.name}")
    return await judge(seed, verdicts[-1].parent, log, args.budget)


def commit() -> str:
    """The checked-out commit, with "-dirty" when tracked files differ from it."""
    command = ["git", "describe", "--always", "--dirty"]
    done = subprocess.run(command, cwd=REPO, capture_output=True, text=True, check=False)
    return done.stdout.strip() or "unknown"


async def stress(args: argparse.Namespace, out: Path, version: str) -> int:
    if not args.no_build:
        await docker("build", "-q", "-t", IMAGE, str(REPO))
    image = (await docker("image", "inspect", "-f", "{{.Id}}", IMAGE)).strip()
    header = (
        f"Stress runs ({args.shape} shape, {SHAPE_NODES[args.shape]} nodes, reads at {args.reads}"
        f"{', sessions' if args.sessions else ''}"
        f"{f', snapshot every {args.snapshot_entries} entries' if args.snapshot_entries else ''}"
        f"{f' keeping {args.snapshot_trailing}' if args.snapshot_trailing else ''}), seeds {args.first_seed}-{args.first_seed + args.runs - 1}, {args.duration:.0f} s each, "
        f"{args.parallel} at a time; commit {version}, image {image[7:19]}"
    )
    print(header, flush=True)
    seeds = iter(range(args.first_seed, args.first_seed + args.runs))
    outcomes: list[Outcome] = []

    async def worker(slot: int) -> None:
        await asyncio.sleep(slot * 2)  # staggered: docker network creation and port picking
        for seed in seeds:
            outcome = await one(seed, slot, args, out)
            outcomes.append(outcome)
            print(
                f"[{len(outcomes)}/{args.runs}] seed {seed}: {outcome.outcome} {outcome.detail}", flush=True
            )
            body = {"header": header, "runs": [asdict(o) for o in outcomes]}
            (out / "stress.json").write_text(json.dumps(body, indent=2), encoding="utf-8")

    await asyncio.gather(*(worker(slot) for slot in range(args.parallel)))
    text = report(outcomes, header)
    (out / "stress.md").write_text(text, encoding="utf-8")
    print(f"\n{text}\n-> {out}")
    return exit_code(outcomes)


def parse(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m miniredis.testing.chaos.stress",
        description="Repeat one fault shape with consecutive seeds and count the violations.",
    )
    parser.add_argument("--shape", choices=sorted(SHAPE_NODES), default="p", help="item (p) or item (a)")
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--first-seed", type=int, default=1)
    parser.add_argument("--parallel", type=int, default=6, help="clusters at once, at most 8 (default 6)")
    parser.add_argument(
        "--duration", type=float, default=130.0, help="workload seconds per run (default 130)"
    )
    parser.add_argument("--budget", type=float, default=60.0, help="checker seconds per key")
    parser.add_argument(
        "--reads", choices=["primary", "any"], default="primary", help="where GETs go (P6: any node)"
    )
    parser.add_argument("--out", type=Path, default=Path("artifacts") / "stress")
    parser.add_argument("--no-build", action="store_true", help=f"reuse the {IMAGE} image")
    parser.add_argument("--sessions", action="store_true", help="P6: writes in client sessions")
    parser.add_argument("--snapshot-entries", type=int, default=0, help="P7: snapshot every N entries")
    parser.add_argument("--snapshot-trailing", type=int, default=0, help="P7: entries kept after one")
    parser.add_argument("--project", default="miniredis-stress", help="container name prefix (+ slot)")
    args = parser.parse_args(argv)
    if args.runs < 1 or not 1 <= args.parallel <= 8:
        parser.error("--runs must be at least 1 and --parallel between 1 and 8")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse(argv)
    out: Path = args.out / time.strftime("%Y%m%d-%H%M%S")
    out.mkdir(parents=True)
    try:
        return asyncio.run(stress(args, out, commit()))
    except KeyboardInterrupt:
        return 3


if __name__ == "__main__":
    sys.exit(main())
