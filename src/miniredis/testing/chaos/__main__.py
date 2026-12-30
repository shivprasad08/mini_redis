"""``python -m miniredis.testing.chaos``: one chaos run, exit status = verdict.

Exit status: 0 linearizable, 1 violation, 2 inconclusive, 3 the run itself failed.

``--seed`` reproduces the fault schedule (which faults, on which nodes, at which
offsets) and each client's operation mix. It does not reproduce the outcome: thread
and network timing, elections and the target of ``isolate-primary`` (the primary of
the moment) differ between runs, so two runs with one seed can disagree.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from miniredis.testing.chaos.nemesis import NEMESES
from miniredis.testing.chaos.runner import EXIT_INFRA, Run, RunConfig


def parse(argv: list[str] | None = None) -> RunConfig:
    parser = argparse.ArgumentParser(
        prog="python -m miniredis.testing.chaos",
        description="Run a chaos test against a Docker cluster and check linearizability.",
        epilog="--seed reproduces the fault schedule and the operation mix, not the outcome.",
    )
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--duration", type=float, default=120.0, help="workload seconds (default 120)")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument(
        "--nemesis",
        default="all",
        help=f"comma-separated faults from {', '.join(NEMESES)}; 'all' (default) or 'none'",
    )
    parser.add_argument("--write-mode", choices=["async", "quorum"], default="quorum")
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--keys", type=int, default=5)
    parser.add_argument(
        "--reads", choices=["primary", "any"], default="primary", help="where GETs go (default primary)"
    )
    parser.add_argument("--quorum-error-as", choices=["fail", "unknown"], default="fail")
    parser.add_argument("--budget", type=float, default=60.0, help="checker seconds per key")
    parser.add_argument("--out", type=Path, default=Path("artifacts") / "chaos")
    parser.add_argument("--no-build", action="store_true", help="reuse the miniredis:chaos image")
    parser.add_argument("--keep", action="store_true", help="leave the containers running")
    parser.add_argument("--skip-preflight", action="store_true")
    parser.add_argument(
        "--stress",
        action="store_true",
        help="repeat one fault shape (see chaos.stress); no --nemesis",
    )
    parser.add_argument(
        "--stress-shape", choices=["p", "item-a"], default="p", help="with --stress: item (p) or item (a)"
    )
    parser.add_argument("--project", default="miniredis-chaos", help="container name prefix")
    parser.add_argument(
        "--sessions", action="store_true", help="P6: writes in client sessions, unknown outcomes retried"
    )
    parser.add_argument(
        "--snapshot-entries", type=int, default=0, help="P7: nodes snapshot every N entries (0: default)"
    )
    parser.add_argument(
        "--snapshot-trailing", type=int, default=0, help="P7: entries kept after a snapshot (0: default)"
    )
    parser.add_argument("--subnet-base", default="10.231", help="first two octets of the node networks")
    args = parser.parse_args(argv)
    if args.nemesis == "all":
        nemeses = list(NEMESES)
    elif args.nemesis == "none":
        nemeses = []
    else:
        nemeses = [n.strip() for n in args.nemesis.split(",") if n.strip()]
        unknown = sorted(set(nemeses) - set(NEMESES))
        if unknown:
            parser.error(f"unknown nemesis {', '.join(unknown)}")
    return RunConfig(
        nodes=args.nodes,
        duration_s=args.duration,
        seed=args.seed,
        nemeses=nemeses,
        write_mode=args.write_mode,
        clients=args.clients,
        keys=args.keys,
        reads=args.reads,
        quorum_error_as=args.quorum_error_as,
        budget_s=args.budget,
        out_dir=args.out,
        build=not args.no_build,
        keep=args.keep,
        preflight=not args.skip_preflight,
        subnet_base=args.subnet_base,
        stress=args.stress,
        stress_shape=args.stress_shape,
        project=args.project,
        sessions=args.sessions,
        snapshot_entries=args.snapshot_entries,
        snapshot_trailing=args.snapshot_trailing,
        repo=Path(__file__).resolve().parents[4],
    )


def main(argv: list[str] | None = None) -> int:
    config = parse(argv)
    try:
        return asyncio.run(Run(config).execute())
    except KeyboardInterrupt:
        return EXIT_INFRA


if __name__ == "__main__":
    sys.exit(main())
