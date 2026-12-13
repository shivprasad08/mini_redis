"""Rendering, Porcupine export and the command line for the linearizability checker.

``python -m miniredis.testing.linearizability_report HISTORY.jsonl`` exits 0 when every
key is linearizable, 1 on a violation and 2 when some key is inconclusive.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from dataclasses import asdict
from typing import Any

from miniredis.testing.linearizability import (
    FAIL,
    INF,
    UNKNOWN,
    Operation,
    Verdict,
    check,
    load_jsonl,
    prepare,
)


def verdict_json(verdict: Verdict) -> dict[str, Any]:
    """The verdict as written to ``verdict.json``."""
    return {
        "status": verdict.status,
        "quorum_error_as": verdict.quorum_error_as,
        "violating_keys": [k.key for k in verdict.violations],
        "inconclusive_keys": [k.key for k in verdict.inconclusive],
        "keys": [
            {
                "key": k.key,
                "status": k.status,
                "operations": k.operations,
                "seconds": round(k.seconds, 3),
                "window": [_op_json(op) for op in k.window],
                "window_initial_state": "absent" if k.window_from_start else "any",
            }
            for k in verdict.keys
        ],
    }


def _op_json(op: Operation) -> dict[str, Any]:
    body = asdict(op)
    body["complete_ts"] = None if op.complete_ts == INF else int(op.complete_ts)
    return body


def render_window(window: Sequence[Operation], width: int = 48) -> str:
    """One line per operation: client, operation, and its interval as a bar."""
    if not window:
        return "  (empty)"
    t0 = min(op.invoke_ts for op in window)
    finite = [op.complete_ts for op in window if op.complete_ts != INF]
    t1 = max(finite + [max(op.invoke_ts for op in window)])
    span = max(t1 - t0, 1)

    def col(ts: float) -> int:
        return min(width - 1, int((ts - t0) / span * (width - 1)))

    lines = []
    for op in window:
        start = col(op.invoke_ts)
        end = width - 1 if op.complete_ts == INF else col(op.complete_ts)
        bar = " " * start + "|" + "=" * max(0, end - start - 1) + (">" if op.complete_ts == INF else "|")
        offset = (op.invoke_ts - t0) / 1e6
        lines.append(f"  {op.client_id:>6}  {op.describe():<34} +{offset:8.2f} ms  {bar}")
    return "\n".join(lines)


def render(verdict: Verdict) -> str:
    lines = [f"verdict: {verdict.status} (quorum errors counted as {verdict.quorum_error_as})"]
    for k in verdict.keys:
        lines.append(f"  key {k.key!r}: {k.status} ({k.operations} ops, {k.seconds:.2f} s)")
    for k in verdict.violations:
        start = "the empty register" if k.window_from_start else "any register value"
        lines.append(
            f"\nkey {k.key!r} is not linearizable; smallest failing window ({len(k.window)} ops, "
            f"checked from {start}):"
        )
        lines.append(render_window(k.window))
    return "\n".join(lines)


def to_porcupine(ops: Iterable[Operation]) -> list[dict[str, Any]]:
    """Operations in the shape of Porcupine's ``Operation`` struct (ClientId, Input,
    Call, Output, Return), for cross-checking with a small Go harness. Unknown
    operations get Return = null (Porcupine: use a time after every other event)."""
    out = []
    for op in prepare(ops):
        out.append(
            {
                "ClientId": op.client_id,
                "Input": {"op": op.op, "key": op.key, "value": op.value if op.op == "set" else None},
                "Call": op.invoke_ts,
                "Output": {"value": op.value if op.op == "get" else None, "deleted": op.output},
                "Return": None if op.complete_ts == INF else int(op.complete_ts),
            }
        )
    return out


def main(argv: Sequence[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        description="Check a JSONL history for linearizability (per-key register)"
    )
    parser.add_argument("history")
    parser.add_argument("--budget", type=float, default=60.0, help="search seconds per key (default 60)")
    parser.add_argument("--shrink-budget", type=float, default=30.0, help="window-shrinking seconds per key")
    parser.add_argument("--quorum-error-as", choices=[FAIL, UNKNOWN], default=FAIL)
    parser.add_argument(
        "--check-del-output", action="store_true", help="also check DEL counts (slower with unknown writes)"
    )
    parser.add_argument("--json", metavar="PATH", help="also write the verdict as JSON")
    parser.add_argument("--porcupine", metavar="PATH", help="also export the history for Porcupine")
    args = parser.parse_args(argv)
    ops = load_jsonl(args.history)
    verdict = check(
        ops,
        budget_s=args.budget,
        shrink_budget_s=args.shrink_budget,
        quorum_error_as=args.quorum_error_as,
        check_del_output=args.check_del_output,
    )
    print(render(verdict))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as fh:
            json.dump(verdict_json(verdict), fh, indent=2)
    if args.porcupine:
        with open(args.porcupine, "w", encoding="utf-8") as fh:
            json.dump(to_porcupine(ops), fh)
    return {"linearizable": 0, "violation": 1}.get(verdict.status, 2)


if __name__ == "__main__":
    raise SystemExit(main())
