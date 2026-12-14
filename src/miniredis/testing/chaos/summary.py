"""A short Markdown summary of a chaos run, for a CI job summary.

``python -m miniredis.testing.chaos.summary RUN_DIR [--title TEXT] [--max-lines N]``
prints a per-key verdict table and the smallest failing window, capped at
``--max-lines`` lines (default 50). GitHub limits a job summary to 1 MiB, and a long
async run's ``verdict.txt`` can be 10 MB; the full verdict stays in the run directory.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from miniredis.testing.linearizability import INF, Operation
from miniredis.testing.linearizability_report import render_window


def _operation(body: dict[str, Any]) -> Operation:
    body = dict(body)
    if body.get("complete_ts") is None:
        body["complete_ts"] = INF
    return Operation(**body)


def summarize(verdict: dict[str, Any], title: str = "", max_lines: int = 50) -> str:
    """Markdown: a heading, one table row per key, and the smallest failing window."""
    lines = [
        f"### {title}: {verdict['status']}" if title else f"### {verdict['status']}",
        f"Quorum errors counted as {verdict['quorum_error_as']}.",
        "",
        "| Key | Status | Ops | Seconds | Window |",
        "|---|---|---|---|---|",
    ]
    for key in verdict["keys"]:
        window = f"{len(key['window'])} ops" if key["window"] else ""
        lines.append(
            f"| {key['key']} | {key['status']} | {key['operations']} | {key['seconds']} | {window} |"
        )
    failing = [k for k in verdict["keys"] if k["status"] == "violation" and k["window"]]
    if failing:
        smallest = min(failing, key=lambda k: len(k["window"]))
        start = "the empty register" if smallest["window_initial_state"] == "absent" else "any register value"
        rendered = render_window([_operation(op) for op in smallest["window"]]).splitlines()
        shown = rendered[:max_lines]
        lines += [
            "",
            f"Smallest failing window: key `{smallest['key']}`, {len(rendered)} ops, checked from {start}:",
            "```",
            *shown,
        ]
        if len(rendered) > len(shown):
            lines.append(f"  ... {len(rendered) - len(shown)} more ops (verdict.txt in the run artifact)")
        lines.append("```")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Short Markdown summary of a chaos run")
    parser.add_argument("run_dir")
    parser.add_argument("--title", default="")
    parser.add_argument("--max-lines", type=int, default=50)
    args = parser.parse_args(argv)
    path = Path(args.run_dir) / "verdict.json"
    if not path.exists():
        print(f"### {args.title}: no verdict ({path} missing)" if args.title else "### no verdict")
        return 0
    verdict = json.loads(path.read_text(encoding="utf-8"))
    print(summarize(verdict, args.title, args.max_lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
