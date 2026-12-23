"""Module size budget: no hand-written module in src/miniredis grows past MAX_LINES.

A few modules are over the limit on purpose. Each allowlist entry records the line
count it had when it was listed, as a ceiling (the file may shrink, never grow),
why it stays large for now, and which milestone removes the entry.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src" / "miniredis"
MAX_LINES = 450
GENERATED_SUFFIXES = ("_pb2.py", "_pb2_grpc.py", "_pb2.pyi")


@dataclass(frozen=True)
class Allowed:
    max_lines: int
    reason: str
    removed_by: str


RAFT = "Raft replaces this in P4/P5; splitting it first is churn"

ALLOWLIST: dict[str, Allowed] = {
    "replication/replicator.py": Allowed(1247, RAFT, "P4/P5 (Raft log replication)"),
    "election/election.py": Allowed(698, RAFT, "P4/P5 (Raft leader election)"),
    "election/ring.py": Allowed(801, RAFT + " (lab-only ring election)", "P4/P5 (Raft leader election)"),
    "election/leadership.py": Allowed(698, RAFT, "P4/P5 (Raft leader election)"),
    "ledger.py": Allowed(
        784, "owns the on-disk ledger format; moving code is risk with no gain", "none planned"
    ),
    "node.py": Allowed(781, "the composition root that wires every subsystem", "none planned"),
    "snapshot.py": Allowed(
        509, "Chandy-Lamport snapshots are lab-only (off with --no-lab-mode)", "none planned"
    ),
}


def _modules() -> dict[str, int]:
    return {
        path.relative_to(SRC).as_posix(): len(path.read_text(encoding="utf-8").splitlines())
        for path in SRC.rglob("*.py")
        if not path.name.endswith(GENERATED_SUFFIXES)
    }


def test_no_module_grows_past_its_line_budget() -> None:
    too_long = []
    for name, lines in sorted(_modules().items()):
        allowed = ALLOWLIST.get(name)
        limit = allowed.max_lines if allowed else MAX_LINES
        if lines > limit:
            too_long.append(f"{name}: {lines} lines (limit {limit})")
    assert not too_long, "split these modules (see tests/test_module_size.py):\n" + "\n".join(too_long)


def test_every_allowlist_entry_is_still_needed() -> None:
    modules = _modules()
    stale = [name for name in ALLOWLIST if name not in modules or modules[name] <= MAX_LINES]
    assert not stale, f"remove from ALLOWLIST (gone or now within {MAX_LINES} lines): {stale}"
