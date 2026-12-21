"""The chaos stress mode's parts that need no Docker: the zone test, schedule, outcomes."""

from __future__ import annotations

import random

import pytest

from miniredis.testing.chaos.__main__ import parse
from miniredis.testing.chaos.nemesis import COOLDOWN_S, STRESS_KINDS, stress_schedule
from miniredis.testing.chaos.stress import Outcome, classify, exit_code, report
from miniredis.testing.chaos.stress import parse as parse_stress
from miniredis.testing.linearizability import INF, Operation, check
from miniredis.testing.zones import conflicts


def op(
    kind: str, value: str | None, start: int, end: float, result: str = "ok", error: str = ""
) -> Operation:
    return Operation(f"c{start}", kind, "k", value, start, end, result, error=error)


# ── zones ───────────────────────────────────────────────────────────────────


def test_a_rolled_back_acknowledged_write_is_a_conflict() -> None:
    ops = [op("set", "old", 0, 1), op("set", "new", 2, 3), op("get", "old", 4, 5)]
    (conflict,) = conflicts(ops)
    assert (conflict.held, conflict.other) == ("old", "new")
    assert check(ops, quorum_error_as="unknown").status == "violation"


def test_two_primaries_answering_at_once_is_a_conflict() -> None:
    """Reads give A, B, A although both writes timed out (local seed 2 run of item (p))."""
    ops = [
        op("set", "a", 0, INF, "unknown"),
        op("set", "b", 1, INF, "unknown"),
        op("get", "a", 10, 11),
        op("get", "b", 20, 21),
        op("get", "a", 30, 31),
    ]
    assert len(conflicts(ops)) == 1
    assert check(ops).status == "violation"


def test_a_visible_refused_write_is_not_a_conflict() -> None:
    """Item (a): a violation when refused writes count as failed, never a zone conflict."""
    refused = op("set", "b", 2, 3, "fail", "ERR quorum not reached, write not applied")
    ops = [op("set", "a", 0, 1), refused, op("get", "b", 4, 5)]
    assert check(ops).status == "violation"
    assert check(ops, quorum_error_as="unknown").status == "linearizable"
    assert conflicts(ops) == []


def test_overlapping_operations_are_not_a_conflict() -> None:
    assert conflicts([op("set", "a", 0, 10), op("set", "b", 5, 15), op("get", "a", 12, 14)]) == []


def test_every_conflict_is_a_violation_for_the_checker() -> None:
    """Random small histories with refused and unknown writes: no conflict may appear in a
    history the search accepts under the lenient view, and some must appear at all."""
    rng = random.Random(5)
    proven = 0
    for _ in range(3000):
        ops, values = [], []
        for i in range(rng.randint(3, 9)):
            start = rng.randint(0, 40)
            end: float = start + rng.randint(1, 12)
            kind = rng.choice(["set", "get", "get", "del"])
            if kind == "set" or not values:
                values.append(f"v{i}")
                result = rng.choice(["ok", "ok", "ok", "unknown", "fail"])
                error = "ERR quorum not reached" if result == "fail" else ""
                ops.append(op("set", values[-1], start, INF if result == "unknown" else end, result, error))
            else:
                ops.append(op(kind, rng.choice([*values, None]) if kind == "get" else None, start, end))
        if conflicts(ops):
            proven += 1
            assert check(ops, quorum_error_as="unknown").status == "violation", ops
    assert proven > 100


# ── schedule ────────────────────────────────────────────────────────────────


def test_stress_schedule_repeats_latency_then_a_primary_fault() -> None:
    kinds = set()
    for seed in range(1, 31):
        faults = stress_schedule(seed, 120)
        assert faults == stress_schedule(seed, 120)
        assert len(faults) >= 4 and len(faults) % 2 == 0
        assert faults[-1].end_s <= 120 - COOLDOWN_S
        for before, after in zip(faults, faults[1:], strict=False):
            assert before.end_s < after.start_s, "faults never overlap"
        for slow, cut in zip(faults[::2], faults[1::2], strict=True):
            assert (slow.kind, slow.params) == ("latency", {"latency_ms": 400, "jitter_ms": 200})
            assert cut.kind in STRESS_KINDS and 3 <= cut.start_s - slow.end_s <= 6.001
            kinds.add(cut.kind)
    assert kinds == set(STRESS_KINDS)
    assert stress_schedule(1, 120) != stress_schedule(2, 120)


def test_stress_options() -> None:
    config = parse(["--stress", "--project", "p1", "--subnet-base", "10.240"])
    assert (config.stress, config.project, config.subnet_base) == (True, "p1", "10.240")
    assert not parse([]).stress
    args = parse_stress([])
    assert (args.runs, args.first_seed, args.duration) == (30, 1, 120.0)
    with pytest.raises(SystemExit):
        parse_stress(["--parallel", "9"])


# ── outcomes ────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("checker", "found", "recheck", "expected"),
    [
        ("linearizable", 0, None, "linearizable"),
        ("violation", 3, None, "violation"),
        ("inconclusive", 3, None, "violation"),
        ("violation", 0, "linearizable", "item (a) only"),
        ("violation", 0, "violation", "violation"),
        ("violation", 0, "inconclusive", "inconclusive"),
        ("violation", 0, None, "inconclusive"),
        ("inconclusive", 0, None, "inconclusive"),
        ("error", 0, None, "error"),
    ],
)
def test_classify(checker: str, found: int, recheck: str | None, expected: str) -> None:
    assert classify(checker, found, recheck) == expected


def test_exit_code_and_report() -> None:
    good, item_a = Outcome(1, "linearizable", "linearizable"), Outcome(2, "item (a) only", "violation")
    bad, slow = Outcome(3, "violation", "violation", 2), Outcome(4, "inconclusive", "violation")
    broken = Outcome(5, "error", "none")
    assert exit_code([good, item_a]) == 0
    assert exit_code([good, slow]) == 2
    assert exit_code([slow, broken]) == 3
    assert exit_code([slow, broken, bad]) == 1
    text = report([bad, good, item_a], "header")
    assert "3 runs: 1 linearizable, 1 violation, 1 item (a) only, 0 inconclusive, 0 error" in text
    assert text.index("| 1 |") < text.index("| 3 |")
