"""The linearizability checker must be right before it judges the cluster.

Hand-built histories cover each rule; a randomized cross-check compares the WGL
search with a brute-force search over every order that respects real time.
"""

from __future__ import annotations

import itertools
import json
import random
from pathlib import Path

import pytest

from miniredis.testing.linearizability import (
    INF,
    WILD,
    Inconclusive,
    Operation,
    _step,
    check,
    is_linearizable,
    prepare,
    scan_windows,
)
from miniredis.testing.linearizability_report import main, render, to_porcupine

_counter = itertools.count()


def op(kind, value=None, start=0, end=None, *, key="k", client="c1", result="ok", output=None, error=""):
    return Operation(
        client_id=client,
        op=kind,
        key=key,
        value=value,
        invoke_ts=start,
        complete_ts=INF if end is None else end,
        result=result if end is not None or result != "ok" else "unknown",
        output=output,
        error=error,
        index=next(_counter),
    )


def status(*ops: Operation, **kwargs) -> str:
    return check(ops, **kwargs).status


# ── hand-built histories ────────────────────────────────────────────────────


def test_sequential_history_is_linearizable() -> None:
    assert status(op("get", None, 0, 1), op("set", "1", 2, 3), op("get", "1", 4, 5)) == "linearizable"


def test_stale_read_is_a_violation() -> None:
    assert status(op("set", "1", 0, 1), op("set", "2", 2, 3), op("get", "1", 4, 5)) == "violation"


def test_lost_write_is_a_violation() -> None:
    assert status(op("set", "1", 0, 1), op("get", None, 2, 3)) == "violation"


def test_read_of_a_value_never_written_is_a_violation() -> None:
    assert status(op("set", "1", 0, 1), op("get", "9", 2, 3)) == "violation"


def test_concurrent_writes_may_take_effect_in_either_order() -> None:
    a, b = op("set", "1", 0, 10, client="c1"), op("set", "2", 1, 9, client="c2")
    assert status(a, b, op("get", "1", 11, 12)) == "linearizable"
    assert status(a, b, op("get", "2", 11, 12)) == "linearizable"
    # ...but once a reader saw the order, a later reader cannot see the other one.
    assert status(a, b, op("get", "1", 11, 12), op("get", "2", 13, 14)) == "violation"


def test_reads_overlapping_a_write_cannot_go_back_in_time() -> None:
    write = op("set", "1", 0, 10)
    assert (
        status(write, op("get", None, 1, 2, client="c2"), op("get", "1", 3, 4, client="c2")) == "linearizable"
    )
    assert status(write, op("get", "1", 1, 2, client="c2"), op("get", None, 3, 4, client="c2")) == "violation"


def test_unknown_write_may_take_effect_later_or_never() -> None:
    base = [op("set", "1", 0, 1), op("set", "2", 2, None, client="c2")]
    assert status(*base, op("get", "2", 5, 6)) == "linearizable"
    assert status(*base, op("get", "1", 5, 6)) == "linearizable"
    assert status(*base, op("get", "2", 5, 6), op("get", "1", 7, 8)) == "violation"


def test_unknown_write_cannot_take_effect_before_it_was_invoked() -> None:
    assert status(op("set", "1", 0, 1), op("get", "2", 2, 3), op("set", "2", 4, None)) == "violation"


def test_unknown_reads_are_ignored() -> None:
    assert status(op("set", "1", 0, 1), op("get", "garbage", 2, None, result="unknown")) == "linearizable"
    assert len(prepare([op("get", "x", 0, None, result="unknown")])) == 0


def test_failed_writes_did_not_happen() -> None:
    failed = op("set", "1", 0, 1, result="fail", error="ERR quorum not reached, write not applied")
    assert status(failed, op("get", None, 2, 3)) == "linearizable"
    assert status(failed, op("get", "1", 2, 3)) == "violation"
    # The other view of item (a): a quorum error leaves the outcome unknown.
    assert status(failed, op("get", "1", 2, 3), quorum_error_as="unknown") == "linearizable"
    fenced = op("set", "1", 0, 1, result="fail", error="READONLY quorum write failed: minority")
    assert status(fenced, op("get", "1", 2, 3), quorum_error_as="unknown") == "linearizable"
    other = op("set", "1", 0, 1, result="fail", error="ERR node is not primary")
    assert status(other, op("get", "1", 2, 3), quorum_error_as="unknown") == "violation"


def test_delete_count_must_match_the_register_when_checked() -> None:
    present = [op("set", "1", 0, 1), op("del", None, 2, 3, output=0)]
    assert status(*present) == "linearizable"  # counts are ignored by default
    assert status(*present, check_del_output=True) == "violation"
    ok = [op("set", "1", 0, 1), op("del", None, 2, 3, output=1), op("get", None, 4, 5)]
    assert status(*ok, check_del_output=True) == "linearizable"
    assert status(op("del", None, 0, 1, output=1), check_del_output=True) == "violation"
    assert status(op("set", "1", 0, 1), op("del", None, 2, 3), op("get", "1", 4, 5)) == "violation"


def test_unknown_writes_are_simplified_soundly() -> None:
    from miniredis.testing.linearizability import simplify_unknown

    unseen, seen = op("set", "x", 0, None), op("set", "y", 0, None, client="c2")
    late_del = op("del", None, 9, None, client="c3")
    reads = [
        op("get", "y", 5, 6),
        op("get", "y", 7, 8),
        op("get", None, 1, 2),
    ]  # "absent" ends before late_del
    kept = simplify_unknown(prepare([unseen, seen, late_del, *reads]))
    sets = [o for o in kept if o.op == "set"]
    assert [o.value for o in sets] == ["y"] and sets[0].complete_ts == 6  # bounded by the first read of "y"
    assert all(o.op != "del" for o in kept)
    # A value written twice cannot bound either writer; DEL-count mode keeps unobserved writes.
    twice = [op("set", "y", 0, None), op("set", "y", 3, 4, client="c2"), op("get", "y", 5, 6)]
    assert all(o.complete_ts != 6 for o in simplify_unknown(prepare(twice)) if o.op == "set")
    assert len(simplify_unknown(prepare([unseen]), check_del_output=True)) == 1


def test_many_unknown_writes_do_not_hide_a_violation() -> None:
    history = [op("set", str(i), 10 * i, None, client=f"u{i}") for i in range(60)]
    history += [op("set", "a", 1000, 1001), op("set", "b", 1002, 1003), op("get", "a", 1004, 1005)]
    verdict = check(history, budget_s=10)
    assert verdict.status == "violation"


def test_keys_are_checked_independently() -> None:
    verdict = check(
        [
            op("set", "1", 0, 1, key="a"),
            op("get", "1", 2, 3, key="a"),
            op("set", "1", 0, 1, key="b"),
            op("get", None, 2, 3, key="b"),
        ]
    )
    assert verdict.status == "violation"
    assert [k.key for k in verdict.violations] == ["b"]
    assert {k.key: k.status for k in verdict.keys} == {"a": "linearizable", "b": "violation"}


def test_search_past_its_budget_is_inconclusive_not_a_pass() -> None:
    long = [op("set", str(i), 2 * i, 2 * i + 1) for i in range(3000)]
    with pytest.raises(Inconclusive):
        is_linearizable(prepare(long), None, deadline=0)
    verdict = check(long + [op("set", "x", 0, 1, key="other")], budget_s=-1)
    assert verdict.status == "inconclusive"
    assert [k.key for k in verdict.inconclusive] == ["k"]


def test_violation_is_shrunk_to_a_small_window_that_fails_on_its_own() -> None:
    history = []
    for i in range(200):  # a long, clean prefix
        history += [
            op("set", str(i), 10 * i, 10 * i + 2),
            op("get", str(i), 10 * i + 4, 10 * i + 6, client="c2"),
        ]
    history += [op("set", "new", 3000, 3002), op("get", "199", 3004, 3006, client="c2")]
    verdict = check(history)
    assert verdict.status == "violation"
    window = verdict.violations[0].window
    assert 2 <= len(window) <= 4, render(verdict)
    assert {o.value for o in window} >= {"new", "199"}
    assert not is_linearizable(window, WILD)
    assert "smallest failing window" in render(verdict)


# ── randomized cross-check with brute force ─────────────────────────────────


def brute_force(ops: list[Operation], check_del_output: bool = False) -> bool:
    ops = prepare(ops, check_del_output=check_del_output)  # no pruning: cross-checks it
    for order in itertools.permutations(ops):
        if any(b.complete_ts < a.invoke_ts for i, a in enumerate(order) for b in order[i + 1 :]):
            continue  # b finished before a started, so b must come first
        state, ok = None, True
        for o in order:
            ok, state = _step(state, o)
            if not ok:
                break
        if ok:
            return True
    return False


def random_history(rng: random.Random, n: int) -> list[Operation]:
    ops = []
    for i in range(n):
        start = rng.randint(0, 20)
        end = None if rng.random() < 0.15 else start + rng.randint(0, 8)
        kind = rng.choice(["get", "get", "set", "del"])
        value = (
            rng.choice([None, "1", "2"])
            if kind == "get"
            else (rng.choice(["1", "2"]) if kind == "set" else None)
        )
        output = rng.choice([None, 0, 1]) if kind == "del" and end is not None else None
        result = "fail" if end is not None and rng.random() < 0.1 else "ok"
        ops.append(op(kind, value, start, end, client=f"c{i}", output=output, result=result))
    return ops


@pytest.mark.parametrize("check_del_output", [False, True])
@pytest.mark.parametrize("seed", range(400))
def test_wgl_agrees_with_brute_force(seed: int, check_del_output: bool) -> None:
    rng = random.Random(seed)
    history = random_history(rng, rng.randint(1, 7))
    expected = brute_force(history, check_del_output)
    verdict = check(history, check_del_output=check_del_output)
    assert (verdict.status == "linearizable") is expected, [o.describe() for o in history]
    if not expected:  # the reported window is itself a proof
        key = verdict.violations[0]
        assert not is_linearizable(key.window, None if key.window_from_start else WILD)


@pytest.mark.parametrize("seed", range(300))
def test_a_failing_scan_window_is_a_real_violation(seed: int) -> None:
    rng = random.Random(seed)
    history = random_history(rng, rng.randint(2, 7))
    found = scan_windows(prepare(history), INF, size=2)
    if found:
        window, from_start = found
        assert not brute_force(history), [o.describe() for o in history]
        assert not is_linearizable(window, None if from_start else WILD)


def test_scan_finds_a_late_violation_behind_many_unknown_deletes() -> None:
    history, t = [], 0
    for i in range(3000):
        history.append(op("set", str(i), t, t + 5, client=f"c{i % 7}"))
        history.append(op("get", str(i), t + 6, t + 9, client=f"c{(i + 1) % 7}"))
        if i % 50 == 0:  # unknown DELs, each observed by a later read of "absent"
            history.append(op("del", None, t + 1, None, client="d"))
            history.append(op("get", None, t + 2, t + 4, client="r"))
        t += 10
    history.append(op("get", "17", t + 10, t + 20, client="late"))  # a long-gone value
    verdict = check(history, budget_s=20)
    assert verdict.status == "violation"
    assert len(verdict.violations[0].window) < 12, render(verdict)


# ── formats ─────────────────────────────────────────────────────────────────


def test_jsonl_cli_and_porcupine_export(tmp_path: Path) -> None:
    rows = [
        {
            "client_id": 1,
            "op": "set",
            "key": "k",
            "value": "1",
            "invoke_ts": 0,
            "complete_ts": 5,
            "result": "ok",
        },
        {
            "client_id": 2,
            "op": "get",
            "key": "k",
            "value": None,
            "invoke_ts": 6,
            "complete_ts": 9,
            "result": "ok",
        },
        {
            "client_id": 3,
            "op": "set",
            "key": "k",
            "value": "2",
            "invoke_ts": 7,
            "complete_ts": None,
            "result": "unknown",
        },
    ]
    history = tmp_path / "h.jsonl"
    history.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    verdict_path, porcupine_path = tmp_path / "v.json", tmp_path / "p.json"
    code = main([str(history), "--json", str(verdict_path), "--porcupine", str(porcupine_path)])
    assert code == 1
    verdict = json.loads(verdict_path.read_text(encoding="utf-8"))
    assert verdict["status"] == "violation" and verdict["violating_keys"] == ["k"]
    assert verdict["keys"][0]["window"]
    exported = json.loads(porcupine_path.read_text(encoding="utf-8"))
    assert [e["Return"] for e in exported] == [5, 9, None]
    assert exported[1]["Output"]["value"] is None and exported[0]["Input"]["value"] == "1"
    assert to_porcupine([op("get", "x", 0, None, result="unknown")]) == []


def test_an_outcome_unknown_write_is_unknown_even_when_recorded_as_failed() -> None:
    """P5: "-ERR write outcome unknown" may still be committed. Reading its value later
    is linearizable (it took effect), and so is never reading it."""
    error = "ERR write outcome unknown (not committed within 2s)"
    lost = op("set", "x", 0, 1, result="fail", error=error)
    assert check([lost, op("get", "x", 2, 3)]).status == "linearizable"
    assert check([lost, op("get", None, 2, 3)]).status == "linearizable"
    assert prepare([lost])[0].result == "unknown"
    refused = op("set", "x", 0, 1, result="fail", error="ERR quorum not reached, write not applied")
    assert check([refused, op("get", "x", 2, 3)]).status == "violation", "'not applied' stays a failure"
