"""Linearizability checker for a per-key register (GET / SET / DEL).

The search is the Wing & Gong algorithm with Lowe's memoization (as in Porcupine
and Knossos): walk the history's call/return events, try to linearize each
pending call whose effect the register model accepts, cache every
(set of linearized operations, register state) pair already explored, and
backtrack on a return whose call could not be placed. Keys are independent
registers, so the history is partitioned by key first.

Operation results:

* ``ok``      completed; a GET carries the value read (``None`` = absent), a DEL
  may carry the number of keys it removed (``output``, checked only with
  ``check_del_output``: lost deletes still show up through reads).
* ``fail``    the server said the operation was not applied: it is dropped.
  ``quorum_error_as="unknown"`` instead treats a quorum failure (``-ERR quorum not
  reached``, ``-READONLY quorum write failed``) as ``unknown``, to show both views
  of a write a replica may have kept.
  ``-ERR write outcome unknown (...)`` (Raft log, P5) is always ``unknown``, even when
  recorded as ``fail``: the entry may still be committed.
* ``unknown`` timeout or lost connection: it may take effect at any point after
  its invocation, or never. It is given an infinite return time; for a register,
  "never" is the same as "after everything else", since nothing observes it.
  Unknown reads are dropped (they cannot change the state), and so are unknown
  writes that no read could have observed; an observed unknown SET gets a return
  time bound (see :func:`simplify_unknown`).

Each key is first scanned in short overlapping windows (:func:`scan_windows`), which
refutes most violations quickly, then searched whole. The search has a time budget;
a key that runs out is ``inconclusive``, never a pass. On a violation the history is shrunk to the smallest window that
is not linearizable on its own (see :func:`smallest_window`); that window is a
proof, because it is checked from an arbitrary initial state and includes every
operation concurrent with it.
"""

from __future__ import annotations

import json
import math
import time
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

INF = math.inf
OK, FAIL, UNKNOWN = "ok", "fail", "unknown"
# Replies to a write the primary could not replicate to a quorum.
QUORUM_ERRORS = ("quorum not reached", "quorum write failed")
# Replies to a write that may still be committed (P5): never "not applied".
OUTCOME_UNKNOWN_ERRORS = ("outcome unknown",)


class _Wild:
    """Initial state of a window check: any value (or absent)."""

    def __repr__(self) -> str:
        return "<any>"


WILD: Any = _Wild()


@dataclass(frozen=True)
class Operation:
    client_id: str
    op: str  # "get" | "set" | "del"
    key: str
    value: str | None  # SET: value written; GET: value read (None = absent)
    invoke_ts: int  # time.monotonic_ns()
    complete_ts: float  # ns; INF while unknown
    result: str  # "ok" | "fail" | "unknown"
    output: int | None = None  # DEL: keys removed, when known
    error: str = ""  # server error text of a "fail"
    index: int = -1  # position in the recorded history

    @classmethod
    def from_dict(cls, raw: dict[str, Any], index: int = -1) -> Operation:
        complete = raw.get("complete_ts")
        return cls(
            client_id=str(raw["client_id"]),
            op=raw["op"],
            key=str(raw["key"]),
            value=raw.get("value"),
            invoke_ts=int(raw["invoke_ts"]),
            complete_ts=INF if complete is None or raw["result"] == UNKNOWN else float(complete),
            result=raw["result"],
            output=raw.get("output"),
            error=raw.get("error", ""),
            index=index,
        )

    def describe(self) -> str:
        if self.op == "set":
            text = f"set {self.key}={self.value!r}"
        elif self.op == "get":
            text = f"get {self.key} -> {'(absent)' if self.value is None else repr(self.value)}"
        else:
            text = f"del {self.key}" + (f" -> {self.output}" if self.output is not None else "")
        return text if self.result == OK else f"{text} [{self.result}]"


def load_jsonl(path: str) -> list[Operation]:
    with open(path, encoding="utf-8") as fh:
        return [Operation.from_dict(json.loads(line), i) for i, line in enumerate(fh) if line.strip()]


# ── model ───────────────────────────────────────────────────────────────────


def _step(state: Any, op: Operation) -> tuple[bool, Any]:
    if op.op == "set":
        return True, op.value
    if op.op == "del":
        if op.output is None or state is WILD:
            return True, None
        return (op.output > 0) == (state is not None), None
    if state is WILD:
        return True, op.value
    return state == op.value, state


def _quorum_error(op: Operation) -> bool:
    return any(marker in op.error for marker in QUORUM_ERRORS)


def prepare(
    ops: Iterable[Operation], quorum_error_as: str = FAIL, check_del_output: bool = False
) -> list[Operation]:
    """The operations the search sees: failures dropped, unknown reads dropped, and DEL
    counts ignored unless *check_del_output*."""
    kept = []
    for op in ops:
        if op.op == "del" and not check_del_output and op.output is not None:
            op = replace(op, output=None)
        if op.result == FAIL and quorum_error_as == UNKNOWN and _quorum_error(op) and op.op != "get":
            op = replace(op, result=UNKNOWN, complete_ts=INF, output=None)
        if op.result == FAIL and op.op != "get" and any(m in op.error for m in OUTCOME_UNKNOWN_ERRORS):
            op = replace(op, result=UNKNOWN, complete_ts=INF, output=None)
        if op.result == FAIL or (op.result == UNKNOWN and op.op == "get"):
            continue
        if op.result == UNKNOWN:
            op = replace(op, complete_ts=INF, output=None)
        kept.append(op)
    return kept


def simplify_unknown(ops: Sequence[Operation], check_del_output: bool = False) -> list[Operation]:
    """Shrink the search space that unknown writes create, without changing the verdict.

    * An unknown write no read could have observed (a SET whose value no read ending
      after its invocation returned; a DEL after which no read returned "absent") is
      dropped: "never took effect" is then always a valid choice. Not done when DEL
      counts are checked, since such a write could be what makes a ``DEL -> 1`` valid.
    * An unknown SET whose value only it wrote must take effect before the first read
      that returned that value, so its return time is bounded by that read's return.

    Without this, a history with dozens of unknown writes takes exponential time to
    refute: each stays pending until the end of the history.
    """
    reads = [op for op in ops if op.op == "get"]
    writers: dict[str | None, int] = defaultdict(int)
    for op in ops:
        if op.op == "set":
            writers[op.value] += 1

    def observers(write: Operation) -> list[Operation]:
        wanted = write.value if write.op == "set" else None
        return [r for r in reads if r.value == wanted and r.complete_ts >= write.invoke_ts]

    simplified = []
    for op in ops:
        if op.result == UNKNOWN and op.op != "get":
            seen = observers(op)
            if not seen and not check_del_output:
                continue
            if seen and op.op == "set" and writers[op.value] == 1:
                op = replace(op, complete_ts=min(r.complete_ts for r in seen))
        simplified.append(op)
    return simplified


# ── WGL search ──────────────────────────────────────────────────────────────


class _Node:
    __slots__ = ("op", "is_call", "match", "prev", "next")

    def __init__(self, op: int = -1, is_call: bool = False) -> None:
        self.op, self.is_call = op, is_call
        self.match: _Node | None = None
        self.prev: _Node | None = None
        self.next: _Node | None = None


class Inconclusive(Exception):
    """The search ran out of its time budget."""


def is_linearizable(ops: Sequence[Operation], initial: Any = None, deadline: float = INF) -> bool:
    """WGL search over *ops* (one key, already prepared). Raises Inconclusive past *deadline*
    (a time.monotonic() value)."""
    events: list[tuple[float, int, int]] = []
    for i, op in enumerate(ops):
        events.append((op.invoke_ts, 0, i))
        events.append((op.complete_ts, 1, i))
    events.sort()  # at equal times calls come first: the operations overlap

    head, tail = _Node(), _Node()
    prev, calls = head, {}
    for _, kind, i in events:
        node = _Node(i, kind == 0)
        if kind == 0:
            calls[i] = node
        else:
            calls[i].match = node
        node.prev, prev.next = prev, node
        prev = node
    prev.next, tail.prev = tail, prev

    # Unknown operations with the same effect are interchangeable, so only ever
    # linearize them in invocation order: k identical pending DELs then cost k + 1
    # search states, not 2**k.
    twin, last_seen = [-1] * len(ops), dict[tuple[str, Any, Any], int]()
    for i in sorted(range(len(ops)), key=lambda i: (ops[i].invoke_ts, i)):
        if ops[i].complete_ts == INF:
            effect = (ops[i].op, ops[i].value, ops[i].output)
            twin[i], last_seen[effect] = last_seen.get(effect, -1), i

    def lift(e: _Node) -> None:
        for n in (e, e.match):
            assert n is not None and n.prev is not None and n.next is not None
            n.prev.next, n.next.prev = n.next, n.prev

    def unlift(e: _Node) -> None:
        for n in (e.match, e):
            assert n is not None and n.prev is not None and n.next is not None
            n.prev.next = n.next.prev = n

    state, linearized, steps = initial, 0, 0
    stack: list[tuple[_Node, Any]] = []
    cache: set[tuple[int, Any]] = set()
    entry = head.next
    while head.next is not tail:
        steps += 1
        if steps & 1023 == 0 and time.monotonic() > deadline:
            raise Inconclusive
        assert entry is not None and entry is not tail
        if entry.is_call:
            ok, new_state = _step(state, ops[entry.op])
            if ok and (twin[entry.op] < 0 or linearized >> twin[entry.op] & 1):
                marked = linearized | (1 << entry.op)
                if (marked, new_state) not in cache:
                    cache.add((marked, new_state))
                    stack.append((entry, state))
                    state, linearized = new_state, marked
                    lift(entry)
                    entry = head.next
                    continue
            entry = entry.next
        else:
            if not stack:
                return False
            entry, state = stack.pop()
            linearized &= ~(1 << entry.op)
            unlift(entry)
            entry = entry.next
    return True


# ── smallest failing window ─────────────────────────────────────────────────


def truncate(ops: Sequence[Operation], at: float) -> list[Operation]:
    """The history as seen at time *at*: later invocations dropped, operations still
    running become unknown (unknown reads dropped). Linearizable if *ops* is."""
    cut = []
    for op in ops:
        if op.invoke_ts > at:
            continue
        if op.complete_ts > at:
            if op.op == "get":
                continue
            op = replace(op, result=UNKNOWN, complete_ts=INF, output=None)
        cut.append(op)
    return cut


def window_from(ops: Sequence[Operation], start: float) -> list[Operation]:
    """Operations still running at or after *start*, plus (transitively) every operation
    concurrent with them. Every completed operation left out precedes all of them, so from
    an arbitrary initial state the window is linearizable whenever the history is.

    An operation with no return time (unknown) is kept, with its invocation moved up to
    the window's earliest invocation: taking effect before that point is the same as
    being part of the arbitrary initial state. Unknown operations are prepared, so carry
    no output: two identical ones in a row act as one, so one per gap between the other
    operations is enough."""
    finite = [op for op in ops if op.complete_ts != INF]
    included = {i for i, op in enumerate(finite) if op.complete_ts >= start}
    while included:
        earliest = min(finite[i].invoke_ts for i in included)
        more = {i for i, op in enumerate(finite) if i not in included and op.complete_ts >= earliest}
        if not more:
            break
        included |= more
    if not included:
        return []
    earliest = min(finite[i].invoke_ts for i in included)
    unknown = [op for op in ops if op.complete_ts == INF]
    kinds, pending, clamped = Counter((op.op, op.value) for op in unknown), [], Counter[tuple[str, Any]]()
    for op in unknown:
        if op.invoke_ts <= earliest:  # identical once clamped: one per gap between the others
            clamped[op.op, op.value] += 1
            if clamped[op.op, op.value] > len(included) + len(unknown) - kinds[op.op, op.value] + 1:
                continue
        pending.append(replace(op, invoke_ts=max(op.invoke_ts, earliest)))
    return [finite[i] for i in sorted(included)] + pending


def scan_windows(
    ops: Sequence[Operation], deadline: float, size: int = 128
) -> tuple[list[Operation], bool] | None:
    """Check overlapping stretches of about *size* operations on their own (the first from
    the empty register, the rest from any value). A failing stretch proves a violation
    that the whole-history search could take exponential time to refute, as it must
    rule out every ordering of the operations before it. A passing one proves nothing."""
    ordered = sorted(ops, key=lambda op: op.invoke_ts)
    for i in range(0, len(ordered), max(1, size // 2)):
        if time.monotonic() > deadline:
            return None
        chunk = ordered[i : i + size]
        stop = max([op.complete_ts for op in chunk if op.complete_ts != INF] + [chunk[-1].invoke_ts])
        window = truncate(window_from(ops, ordered[i].invoke_ts) if i else ops, stop)
        try:
            if window and not is_linearizable(window, WILD if i else None, deadline):
                return window, i == 0
        except Inconclusive:
            return None
    return None


def smallest_window(
    ops: Sequence[Operation], deadline: float, from_start: bool = True
) -> tuple[list[Operation], bool]:
    """Shrink a non-linearizable key history: the earliest time it fails by (binary
    search over completion times), then the latest start that still fails from an
    arbitrary initial state. Returns the best window found before *deadline*, and
    whether it starts at the beginning of the history (then it fails from the empty
    register; otherwise it fails from any initial state)."""

    def fails(candidate: Sequence[Operation], initial: Any) -> bool:
        try:
            return not is_linearizable(candidate, initial, deadline)
        except Inconclusive:
            return False

    best = list(ops)
    ends = sorted({op.complete_ts for op in ops if op.complete_ts != INF})
    lo, hi = 0, len(ends) - 1
    while lo <= hi and time.monotonic() < deadline:
        mid = (lo + hi) // 2
        cut = truncate(ops, ends[mid])
        if fails(cut, None if from_start else WILD):
            best, hi = cut, mid - 1
        else:
            lo = mid + 1
    starts = sorted({op.invoke_ts for op in best})
    lo, hi = 0, len(starts) - 1
    while lo <= hi and time.monotonic() < deadline:
        mid = (lo + hi) // 2
        window = window_from(best, starts[mid])
        if window and fails(window, WILD):
            best, lo, from_start = window, mid + 1, False
        else:
            hi = mid - 1
    return sorted(best, key=lambda op: (op.invoke_ts, op.complete_ts)), from_start


# ── whole-history verdict ───────────────────────────────────────────────────


@dataclass
class KeyVerdict:
    key: str
    status: str  # "linearizable" | "violation" | "inconclusive"
    operations: int
    seconds: float
    window: list[Operation] = field(default_factory=list)
    window_from_start: bool = True  # False: the window fails from any initial state


@dataclass
class Verdict:
    status: str  # "linearizable" | "violation" | "inconclusive"
    keys: list[KeyVerdict]
    quorum_error_as: str

    @property
    def violations(self) -> list[KeyVerdict]:
        return [k for k in self.keys if k.status == "violation"]

    @property
    def inconclusive(self) -> list[KeyVerdict]:
        return [k for k in self.keys if k.status == "inconclusive"]


def check(
    ops: Iterable[Operation],
    *,
    budget_s: float = 60.0,
    shrink_budget_s: float = 30.0,
    quorum_error_as: str = FAIL,
    check_del_output: bool = False,
) -> Verdict:
    by_key: dict[str, list[Operation]] = defaultdict(list)
    for op in prepare(ops, quorum_error_as, check_del_output):
        by_key[op.key].append(op)
    results = []
    for key in sorted(by_key):
        key_ops = simplify_unknown(by_key[key], check_del_output)
        started = time.monotonic()
        deadline = started + budget_s
        found = scan_windows(key_ops, started + min(budget_s, max(budget_s / 4, 1.0)))
        status, window, from_start = "violation", list(key_ops), True
        if found:
            window, from_start = found
        else:
            try:
                if is_linearizable(key_ops, None, deadline):
                    status, window = "linearizable", []
            except Inconclusive:
                status, window = "inconclusive", []
        if status == "violation":
            window, from_start = smallest_window(window, time.monotonic() + shrink_budget_s, from_start)
        results.append(KeyVerdict(key, status, len(key_ops), time.monotonic() - started, window, from_start))
    statuses = {r.status for r in results}
    overall = (
        "violation"
        if "violation" in statuses
        else "inconclusive"
        if "inconclusive" in statuses
        else "linearizable"
    )
    return Verdict(overall, results, quorum_error_as)
