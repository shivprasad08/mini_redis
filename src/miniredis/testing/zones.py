"""A fast, sound proof that a register history is not linearizable (Gibbons & Korach).

Every SET in a chaos history writes a value nothing else writes, so the register holds
each value during one contiguous stretch. Over all operations that wrote or read a value,
let *first_end* be the earliest completion and *last_start* the latest invocation:

* first_end < last_start: the register held the value during that whole interval;
* otherwise all those operations overlap, and the value may have been held only briefly
  at some point between last_start and first_end.

Two intervals of the first kind that overlap, or one of the second kind inside one of the
first, cannot both be true. This shows an acknowledged write that was rolled back (a later
read returns the older value) and two primaries answering at once (reads give A, B, A).

A conflict is a proof however failed writes are counted: a write that was read took
effect, whatever its reply said, and a failed or unknown write nobody read is ignored. So
item (a), a refused write that a replica kept, is never the reason. No conflict proves
nothing: DELs and absent reads are not looked at. The search in ``linearizability`` decides.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass

from miniredis.testing.linearizability import OK, Operation


@dataclass(frozen=True)
class Conflict:
    key: str
    held: str  # the register held this value from held_from to held_until
    held_from: float
    held_until: float
    other: str  # and this value was in effect inside that interval

    def describe(self) -> str:
        span = (self.held_until - self.held_from) / 1e6
        return f"{self.key} held {self.held!r} for {span:.0f} ms, but {self.other!r} was in effect in between"


def conflicts(ops: Iterable[Operation]) -> list[Conflict]:
    """One conflict per value whose stretch contradicts an earlier one; empty if none."""
    by_value: dict[tuple[str, str], list[Operation]] = defaultdict(list)
    for op in ops:
        if op.op in ("get", "set") and op.value is not None and (op.op == "set" or op.result == OK):
            by_value[op.key, op.value].append(op)
    held: dict[str, list[tuple[float, float, str]]] = defaultdict(list)
    brief: dict[str, list[tuple[float, float, str]]] = defaultdict(list)
    for (key, value), group in by_value.items():
        writes = [op for op in group if op.op == "set"]
        if len(writes) != 1:
            continue  # not unique (or never written here): the argument does not hold
        ends = [op.complete_ts for op in group if op.result == OK]
        if not ends:
            continue
        first_end, last_start = min(ends), max(op.invoke_ts for op in group)
        if first_end < last_start:
            held[key].append((first_end, last_start, value))
        else:
            brief[key].append((last_start, first_end, value))
    found = []
    for key in sorted(held):
        longest: tuple[float, float, str] | None = None
        kept = []  # the held stretches, without those inside an earlier one
        for start, end, value in sorted(held[key]):
            if longest is not None and start < longest[1]:
                found.append(Conflict(key, longest[2], longest[0], longest[1], value))
            if longest is None or end > longest[1]:
                longest = (start, end, value)
                kept.append(longest)
        position = 0
        for start, end, value in sorted(brief[key]):
            # The last stretch that began before this value: the longest-lasting so far.
            while position < len(kept) and kept[position][0] < start:
                position += 1
            if position and end < kept[position - 1][1]:
                a, b, holder = kept[position - 1]
                found.append(Conflict(key, holder, a, b, value))
    return found
