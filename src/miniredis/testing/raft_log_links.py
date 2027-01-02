"""The leader's links in the Raft log simulator (``raft_log_sim``), as in
``links.PeerLink``: a request handed to the link to a follower waits in its FIFO queue
until the link starts sending it.

* Handing a request over counts its entries as possibly sent (the leader's ``sent``,
  fix 1); the truth (``handed``) moves when the link starts it and puts it on the network.
* A queued request of an earlier leadership is never started (the product cancels it
  with its sender), nor is one of a crashed node.
* A write that misses its deadline withdraws the queued requests that carry it (or a
  later entry) if no request the link has started carries it: those are never sent, the
  leader counts only the requests left, and drops the entry (answered "not applied").
  A started request is never withdrawn. A withdrawn request's other entries stay in the
  log, and the leader's next request carries them again.
* Checked: a withdrawn request is never delivered.

Mutations: ``withdraw_started`` also withdraws requests the link has started;
``drop_withdrawn_batch`` drops a withdrawn request's earlier entries too.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from itertools import count
from typing import Any

from miniredis.replication.raft_log import ORIGIN, Position
from miniredis.testing.raft_sim import Violation

LINK_START_S = 0.005  # from handing a request to the link to the link sending it


@dataclass(eq=False)
class Request:
    rid: int
    source: str
    target: str
    term: int  # the leadership it belongs to
    message: tuple[Any, ...]
    first: Position  # the entries it carries (ORIGIN, ORIGIN: none)
    last: Position
    start: float  # when the link starts it, unless withdrawn
    started: bool = False
    withdrawn: bool = False


@dataclass
class LinkQueue:
    sim: Any
    slow: dict[tuple[str, str], float] = field(
        default_factory=dict
    )  # scenarios: (leader, peer) -> start delay
    held: dict[tuple[str, str], float] = field(default_factory=dict)  # (leader, peer) -> no start before
    requests: dict[str, list[Request]] = field(default_factory=dict)  # leader -> those carrying entries
    withdrawn: set[int] = field(default_factory=set)
    _pending: dict[int, Request] = field(default_factory=dict)  # handed over, not started
    _ids: Any = field(default_factory=lambda: count(1))

    def reset(self, node_id: str) -> None:
        """A new leadership: the requests of the earlier ones no longer count."""
        self.requests[node_id] = []

    def hand(self, node: Any, peer: str, message: tuple[Any, ...], entries: list[Any]) -> None:
        """The leader hands a request to its link to *peer*; it starts after the requests
        handed before it (FIFO)."""
        link = (node.id, peer)
        free = max([r.start for r in self._pending.values() if (r.source, r.target) == link], default=0.0)
        start = max(self.sim.t, free, self.held.get(link, 0.0)) + self.slow.get(link, LINK_START_S)
        first, last = (entries[0].position, entries[-1].position) if entries else (ORIGIN, ORIGIN)
        request = Request(next(self._ids), node.id, peer, node.leading, message, first, last, start)
        if entries:
            self.requests.setdefault(node.id, []).append(request)
            sent = node.carried if self._mutated("forget_cancelled_sends") else node.sent
            sent[peer] = max(sent.get(peer, ORIGIN), last)
        self._pending[request.rid] = request
        self.sim.at(start, "link_start", request.rid)

    def start(self, rid: int) -> None:
        request = self._pending.get(rid)
        if request is None:
            return  # withdrawn: never sent
        node = self.sim.node(request.source)
        if self.sim.t < node.stalled_until:
            self.sim.at(node.stalled_until, "link_start", rid)  # its event loop is frozen
            return
        del self._pending[rid]
        if not node.up or node.leading != request.term:
            return  # crashed, or cancelled with its sender at the step-down: never sent
        request.started = True
        if request.last > ORIGIN:
            node.handed[request.target] = max(node.handed.get(request.target, ORIGIN), request.last)
        self.sim.send(request.source, request.target, (*request.message, rid))

    def withdraw(self, node: Any, position: Position) -> Position | None:
        """A pending write at *position* missed its deadline. If only queued requests carry
        it (or a later entry), withdraw them and return where the log is truncated;
        None if a request the link has started carries it (outcome unknown)."""
        if self._mutated("forget_cancelled_sends"):  # withdrawing is modelled with fix 1 only
            return None if self.sim.transmitted(node, position) else position
        mine = self.requests.get(node.id, [])
        anyway = self._mutated("withdraw_started")
        taken = [r for r in mine if not r.withdrawn and r.last >= position and (anyway or not r.started)]
        left = {
            peer: max(
                [r.last for r in mine if r.target == peer and not r.withdrawn and r not in taken],
                default=ORIGIN,
            )
            for peer in {r.target for r in taken}
        }
        if any(p >= position for p in [*left.values(), *(p for q, p in node.sent.items() if q not in left)]):
            return None
        for request in taken:
            request.withdrawn = True
            self.withdrawn.add(request.rid)
            self._pending.pop(request.rid, None)
        node.sent.update(left)
        self.sim.stats["withdrawn"] += len(taken)
        if taken and self._mutated("drop_withdrawn_batch"):
            return min([position, *(r.first for r in taken)])  # a position, never an index
        return position

    def check_delivery(self, rid: int) -> None:
        if rid in self.withdrawn:
            raise Violation(f"request {rid} was withdrawn, but delivered")

    def _mutated(self, name: str) -> bool:
        return bool(getattr(self.sim.config, name, False))
