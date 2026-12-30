"""P5: when the leader may answer "not applied" (item (p) stress, seed 1).

A leader stepped down (lease expired) while an AppendEntries carrying a write was in
flight; cancelling the send made it forget the entry had left, so it dropped the entry
and answered "not applied" although the followers held it, and the next leader
committed it. Two rules close that, each tested here on its own:

* fix 1: a request's entries count as transmitted from the moment it is handed to the
  link, whatever happens after (cancellation, timeout, error); only ``NotSent`` (refused
  before sending) takes that back, or withdrawing the request while it is still queued
  in the link (``PeerLink.withdraw``: never once the link has started sending it). The
  withdrawn request's other entries are sent again, in order, by the next request;
* fix 2: a leader that stepped down never drops an entry, and outside AppendEntries
  a log is truncated only by the leader of the entry's term (the truncate invariant:
  anything else halts the node).

An AppendEntries conflict at or below the commit (divergent committed histories)
halts the node too, with nothing truncated.
"""

from __future__ import annotations

import asyncio

import pytest

from miniredis.ledger_log import NOOP
from miniredis.links import NotSent, PeerLink
from miniredis.replication.log_replicator import LogReplicator, NotLeading
from miniredis.replication.node_log import NodeLog, OutcomeUnknown, Write
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import Entry, LogSafetyError
from miniredis.storage import Store

PEERS = ["127.0.0.1:1", "127.0.0.1:2"]


def _leader(answer) -> LogReplicator:
    """A term-3 leader of three whose every AppendEntries gets *answer* (a future factory)."""
    log = LogReplicator(
        NodeLog(Store(), None),
        PEERS,
        total_cluster_size=3,
        write_mode="quorum",
        write_timeout_seconds=5,
        epoch=3,
        node_id="n1",
    )
    log._call = lambda target, request: answer()  # type: ignore[method-assign]
    return log


def _pending() -> asyncio.Future:
    return asyncio.get_running_loop().create_future()  # in flight: never answered


def _failed(exc: BaseException):
    def answer() -> asyncio.Future:
        future = _pending()
        future.set_exception(exc)
        return future

    return answer


async def _propose(log: LogReplicator):
    log.start()  # the senders' first request carries the NOOP and this write
    entry, future, _ = log.propose(Write("SET", b"k", b"v"), lambda e: "ok")
    await asyncio.sleep(0.05)
    return entry, future


async def test_an_entry_in_flight_stays_transmitted_after_a_step_down() -> None:
    """Fix 1 alone: the cancelled send still counts (seed 1's root cause)."""
    log = _leader(_pending)
    entry, future = await _propose(log)
    assert log.transmitted(entry.position)
    await log.aclose()  # step-down: the senders are cancelled mid-call
    assert log.transmitted(entry.position), "a cancelled send may have arrived"
    with pytest.raises(OutcomeUnknown, match="stepped down"):
        await future


@pytest.mark.parametrize(
    "answer,transmitted",
    [
        (_failed(TimeoutError()), True),
        (_failed(RuntimeError("UNAVAILABLE after sending")), True),
        (_failed(ConnectionError("reset by peer")), True),  # not provably before sending
        (_failed(NotSent("partitioned")), False),
    ],
    ids=["timeout", "error", "connection_error", "not_sent"],
)
async def test_only_a_refusal_before_sending_leaves_an_entry_untransmitted(answer, transmitted) -> None:
    log = _leader(answer)
    entry, _ = await _propose(log)
    assert log.transmitted(entry.position) is transmitted
    await log.aclose()


async def test_a_refused_request_does_not_count_before_its_sender_resumes() -> None:
    """The drop decision can run while a NotSent request is still in ``_inflight``."""
    log = _leader(_failed(NotSent("partitioned")))
    log.start()
    entry, _, _ = log.propose(Write("SET", b"k", b"v"), lambda e: "ok")
    await asyncio.sleep(0)  # the senders handed the request over; they have not resumed
    assert not log.transmitted(entry.position)
    assert log.drop_unsent(entry.position)
    await log.aclose()


async def test_a_stepped_down_leader_never_drops_even_a_never_sent_entry() -> None:
    """Fix 2 alone: every send was refused before sending (provably never sent), yet
    after the step-down the entry stays and its outcome is unknown."""
    log = _leader(_failed(NotSent("partitioned")))
    entry, future = await _propose(log)
    assert not log.transmitted(entry.position)
    await log.aclose()
    assert not log.drop_unsent(entry.position)
    assert log.node_log.log.contains(entry.position)
    with pytest.raises(OutcomeUnknown):
        await future


async def test_a_closed_replicator_refuses_a_proposal_and_appends_nothing() -> None:
    """Shutdown backstop: a write that reaches a closed replicator is refused before the
    append (in the same synchronous step), so "not primary" is true: nothing was written."""
    log = _leader(_pending)
    await _propose(log)
    await log.aclose()
    last = log.node_log.last()
    with pytest.raises(NotLeading):
        log.propose(Write(NOOP), lambda entry: None)
    assert log.node_log.last() == last


def _node_log() -> tuple[NodeLog, list[str]]:
    halts: list[str] = []
    node_log = NodeLog(Store(), None)
    node_log.on_safety_violation = halts.append
    node_log.leader_term = 3
    return node_log, halts


@pytest.mark.parametrize("leader_term", [None, 4], ids=["not_leading", "leading_a_later_term"])
async def test_a_truncate_outside_append_entries_halts_the_node(leader_term) -> None:
    node_log, halts = _node_log()
    entry, _, _ = node_log.append(3, Write("SET", b"k", b"v"), lambda e: None)
    node_log.leader_term = leader_term
    assert node_log.drop_unsent(entry.position) == []
    assert node_log.log.contains(entry.position), "nothing was truncated"
    assert len(halts) == 1 and f"truncate at {entry.position}" in halts[0]


async def test_the_leader_of_the_entrys_term_may_drop_it() -> None:
    node_log, halts = _node_log()
    entry, _, _ = node_log.append(3, Write("SET", b"k", b"v"), lambda e: None)
    assert [e.position for e in node_log.drop_unsent(entry.position)] == [entry.position]
    assert halts == []


async def test_an_append_entries_conflict_below_the_commit_halts_and_truncates_nothing() -> None:
    node_log, halts = _node_log()
    first, _, _ = node_log.append(3, Write("SET", b"a", b"1"), lambda e: None)
    second, _, _ = node_log.append(3, Write("SET", b"b", b"2"), lambda e: None)
    node_log.advance_commit(second.position)
    before = list(node_log.log.entries)
    with pytest.raises(LogSafetyError):
        node_log.accept(first.position, [Entry(4, 1, Write(NOOP))], (4, 1))
    assert node_log.log.entries == before and node_log.commit == second.position, "nothing truncated"
    assert len(halts) == 1 and "conflict at or below the commit" in halts[0]


class _Peer:
    """A fake AppendEntries stub: records every request it receives; a call blocks until
    *release* is set when *hold* says so."""

    def __init__(self, hold=lambda request: False) -> None:
        self.received: list[list[tuple[int, int]]] = []
        self.release = asyncio.Event()
        self.hold = hold

    async def AppendEntries(self, request):  # noqa: N802 (the gRPC method name)
        self.received.append([(e.term, e.seq) for e in request.entries])
        if self.hold(request):
            await self.release.wait()
        last = request.entries[-1] if request.entries else None
        return replication_pb2.AppendEntriesReply(
            term=3,
            success=True,
            match_term=last.term if last else request.prev_term,
            match_seq=last.seq if last else request.prev_seq,
        )


def _linked_leader(hold) -> tuple[LogReplicator, dict[str, PeerLink], dict[str, _Peer]]:
    """A leader whose AppendEntries go through real PeerLinks to fake peers."""
    log = _leader(_pending)
    del log._call  # the real one: through the links
    links = {target: PeerLink("n1", target, target, incarnation="i") for target in PEERS}
    peers = {target: _Peer(hold) for target in PEERS}
    for target, link in links.items():
        link._stub = peers[target]
    log._links = dict(links)
    return log, links, peers


async def _close(log: LogReplicator, links: dict[str, PeerLink], peers: dict[str, _Peer]) -> None:
    for peer in peers.values():
        peer.release.set()
    await log.aclose()
    for link in links.values():
        await link.close()


async def test_a_queued_request_is_withdrawn_and_its_other_entries_are_resent_in_order() -> None:
    """Each link is busy with an earlier message, so the request carrying [NOOP, E1, E2]
    waits in it. E2 misses its deadline: the request is withdrawn (never sent) and E2
    dropped; the next request carries NOOP and E1 again, in order, and E2 never leaves."""
    log, links, peers = _linked_leader(hold=lambda request: not request.leader_id)
    for link in links.values():
        link.submit("AppendEntries", replication_pb2.AppendEntriesRequest())  # the busy one
    await asyncio.sleep(0.01)
    log.start()
    noop = log.node_log.last()
    e1, _, _ = log.propose(Write("SET", b"a", b"1"), lambda e: "ok")
    e2, _, _ = log.propose(Write("SET", b"b", b"2"), lambda e: "ok")
    await asyncio.sleep(0.05)  # the senders handed [NOOP, E1, E2] to the busy links
    assert log.transmitted(e2.position), "handed over: counts as possibly sent"
    assert all(link.backlog == 1 for link in links.values())
    assert log.drop_unsent(e2.position)
    assert not log.node_log.log.contains(e2.position) and log.node_log.log.contains(e1.position)
    assert not log.transmitted(e1.position) and not log.transmitted(e2.position)
    for peer in peers.values():
        peer.release.set()
    await asyncio.sleep(0.5)  # the busy message ends; the sender retries
    for peer in peers.values():
        sent = [request for request in peer.received if request]
        assert sent[0] == [noop, e1.position], "the remaining entries, in order, nothing skipped"
        assert all(e2.position not in request for request in peer.received), "E2 never left"
    assert log.node_log.commit >= e1.position, "E1 is committed"
    await _close(log, links, peers)


async def test_a_request_the_link_has_started_is_never_withdrawn() -> None:
    """The link is sending the request carrying E (its peer has not answered): E stays
    possibly sent, so it is never dropped and its outcome is unknown."""
    log, links, peers = _linked_leader(hold=lambda request: True)
    entry, _ = await _propose(log)
    assert all(peer.received for peer in peers.values()), "the links started the requests"
    assert not any(link.withdrawable(log._inflight[target][1]) for target, link in links.items())
    assert not log.drop_unsent(entry.position)
    assert log.transmitted(entry.position) and log.node_log.log.contains(entry.position)
    await _close(log, links, peers)


async def test_a_link_withdraws_a_queued_request_but_never_a_started_one() -> None:
    peer = _Peer(hold=lambda request: True)
    link = PeerLink("n1", "n2", "127.0.0.1:2", incarnation="i")
    link._stub = peer
    first = link.submit("AppendEntries", replication_pb2.AppendEntriesRequest(leader_id="first"))
    second = link.submit("AppendEntries", replication_pb2.AppendEntriesRequest(leader_id="second"))
    await asyncio.sleep(0.01)
    assert len(peer.received) == 1, "stop-and-wait: the second waits"
    assert not link.withdrawable(first) and not link.withdraw(first), "started: may reach the peer"
    assert link.withdrawable(second) and link.withdraw(second)
    with pytest.raises(NotSent, match="withdrawn"):
        await second
    assert not link.withdraw(second), "once only"
    peer.release.set()
    await first
    await asyncio.sleep(0.05)
    assert len(peer.received) == 1, "the withdrawn request never left"
    await link.close()
