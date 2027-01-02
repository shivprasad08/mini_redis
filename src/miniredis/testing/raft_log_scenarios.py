"""Scripted scenarios for the Raft log simulator (``raft_log_sim``, P5): the windows
that random faults almost never open.

* ``run_figure_8`` (Raft paper, Figure 8): a leader must not commit an entry of an
  older term by counting replicas;
* ``run_stale_voter``: a voter that holds a committed entry it has not applied yet must
  still refuse a candidate without it;
* ``run_step_down_in_flight`` (item (p) stress, seed 1): the leader steps down with a
  request in flight whose reply is lost, and with a second write that never left it.
  The first must stay counted as sent (fix 1: an entry counts as sent once its request
  is sent) and nothing may be dropped after the step-down (fix 2: the truncate
  invariant); otherwise the next leader commits a write answered "not applied";
* ``run_disk_failure``: a follower's disk write fails as entries arrive. It must halt
  with its log unchanged (disk before memory); a follower that keeps them in memory
  only acknowledges an entry it does not hold on disk, and loses it at its restart;
* ``run_resent_before_fsync`` (P9 b): a follower's fsync of X has not returned when
  the leader resends X. The resent request only matches X in memory: the follower must
  still answer only once X is durable. A follower that answers it from memory lets the
  leader commit X, then loses X when it crashes with the leader;
* ``run_withdrawn_batch``: a write whose requests are all still queued in the leader's
  links at its deadline is withdrawn and answered "not applied"; an earlier write the
  same requests carry, already sent, stays and is sent again (never dropped).
"""

from __future__ import annotations

import math
from typing import Any

from miniredis.testing.raft_log_sim import BATCH, LogSimConfig, LogSimulation, Violation


def _scenario(
    seed: int,
    batch: int = BATCH,
    sim_class: type[LogSimulation] = LogSimulation,
    config_class: type[LogSimConfig] = LogSimConfig,
    **config: Any,
) -> LogSimulation:
    """5 nodes, no random faults, no loss, no client writes but the scenario's; n0 leads."""
    sim = sim_class(seed, config_class(nodes=5, faults=False, loss=0.0, batch=batch, **config))
    sim.quiet_until = math.inf
    for node_id in sim.ids:
        sim.at(sim.rng.uniform(0, sim.config.tick_s), "tick", node_id)
    sim.campaigners = {"n0"}
    sim.await_leader(0.0)
    if not sim.run_until(
        sim.t + 3, lambda: all(sim.node(n).log.applied == (sim.node("n0").log.last()) for n in sim.ids)
    ):
        raise Violation("the first leader's NOOP was not applied everywhere")
    return sim


def _elect(sim: LogSimulation, winner: str, within_s: float = 8.0) -> bool:
    sim.campaigners = {winner}
    return sim.run_until(sim.t + within_s, lambda: sim.node(winner).leading != 0)


def run_figure_8(seed: int, **config: Any) -> dict[str, int]:
    """Raft paper, Figure 8, with one entry per request: n0 (leader) sends entry X to n1
    only and crashes; n4 is elected and appends its NOOP alone; n0 restarts, is elected
    and sends X to n2 one request before its own NOOP. If n0 commits X by counting
    replicas (X is from an older term) and crashes, n4 can be elected without X: the
    commit rule must wait for n0's NOOP. Ends with a Violation only if a rule is broken."""
    sim = _scenario(seed, batch=1, **config)
    n0, n4 = sim.node("n0"), sim.node("n4")
    sim.groups = {"n0": 0, "n1": 0, "n2": 1, "n3": 1, "n4": 1}
    sim.client_write(n0)
    x = n0.log.last()
    sim.run_until(sim.t + 0.2)
    n0.up = False
    if not _elect(sim, "n4"):
        raise Violation("n4 was not elected while n0 was down")
    sim.groups = {"n0": 0, "n1": 0, "n2": 0, "n3": 2, "n4": 1}  # n4's NOOP reaches no one
    n4.up = False
    sim._on_restart("n0")
    if not _elect(sim, "n0"):
        raise Violation("n0 was not re-elected")
    sim.run_until(sim.t + 3, lambda: n0.log.commit >= x)
    n0.up = False  # with X committed (by its NOOP, or wrongly by counting)
    sim._on_restart("n4")
    sim.groups = {"n0": 0, "n1": 0, "n2": 1, "n3": 1, "n4": 1}
    _elect(sim, "n4")  # possible only while n2 lacks n0's NOOP: then X must not be committed
    return {**sim.stats, "n4_reelected": int(n4.leading != 0)}


def run_stale_voter(seed: int, **config: Any) -> dict[str, int]:
    """n0 commits X with n1 and n2 (n3 and n4 cannot hear it), and its commit notices are
    lost: n1 and n2 hold X but have not applied it. n0 crashes and n3 campaigns. n1 and
    n2 must refuse it (its log ends before X): only the last log entry counts, never
    the applied position."""
    sim = _scenario(seed, **config)
    n0 = sim.node("n0")
    sim.cut |= {frozenset({"n0", "n3"}), frozenset({"n0", "n4"})}
    sim.client_write(n0)
    x = n0.log.last()
    if not sim.run_until(sim.t + 2, lambda: n0.log.commit >= x):
        raise Violation("n0 did not commit with n1 and n2")
    sim.groups = {"n0": 1, "n1": 0, "n2": 0, "n3": 0, "n4": 0}  # its notices in flight are lost
    sim.run_until(sim.t + 0.1)
    n0.up = False
    sim.cut.clear()
    won = _elect(sim, "n3", within_s=6.0)
    return {**sim.stats, "n3_elected": int(won)}


def run_step_down_in_flight(seed: int, **config: Any) -> dict[str, int]:
    """n0 sends X to n1 only (n2-n4 are down, so those sends are refused) and n1's reply is
    lost; n1 then crashes, and n0 appends Y, which no peer can be sent. n0's lease
    expires: it steps down with X in flight and Y never sent. n1 restarts with X, is
    elected with n2 and n3, and commits X. Ends with a Violation only if a rule is broken."""
    sim = _scenario(seed, **config)
    n0, n1 = sim.node("n0"), sim.node("n1")
    for down in ("n2", "n3", "n4"):
        sim.node(down).up = False
    send = sim.send

    def lose_n1_replies(source: str, target: str, message: Any) -> None:
        if not (source == "n1" and isinstance(message, tuple) and message[0] == "ae_reply"):
            send(source, target, message)

    sim.send = lose_n1_replies  # type: ignore[method-assign]
    sim.client_write(n0)
    x = n0.log.last()
    if not sim.run_until(sim.t + 1, lambda: n1.log.contains(x)):
        raise Violation("X did not reach n1")
    n1.up = False
    sim.send = send  # type: ignore[method-assign]
    sim.client_write(n0)
    y = n0.log.last()
    if y == x:
        raise Violation("n0 did not take Y")
    if not sim.run_until(sim.t + 3, lambda: n0.leading == 0):
        raise Violation("n0 did not step down")
    for node_id in ("n1", "n2", "n3"):
        sim._on_restart(node_id)
    sim.cut.clear()
    if not _elect(sim, "n1"):
        raise Violation("n1 was not elected")
    sim.run_until(sim.t + 3, lambda: all(sim.node(n).log.applied >= x for n in ("n0", "n1", "n2", "n3")))
    return {**sim.stats, "x_applied": int(n1.log.applied >= x)}


def run_disk_failure(seed: int, **config: Any) -> dict[str, int]:
    """n0 sends X to n1 and n2 only (n3 and n4 cannot hear it); n2's disk write of X
    fails. Then n0 and n1 crash, n2 restarts (from its disk) and n3 campaigns: elected
    with n2 and n4, it lacks X, so X must not have been committed. Ends with a Violation
    only if a rule is broken."""
    sim = _scenario(seed, **config)
    n0, n3 = sim.node("n0"), sim.node("n3")
    sim.cut |= {frozenset({"n0", "n3"}), frozenset({"n0", "n4"})}
    sim.disk_fails = {"n2"}
    sim.client_write(n0)
    x = n0.log.last()
    sim.run_until(sim.t + 2, lambda: n0.log.commit >= x)
    committed = n0.log.commit >= x
    sim.groups = {"n0": 1, "n1": 1, "n2": 0, "n3": 0, "n4": 0}  # what n0 has in flight is lost
    sim.run_until(sim.t + 0.1)
    sim.node("n0").up = sim.node("n1").up = sim.node("n2").up = False
    sim._on_restart("n2")
    sim.cut.clear()
    _elect(sim, "n3")  # possible: n2 and n4 lack X, so X must not be committed
    return {**sim.stats, "x_committed": int(committed), "n3_elected": int(n3.leading != 0)}


def run_resent_before_fsync(
    seed: int, ack_matched_before_durable: bool = False, **config: Any
) -> dict[str, int]:
    """n0 sends X to n1 and n2 only (n3 and n4 cannot hear it). n2 takes X into memory but
    its fsync does not return in this window, so it does not answer; n0 resends X after
    its request timeout. The resent request writes nothing new (X is already in n2's
    memory). n0 and n2 then crash, n2 restarts from its disk (without X) and n3
    campaigns: elected with n2 and n4, it lacks X, so X must not have been committed.
    Mutated (*ack_matched_before_durable*, the gap before P9 b's follower guard): n2
    answers the resent request from memory. Ends with a Violation only if a rule is broken."""
    sim = _scenario(seed, **config)
    n0, n2, n3 = sim.node("n0"), sim.node("n2"), sim.node("n3")
    sim.cut |= {frozenset({"n0", "n3"}), frozenset({"n0", "n4"})}
    on_append, send = sim.on_append, sim.send
    resent = 0

    def slow_disk(node: Any, source: str, term: int, prev: Any, entries: Any, commit: Any) -> None:
        nonlocal resent
        if node.id != "n2":
            on_append(node, source, term, prev, entries, commit)
            return
        matched = bool(entries) and node.log.contains(entries[-1].position)
        resent += int(matched)
        stored, replies = node.stored, []
        setattr(sim, "send", lambda s, t, m: replies.append((s, t, m)))  # noqa: B010
        try:
            on_append(node, source, term, prev, entries, commit)
        finally:
            setattr(sim, "send", send)  # noqa: B010
            node.stored = stored  # nothing reached its disk
        if matched and ack_matched_before_durable:
            for reply in replies:
                send(*reply)  # answered from memory
        # otherwise the reply waits for the fsync, which does not return in this window

    setattr(sim, "on_append", slow_disk)  # noqa: B010
    sim.client_write(n0)
    x = n0.log.last()
    sim.run_until(sim.t + 1, lambda: n0.log.commit >= x)
    committed = n0.log.commit >= x
    setattr(sim, "on_append", on_append)  # noqa: B010
    sim.groups = {"n0": 1, "n1": 0, "n2": 0, "n3": 0, "n4": 0}  # what n0 has in flight is lost
    sim.run_until(sim.t + 0.1)
    n0.up = n2.up = False  # n2's unsynced X is gone
    sim._on_restart("n2")
    sim.cut.clear()
    _elect(sim, "n3")  # possible: n2 and n4 lack X, so X must not be committed
    return {**sim.stats, "x_committed": int(committed), "resent": resent, "n3_elected": int(n3.leading != 0)}


def run_withdrawn_batch(
    seed: int, fast: frozenset[str] = frozenset(), then_write: bool = False, **config: Any
) -> dict[str, int]:
    """n0 sends Y to every follower and their replies are lost; 1 s later n0 appends X
    while its links are slow (except to the *fast* followers), so every request carrying
    X also carries Y and waits in a link. At Y's deadline Y is answered unknown (it was
    sent); at X's, X is withdrawn and dropped ("not applied") unless a fast link started
    a request carrying it. The replies then flow again and Y must be committed. With
    *then_write*, a next write Z takes X's position (X never left n0) and is committed.
    Ends with a Violation only if a rule is broken."""
    sim = _scenario(seed, **config)
    n0 = sim.node("n0")
    send = sim.send

    def lose_replies(source: str, target: str, message: Any) -> None:
        if not (target == "n0" and isinstance(message, tuple) and message[0] == "ae_reply"):
            send(source, target, message)

    sim.send = lose_replies  # type: ignore[method-assign]
    sim.client_write(n0)
    y = n0.log.last()
    if not sim.run_until(sim.t + 1, lambda: all(sim.node(n).log.contains(y) for n in sim.ids)):
        raise Violation("Y did not reach every follower")
    sim.links.slow = {("n0", peer): 10.0 for peer in sim.ids if peer != "n0" and peer not in fast}
    sim.client_write(n0)
    x = n0.log.last()
    if x == y:
        raise Violation("n0 did not take X")
    sim.run_until(sim.t + 2.5, lambda: x not in n0.pending)
    stats = {
        "x_not_applied": int(not n0.log.contains(x)),
        "x_reached": int(sim.node(min(fast or {"n1"})).log.contains(x)),
    }
    sim.send = send  # type: ignore[method-assign]
    sim.links.slow = {}
    sim.run_until(sim.t + 3, lambda: all(sim.node(n).log.applied >= y for n in sim.ids))
    stats["y_applied"] = int(all(sim.node(n).log.applied >= y for n in sim.ids))
    if then_write:
        sim.client_write(n0)
        z = n0.log.last()
        stats["z_at_x"] = int(z == x)
        stats["z_applied"] = int(
            sim.run_until(sim.t + 3, lambda: all(sim.node(n).log.applied >= z for n in sim.ids))
        )
    return {**sim.stats, **stats}
