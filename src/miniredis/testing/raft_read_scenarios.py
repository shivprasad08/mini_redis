"""Scripted scenarios for the read simulator (``raft_read_sim``, P6): the windows that
random faults almost never open. Three nodes, no random faults, no loss, no client
reads or writes but the scenario's; n0 leads first.

* ``run_deposed_lease``: n0's link to n2 is cut, so n2 campaigns; as it starts, n0's
  link to n1 is cut too, and n0 is alone with a lease from n1's latest acknowledgement.
  With leader stickiness n1 grants no vote while that lease holds, so n2 is elected only
  after it ends (and n0 has stepped down). Without stickiness n2 is elected at once and
  commits Y while n0's lease holds: a lease read at n0 misses Y, while a ReadIndex read
  at n0 is refused (no majority acknowledges its round), unless it skips the round;
* ``run_unlearned_commit``: n0 commits X with n1 (n2 is cut off) and is cut off before
  n1 learns that X is committed. n1 is elected: until its NOOP is applied its commit is
  behind X, so a read it serves before then misses X;
* ``run_read_joins_inflight`` (M2e): follower n1 sends a ReadIndex request for read R1
  and n0's answer (its commit then) is held. n0 then commits X with n2 while n1 is cut
  off, and read R2 arrives at n1. R2 must wait for the next request; a follower that
  lets it join the one already out serves it at the old index and misses X;
* ``run_late_answer_after_timeout`` (M2e, the timeout path): n1's request Q1 for read R1
  is answered late, past ``REQUEST_TIMEOUT_S``. Meanwhile n1 is cut off, n0 commits X
  with n2, and read R2 arrives at n1 with Q1 still out. At Q1's timeout, Q2 goes with R1
  and R2 (lost: n1 is cut off). Q1's late answer may serve R1 (Q1 was sent after R1
  arrived), never R2: R2 is served from a later request, once n1 has X. A follower whose
  next request shares the abandoned one's reads serves R2 from Q1's answer and misses X.
"""

from __future__ import annotations

import math
from typing import Any

from miniredis.testing.raft_read_sim import REQUEST_TIMEOUT_S, ReadSimConfig, ReadSimulation
from miniredis.testing.raft_sim import Violation


def _scenario(seed: int, **config: Any) -> ReadSimulation:
    sim = ReadSimulation(
        seed, ReadSimConfig(nodes=3, faults=False, loss=0.0, read_every_s=math.inf, **config)
    )
    sim.quiet_until = math.inf
    for node_id in sim.ids:
        sim.at(sim.rng.uniform(0, sim.config.tick_s), "tick", node_id)
    sim.campaigners = {"n0"}
    sim.await_leader(0.0)
    n0 = sim.node("n0")
    if not sim.run_until(sim.t + 3, lambda: all(sim.node(n).log.applied == n0.log.last() for n in sim.ids)):
        raise Violation("the first leader's NOOP was not applied everywhere")
    return sim


def _commit_write(sim: ReadSimulation, node_id: str, within_s: float = 2.0) -> bool:
    node = sim.node(node_id)
    sim.client_write(node)
    x = node.log.last()
    return sim.run_until(sim.t + within_s, lambda: node.log.commit >= x)


def run_read_joins_inflight(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, **config)
    n1, send = sim.node("n1"), sim.send
    held: list[Any] = []

    def hold(source: str, target: str, message: Any) -> None:
        if target == "n1" and isinstance(message, tuple) and message[0] == "ri_reply" and not held:
            held.append(message)
        else:
            send(source, target, message)

    setattr(sim, "send", hold)  # noqa: B010  (restored below)
    sim.client_read(n1)  # R1
    request = sim.ri_out.get("n1")
    if not sim.run_until(sim.t + 0.3, lambda: bool(held)):
        raise Violation("n0 did not answer n1's ReadIndex request")
    sim.cut.add(frozenset({"n0", "n1"}))
    committed = _commit_write(sim, "n0", within_s=0.3)
    x = sim.node("n0").log.commit
    sim.client_read(n1)  # R2: X was committed before it arrived
    window = int(committed and sim.ri_out.get("n1") is request and n1.log.applied < x)
    before = sim.stats["follower"]
    sim.handle(n1, "n0", held[0])  # a Violation here: R2 served at the old index
    sim.cut.clear()
    setattr(sim, "send", send)  # noqa: B010
    sim.run_until(sim.t + 2.5)
    return {
        **sim.stats,
        "x_committed": int(committed),
        "window": window,
        "served": sim.stats["follower"] - before,
    }


def run_late_answer_after_timeout(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, **config)
    n0, n1, send = sim.node("n0"), sim.node("n1"), sim.send
    held: list[Any] = []

    def hold(source: str, target: str, message: Any) -> None:
        if target == "n1" and isinstance(message, tuple) and message[0] == "ri_reply" and not held:
            held.append(message)
        else:
            send(source, target, message)

    setattr(sim, "send", hold)  # noqa: B010  (restored below)
    sim.client_read(n1)  # R1
    q1 = sim.ri_out["n1"]
    if not sim.run_until(sim.t + 0.2, lambda: bool(held)):
        raise Violation("n0 did not answer n1's ReadIndex request")
    sim.cut.add(frozenset({"n0", "n1"}))
    committed = _commit_write(sim, "n0", within_s=0.2)
    x = n0.log.commit
    sim.client_read(n1)  # R2: X was committed before it arrived, Q1 is still out
    r2 = sim.reads[-1]
    window = int(committed and sim.ri_out.get("n1") is q1 and n1.log.applied < x)
    sim.run_until(q1.started + REQUEST_TIMEOUT_S + 0.01)  # Q1 abandoned: Q2 goes, and is lost
    replaced = int(sim.ri_out.get("n1") not in (None, q1))
    before = sim.stats["follower"]
    sim.handle(n1, "n0", held[0])  # Q1's late answer: a Violation here if it serves R2
    late = {"late_served": sim.stats["follower"] - before, "r2_waits": int(r2.stage == "asked")}
    sim.cut.clear()
    setattr(sim, "send", send)  # noqa: B010
    sim.run_until(sim.t + 2.5)
    return {
        **sim.stats,
        **late,
        "x_committed": int(committed),
        "window": window,
        "replaced": replaced,
        "served": sim.stats["follower"] - before,
    }


def run_deposed_lease(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, **config)
    n0, n2 = sim.node("n0"), sim.node("n2")
    sim.cut.add(frozenset({"n0", "n2"}))
    sim.campaigners = {"n2"}
    cut_at = n2.now(sim.t)

    def campaigning() -> bool:  # a pre-vote round started since the cut (granted or not)
        started = n2.core._round
        return started is not None and started[2] > cut_at

    if not sim.run_until(sim.t + 6, campaigning):
        raise Violation("n2 did not campaign")
    sim.cut.add(frozenset({"n0", "n1"}))
    elected = sim.run_until(sim.t + 8, lambda: n2.leading != 0 and n2.ready)
    committed = elected and _commit_write(sim, "n2")
    lease_at_n0 = int(n0.core.lease_valid(n0.now(sim.t)))
    before = sim.stats["lease"] + sim.stats["read_index"]
    sim.client_read(n0)  # a Violation here: n0 served a read that misses n2's write
    sim.run_until(sim.t + 2.5)
    return {
        **sim.stats,
        "n2_elected": int(elected),
        "y_committed": int(committed),
        "n0_lease_valid": lease_at_n0,
        "n0_served": sim.stats["lease"] + sim.stats["read_index"] - before,
    }


def run_unlearned_commit(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, **config)
    n0, n1 = sim.node("n0"), sim.node("n1")
    sim.cut.add(frozenset({"n0", "n2"}))
    if not _commit_write(sim, "n0"):
        raise Violation("n0 did not commit X with n1")
    sim.cut.add(frozenset({"n0", "n1"}))  # n0's commit notice to n1 is lost
    x = n0.log.commit
    unlearned = int(n1.log.commit < x)
    sim.campaigners = {"n1"}
    if not sim.run_until(sim.t + 8, lambda: n1.leading != 0):
        raise Violation("n1 was not elected")
    behind = int(n1.log.commit < x and not n1.ready)
    before = sim.stats["lease"] + sim.stats["read_index"]
    sim.client_read(n1)  # a Violation here: n1 served a read that misses X
    sim.run_until(sim.t + 2.5)
    return {
        **sim.stats,
        "x_unlearned": unlearned,
        "n1_behind_at_election": behind,
        "n1_served": sim.stats["lease"] + sim.stats["read_index"] - before,
    }
