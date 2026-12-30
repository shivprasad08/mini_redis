"""Scripted scenarios for the snapshot simulator (``raft_snapshot_sim``, P7): the window
each mutation needs, opened on every seed (random faults open them on some seeds only).

Three nodes, no random faults, no loss, no client writes but the scenario's; n0 leads.
Each returns the simulation's stats (plus what it checked) and raises ``Violation``
only if a rule is broken.

* ``run_crash_before_durable``: the first node to capture a snapshot crashes before it
  is written. It must restart from its log (mutation ``cut_before_durable``: the log was already
  cut, the entries are lost);
* ``run_overlapping_install``: n2 holds entries it does not know are committed when the
  leader's snapshot of them arrives. It keeps the log after the snapshot and applies
  nothing the snapshot holds (mutation ``replay_overlap``: it applies them again);
* ``run_restart_with_trail``: n1 restarts from a snapshot whose log keeps entries
  before it, and replays after the snapshot only (``replay_overlap`` again);
* ``run_stale_install``: n2 gets the leader's snapshot a second time, once it has moved
  on. It must refuse it (mutation ``install_older``: its commit goes back);
* ``run_retry_after_install``: n2 installs a snapshot, then a client's retry of a write
  the snapshot holds is committed. The table must answer it (mutation
  ``no_session_table``: n2 applies it again);
* ``run_uncommitted_snapshot``: n0 is cut off with writes it cannot commit, crashes and
  restarts after n1 is elected. Its snapshots hold committed entries only (mutation
  ``snapshot_uncommitted``: they hold its early-applied writes, which n1 never commits);
* ``run_snapshot_during_stream``: n0 takes a newer snapshot while it streams one to n2.
  The streamed file stays until the stream ends (mutation ``unpinned_stream``).
"""

from __future__ import annotations

import math
from typing import Any

from miniredis.testing.raft_sim import Violation
from miniredis.testing.raft_snapshot_sim import SnapSimConfig, SnapSimulation

AE = ("ae", "ae_reply")


def _scenario(seed: int, **config: Any) -> SnapSimulation:
    defaults: dict[str, Any] = {"snap_every": 3, "trail": 0, "retry": 0.0, **config}
    sim = SnapSimulation(seed, SnapSimConfig(nodes=3, faults=False, loss=0.0, **defaults))
    sim.quiet_until = math.inf
    for node_id in sim.ids:
        sim.at(sim.rng.uniform(0, sim.config.tick_s), "tick", node_id)
    sim.campaigners = {"n0"}
    sim.await_leader(0.0)
    if not sim.run_until(
        sim.t + 3, lambda: all(sim.node(n).log.applied == sim.node("n0").log.last() for n in sim.ids)
    ):
        raise Violation("the first leader's NOOP was not applied everywhere")
    return sim


def _writes(sim: SnapSimulation, count: int) -> None:
    for _ in range(count):
        sim.client_write(sim.node("n0"))


def _converge(sim: SnapSimulation, within_s: float = 3.0) -> None:
    leader = sim.stable_leader() or "n0"
    last = sim.node(leader).log.last
    if not sim.run_until(sim.t + within_s, lambda: all(sim.node(n).log.applied == last() for n in sim.ids)):
        raise Violation("the logs did not converge")


def _lag(sim: SnapSimulation, lagging: str) -> None:
    """Drop the AppendEntries traffic of *lagging* (its InstallSnapshot still travels)."""
    sim.lose = lambda source, target, message: lagging in (source, target) and message[0] in AE


def _until_cut_past(sim: SnapSimulation, follower: str, flush: bool = True) -> None:
    n0, f = sim.snap_node("n0"), sim.node(follower)
    if not sim.run_until(sim.t + 3, lambda: n0.log.base > f.log.last()):
        raise Violation(f"n0 did not cut its log past {follower}'s")
    if flush:
        sim.run_until(sim.t + 0.2)  # requests queued before the cut are sent (and dropped)


def run_crash_before_durable(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, write_s=(0.3, 0.3), **config)
    _writes(sim, 4)

    def taking() -> list[str]:
        return [n for n in sim.ids if sim.snap_node(n).taking is not None]

    if not sim.run_until(sim.t + 1, lambda: bool(taking())):
        raise Violation("no node captured a snapshot")
    victim = sim.snap_node(taking()[0])
    victim.up = False
    sim._on_restart(victim.id)  # before the snapshot is written
    lost = int(victim.snap_disk is None)
    _converge(sim, within_s=8.0)
    return {**sim.stats, "snapshot_lost": lost}


def run_overlapping_install(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, snap_every=5, **config)
    n0, n2 = sim.snap_node("n0"), sim.snap_node("n2")
    sim.lose = lambda source, target, message: (source, target) == ("n2", "n0") and message[0] == "ae_reply"
    sim.cut.add(frozenset({"n0", "n1"}))  # nothing commits: n2's acknowledgements are lost
    _writes(sim, 4)
    target = n0.log.last()
    if not sim.run_until(sim.t + 1, lambda: n2.log.last() == target):
        raise Violation("the writes did not reach n2")
    _lag(sim, "n2")
    sim.cut.clear()
    if not sim.run_until(sim.t + 2, lambda: n0.log.base == target):
        raise Violation("n0 did not cut its log up to the writes")
    held = int(n2.log.contains(target) and n2.log.commit < target)
    if not sim.run_until(sim.t + 1, lambda: sim.stats["installs"] > 0):
        raise Violation("n2 did not install the snapshot")
    sim.lose = None
    _converge(sim)
    _writes(sim, 2)  # entries after the snapshot: applied as the k-th they are everywhere
    _converge(sim)
    return {**sim.stats, "n2_held_uncommitted": held}


def run_restart_with_trail(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, trail=2, **config)
    n1 = sim.snap_node("n1")
    _writes(sim, 6)
    if not sim.run_until(sim.t + 2, lambda: n1.snap_disk is not None and n1.log.base < n1.snap_disk.position):
        raise Violation("n1 did not cut its log behind a snapshot")
    _converge(sim)
    trail = len(n1.log.entries)
    n1.up = False
    sim._on_restart("n1")
    _writes(sim, 2)
    _converge(sim)
    return {**sim.stats, "n1_trail": trail}


def run_stale_install(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, **config)
    n2 = sim.snap_node("n2")
    sent: list[Any] = []
    lagging = [True]

    def lose(source: str, target: str, message: Any) -> bool:
        if message[0] == "is":
            sent.append(message)
        return lagging[0] and "n2" in (source, target) and message[0] in AE

    sim.lose = lose
    _writes(sim, 4)
    _until_cut_past(sim, "n2")
    lagging[0] = False
    _converge(sim)
    _writes(sim, 4)
    _converge(sim)
    if not sent or n2.log.commit <= sent[0][2].position:
        raise Violation("n2 did not move past the snapshot it installed")
    sim.handle(n2, "n0", sent[0])  # the first stream's message, delivered again
    sim.check()
    _converge(sim)
    return {**sim.stats, "redelivered": 1}


def run_retry_after_install(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, **config)
    _lag(sim, "n2")
    _writes(sim, 4)
    _until_cut_past(sim, "n2")
    sim.lose = None
    _converge(sim)
    if not sim.stats["installs"]:
        raise Violation("n2 did not install a snapshot")
    before = sim.stats["deduplicated"]
    sim.client_write(sim.node("n0"), retry=1)  # write 1 is in n2's snapshot
    _converge(sim)
    return {**sim.stats, "retry_answered": sim.stats["deduplicated"] - before}


def run_uncommitted_snapshot(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, **config)
    n0, n1 = sim.snap_node("n0"), sim.snap_node("n1")
    sim.cut.update({frozenset({"n0", "n1"}), frozenset({"n0", "n2"})})
    _writes(sim, 3)
    sim.run_until(sim.t + 0.1)
    snapshots = sim.stats["snapshots"]
    n0.up = False
    sim.campaigners = {"n1"}
    if not sim.run_until(sim.t + 8, lambda: n1.leading != 0 and n1.ready):
        raise Violation("n1 was not elected")
    sim.cut.clear()
    sim._on_restart("n0")
    _converge(sim)
    return {**sim.stats, "n0_snapshots_while_cut": snapshots}


def run_snapshot_during_stream(seed: int, **config: Any) -> dict[str, int]:
    sim = _scenario(seed, chunks=5, chunk_s=0.05, write_s=(0.01, 0.01), **config)
    n0 = sim.snap_node("n0")
    _lag(sim, "n2")
    _writes(sim, 4)
    _until_cut_past(sim, "n2", flush=False)
    if not sim.run_until(sim.t + 1, lambda: "n2" in n0.streams):
        raise Violation("n0 did not stream its snapshot to n2")
    streamed = n0.snap_disk.position if n0.snap_disk else None
    _writes(sim, 3)  # committed by n1: a newer snapshot, durable mid-stream
    if not sim.run_until(sim.t + 0.2, lambda: n0.snap_disk is not None and n0.snap_disk.position != streamed):
        raise Violation("n0 took no newer snapshot during the stream")
    sim.lose = None
    _converge(sim)
    return {**sim.stats}
