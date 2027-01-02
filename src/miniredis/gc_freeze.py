"""Full (gen-2) GC pauses with a large keyspace (P9 M2f, item (s)).

A full collection traverses every tracked object, and the Merkle tree keeps one set of
keys per bucket: with 1M keys a gen-2 collection took 59-124 ms on the event loop
(``scripts/bench_gc.py``), longer when a snapshot capture's objects are alive too (P7:
70-590 ms). The state a node loads lives as long as the node, so after loading it the
node moves every object alive to the permanent generation (``gc.freeze()``), which
collections skip: 6-7 ms at 1M keys. Keys and values are bytes (never tracked), so the
frozen sets keep growing without being traversed.

* **startup**, after recovery (snapshot, ledger replay): ``gc.collect()`` first, so no
  garbage is frozen (41-68 ms once, before the node serves anything);
* **a snapshot install** (a follower catching up): ``gc.freeze()`` only. A collection
  there would pause a running node for the very time this removes; garbage alive at
  that moment stays uncollected (its cycles only: the rest is freed by reference
  counting), bounded by one install's worth.

Only a server process freezes (``enable()``, from ``server.main`` when ``gc_freeze`` is
on, the default): freezing is process-wide, and in-process test clusters share the
test runner's process.
"""

from __future__ import annotations

import gc
import logging
import time

logger = logging.getLogger(__name__)

_enabled = False


def enable() -> None:
    global _enabled
    _enabled = True


def enabled() -> bool:
    return _enabled


def after_load(reason: str, *, collect: bool) -> None:
    """Freeze everything alive after the node loaded its state (no-op unless enabled)."""
    if not _enabled:
        return
    started = time.perf_counter()
    if collect:
        gc.collect()
    gc.freeze()
    logger.info(
        "GC: %d objects frozen after %s (%.0f ms)",
        gc.get_freeze_count(),
        reason,
        (time.perf_counter() - started) * 1000,
    )
