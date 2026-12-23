"""Leadership epochs for the Bully and Ring comparison modes (lab only).

These modes keep no durable term, so an epoch must be fresh after a restart
without one: ``max(previous + 1, time.time_ns())``. That reads the wall
clock, which is why it lives here and not in the shared leadership code:
Raft (``raft_core``) counts terms and never reads the wall clock.
"""

from __future__ import annotations

import time


def next_epoch(current_epoch: int) -> int:
    """Return a fresh leadership epoch, unique and newer than *current_epoch*."""
    return max(current_epoch + 1, time.time_ns())
