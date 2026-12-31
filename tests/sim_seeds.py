"""Which seeds a seeded simulator sweep runs.

``MINIREDIS_SIM_SEEDS``: seeds per simulator sweep. Unset (the local gate) means the
full sweep: 1,000 seeds for the election, log and snapshot simulators. PR and push CI
set 200; the nightly workflow sets 1,000. Values below 200 are refused: the sweeps'
totals checks are validated for 20-seed slices of each 100-seed batch and no smaller.
The read and session sweeps (140 and 60 seeds) are below 200 and always run in full.

``MINIREDIS_SIM_SEED_OFFSET`` (CI: the run number) rotates a reduced sweep through its
batches: offset *o* runs seeds ``o*k .. o*k+k-1`` (mod the batch size) of each batch,
so five consecutive runs together cover all 1,000. A failure names its seed
(``Violation: seed N``), which reproduces it with the variables unset.

The scripted scenarios and the mutation tests always run on all their seeds.
"""

from __future__ import annotations

import math
import os

MIN_SEEDS = 200


def batch_seeds(batch: int, batches: int, size: int) -> list[int]:
    """The seeds batch *batch* (of *batches* batches of *size* seeds) runs."""
    full = batches * size
    raw = os.environ.get("MINIREDIS_SIM_SEEDS", "").strip()
    wanted = int(raw) if raw else full
    if raw and wanted < MIN_SEEDS:
        raise ValueError(f"MINIREDIS_SIM_SEEDS={wanted}: at least {MIN_SEEDS} (see tests/sim_seeds.py)")
    count = min(size, math.ceil(wanted / batches))
    first = batch * size + 1
    if count == size:
        return list(range(first, first + size))
    offset = int(os.environ.get("MINIREDIS_SIM_SEED_OFFSET", "0") or 0)
    start = (offset * count) % size
    return [first + (start + i) % size for i in range(count)]
