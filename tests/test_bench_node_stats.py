"""The benchmark node's stats (scripts/bench_node.py): a garbage collection during the stats
copy must not deadlock. Its gc callback used to take the stats lock, which the thread that
triggered the collection already held, and froze the whole node (P9 overload runs)."""

from __future__ import annotations

import gc
import sys
import threading
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import bench_node  # noqa: E402


class CollectsWhileCopied(dict[str, list[Any]]):
    """Samples whose copy runs a full collection (as an allocation there can)."""

    def items(self) -> Any:
        gc.collect()
        return super().items()


def test_a_collection_during_the_stats_copy_does_not_deadlock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bench_node, "samples", CollectsWhileCopied({k: [] for k in bench_node.samples}))
    monkeypatch.setattr(bench_node, "counters", dict.fromkeys(bench_node.counters, 0))
    monkeypatch.setattr(bench_node, "gc_pauses", type(bench_node.gc_pauses)())
    gc.callbacks.append(bench_node.on_gc)
    results: list[tuple[dict[str, float], dict[str, list[Any]]]] = []
    try:
        worker = threading.Thread(
            target=lambda: results.extend([bench_node.snapshot(), bench_node.snapshot()])
        )
        worker.start()
        worker.join(5)
        assert not worker.is_alive(), "the stats snapshot deadlocked on a collection during its copy"
    finally:
        gc.callbacks.remove(bench_node.on_gc)
    (first_counters, _), (second_counters, second_samples) = results
    assert first_counters["gc_2"] == 0, "the collection ran after the pauses were drained"
    assert second_counters["gc_2"] >= 1 and second_counters["gc_s"] > 0, "counted at the next snapshot"
    assert any(generation == 2 for generation, _ in second_samples["gc_ms"])
