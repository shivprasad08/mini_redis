"""tests/sim_seeds.py: which seeds the seeded simulator sweeps run."""

from __future__ import annotations

import pytest

from tests.sim_seeds import batch_seeds


def test_unset_runs_every_seed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MINIREDIS_SIM_SEEDS", raising=False)
    monkeypatch.delenv("MINIREDIS_SIM_SEED_OFFSET", raising=False)
    assert [s for b in range(10) for s in batch_seeds(b, 10, 100)] == list(range(1, 1001))
    assert [s for b in range(3) for s in batch_seeds(b, 3, 20)] == list(range(1, 61)), "small sweeps too"


def test_200_seeds_rotate_through_every_seed_in_five_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MINIREDIS_SIM_SEEDS", "200")
    covered: set[int] = set()
    for offset in range(5):
        monkeypatch.setenv("MINIREDIS_SIM_SEED_OFFSET", str(offset))
        run = [s for b in range(10) for s in batch_seeds(b, 10, 100)]
        assert len(run) == len(set(run)) == 200
        assert all(b * 100 < s <= b * 100 + 100 for b in range(10) for s in batch_seeds(b, 10, 100))
        covered |= set(run)
    assert covered == set(range(1, 1001))
    monkeypatch.setenv("MINIREDIS_SIM_SEED_OFFSET", "5")
    first = batch_seeds(0, 10, 100)
    monkeypatch.setenv("MINIREDIS_SIM_SEED_OFFSET", "0")
    assert batch_seeds(0, 10, 100) == first, "the rotation repeats every five runs"


def test_small_sweeps_stay_whole_and_fewer_than_200_seeds_are_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MINIREDIS_SIM_SEEDS", "200")
    monkeypatch.setenv("MINIREDIS_SIM_SEED_OFFSET", "3")
    assert batch_seeds(6, 7, 20) == list(range(121, 141)), "the read sweep: 140 seeds, all of them"
    monkeypatch.setenv("MINIREDIS_SIM_SEEDS", "100")
    with pytest.raises(ValueError, match="at least 200"):
        batch_seeds(0, 10, 100)
