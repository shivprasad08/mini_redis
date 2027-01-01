"""P9, after M2b: EXEC with WATCH while a leader's writes are in flight. No write to a
watched key is ordered between the WATCH and the transaction's TXN entry, in seeded
simulations (``miniredis.testing.raft_txn_sim``: the apply simulation plus clients
running WATCH/MULTI/EXEC on the leader, PREPARE's key lock and EXEC's barrier), with the
no-barrier and no-lock mutations caught."""

from __future__ import annotations

import pytest

from miniredis.testing.raft_sim import Violation
from miniredis.testing.raft_txn_sim import TxnSimConfig, run_inflight, run_seeds
from tests.sim_seeds import batch_seeds


@pytest.mark.parametrize("batch", [0, 1])
def test_no_write_lands_between_a_watch_and_its_transaction(batch: int) -> None:
    """Seeds in batches of 20, on 3 and 5 nodes, with faults. Transactions lock keys that
    have earlier writes still in flight on most seeds; each of those aborts (the write is
    before the TXN in the log), and no committed TXN applies after a write to its key."""
    totals = run_seeds(batch_seeds(batch, 2, 20))
    assert totals["txn_committed"] > 300 and totals["txn_aborted"] > 60
    assert totals["over_inflight"] > 10, "transactions locked keys with writes in flight"
    assert totals["locked"] > 60, "writes to a locked key were refused"


def test_exec_without_the_barrier_is_caught() -> None:
    """The mutation re-checks WATCH when PREPARE locks the key, against the applied state,
    without waiting for the writes appended before (the WATCH bug P9 M2a fixed). Random
    runs catch it only when a write to the key is in flight at EXEC (11 of seeds 1-20);
    the scripted scenario below catches it on every seed."""
    caught = 0
    for seed in range(1, 21):
        try:
            run_seeds([seed], TxnSimConfig(no_barrier=True))
        except Violation as exc:
            assert "lost update" in str(exc)
            caught += 1
    assert caught >= 8, f"caught on {caught} of 20 seeds"


def test_prepare_without_the_key_lock_is_caught() -> None:
    """The mutation locks nothing at PREPARE: a write admitted after it lands between the
    WATCH re-check and the TXN entry."""
    caught = 0
    for seed in range(1, 21):
        try:
            run_seeds([seed], TxnSimConfig(no_lock=True))
        except Violation as exc:
            assert "lost update" in str(exc)
            caught += 1
    assert caught >= 12, f"caught on {caught} of 20 seeds"


@pytest.mark.parametrize("seed", range(1, 21))
def test_a_write_admitted_before_prepare_applies_before_the_transaction(seed: int) -> None:
    """Scripted: (1) a write to the watched key is in flight when EXEC locks it: it is
    before the TXN in the log, so the transaction aborts; (2) a write to a locked key,
    after the WATCH re-check and before the decision, is refused. Each mutation is
    caught on every seed."""
    stats = run_inflight(seed)
    assert stats["earlier"] == "aborted" and stats["over_inflight"] == 1
    assert stats["later_refused"] and stats["later"] == "committed"
    with pytest.raises(Violation, match="lost update"):
        run_inflight(seed, no_barrier=True)
    with pytest.raises(Violation, match="lost update"):
        run_inflight(seed, no_lock=True)
