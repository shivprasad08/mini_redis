"""Transaction recovery fed a stale in-doubt list (CI run 52946894347; seen on `main` too).

node-a's recovery asks the participants for their in-doubt transactions. A reply read
just before the coordinator's decision reached that participant still names the
transaction as PREPARED; the coordinator finishes while the reply is in flight, so the
"still being decided here" check passes and recovery resolves a transaction that is
already decided. Recovery must then reach the coordinator's decision (COMMIT stays
COMMIT, never ABORT), and an ABORT it only repeats is not counted again.

The window is forced, not timed: node-c's decision is held until node-a's recovery
has read node-c's in-doubt list, and that list is handed to recovery only once the
coordinator has finished.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from miniredis.txn import recovery as recovery_module
from miniredis.txn.manager import TxnManager
from miniredis.txn.recovery import Recovery
from miniredis.txn.rpc import TxnPeers
from tests.test_leader_recovery import _wait_until, _wait_until_or_dump
from tests.test_membership import CORE
from tests.test_transactions import TRANSFER, RespError, tcluster  # noqa: F401  # the fixture

WAIT_S = 10.0


class StaleWindow:
    """Hold node-c's decision for node-a's transactions until node-a's recovery read a
    list naming one as PREPARED; hand that list over once node-a's coordinator finished.
    Records each transaction recovery resolved, and whether it was still active."""

    def __init__(self, cluster: Any, monkeypatch: pytest.MonkeyPatch) -> None:
        self.listed = asyncio.Event()
        self.resolved: dict[str, bool] = {}  # txid -> still active when recovery resolved it
        coordinator = cluster.nodes["node-a"].txn._coordinator
        window = self
        monkeypatch.setattr(recovery_module, "RESOLVE_IDLE_SECONDS", 0.0)  # poll every round

        real_list = TxnPeers.list_in_doubt

        async def list_in_doubt(self: TxnPeers, address: str) -> Any:
            infos = await real_list(self, address)
            mine = [i.txid for i in infos if self.node_id == "node-a" and i.coordinator_id == "node-a"]
            if mine:
                window.listed.set()
                await _wait_until(lambda: not set(mine) & coordinator.active, WAIT_S, "coordinator done")
            return infos

        real_decide = TxnManager.handle_decide

        async def handle_decide(self: TxnManager, txid: str, *args: Any) -> Any:
            if self.node_id == "node-c" and txid != "other-1":
                await asyncio.wait_for(window.listed.wait(), WAIT_S)  # stays PREPARED until listed
            return await real_decide(self, txid, *args)

        real_resolve = Recovery._resolve

        async def resolve(self: Recovery, txid: str, *args: Any) -> None:
            await real_resolve(self, txid, *args)
            if self.node_id == "node-a" and txid != "other-1":
                window.resolved[txid] = txid in self._coordinator.active

        monkeypatch.setattr(TxnPeers, "list_in_doubt", list_in_doubt)
        monkeypatch.setattr(TxnManager, "handle_decide", handle_decide)
        monkeypatch.setattr(Recovery, "_resolve", resolve)


async def test_a_stale_prepared_answer_never_turns_a_commit_into_an_abort(
    tcluster: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """node-c commits a transaction when its TXN entry is applied; its AppendEntries are
    held back (node-b's ack commits it) so node-c is still PREPARED when recovery reads
    its in-doubt list."""
    cluster = await tcluster()
    window = StaleWindow(cluster, monkeypatch)
    cluster.faults.block("node-a", "node-c", {"AppendEntries"})
    async with cluster.session("node-a") as s:
        assert await s.transaction(TRANSFER) == ["OK", "OK"]
    txid = cluster.last_txid()
    await _wait_until(lambda: txid in window.resolved, WAIT_S, "recovery resolved it from the stale list")
    assert window.resolved[txid] is False, "already decided when recovery resolved it"
    cluster.faults.unblock("node-a", "node-c", {"AppendEntries"})
    await _wait_until_or_dump(
        cluster, lambda: all(cluster.state(n, txid) == "COMMITTED" for n in CORE), 5, "committed everywhere"
    )
    await _wait_until_or_dump(cluster, lambda: cluster.in_sync("node-c", "node-a"), 10, "node-c applied it")
    for node in CORE:
        assert await cluster.get(node, "acct:a") == b"50" and await cluster.get(node, "acct:b") == b"150"
    metrics = (await cluster.txstatus("node-a"))["metrics"]
    assert metrics["commits"] == 1 and metrics["aborts"] == {}, metrics


async def test_an_abort_recovery_only_repeats_is_counted_once(
    tcluster: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The CI failure: node-b votes NO (counted as participant_no); recovery then resolves
    the aborted transaction from node-c's stale list and must not count it again."""
    cluster = await tcluster()
    b = cluster.nodes["node-b"]
    epoch = cluster.nodes["node-a"].election.election_epoch
    assert (await b.txn.handle_prepare("other-1", "node-x", epoch, [("SET", b"acct:b", b"x")], ["node-b"]))[0]
    window = StaleWindow(cluster, monkeypatch)
    async with cluster.session("node-a") as s:
        reply = await s.transaction(TRANSFER)
    assert isinstance(reply, RespError) and "node-b voted NO" in reply
    txid = cluster.last_txid()
    await _wait_until(lambda: txid in window.resolved, WAIT_S, "recovery resolved it from the stale list")
    assert window.resolved[txid] is False, "already decided when recovery resolved it"
    await _wait_until_or_dump(
        cluster, lambda: all(cluster.state(n, txid) == "ABORTED" for n in CORE), 5, "aborted everywhere"
    )
    await b.txn.handle_decide("other-1", "ABORT", epoch, "test cleanup", "node-x")
    assert (await cluster.txstatus("node-a"))["metrics"]["aborts"] == {"participant_no": 1}
