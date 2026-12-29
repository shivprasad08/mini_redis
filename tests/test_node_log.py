"""NodeLog (P5): async mode's apply at append (option A) and the re-sync of a deposed
leader whose early-applied entries are truncated; a transaction's TXN entry is applied
once, live and on replay, when 2PC recovery proposed it twice."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from miniredis.ledger import WriteLedger
from miniredis.ledger_log import NOOP
from miniredis.ledger_replay import replay_log
from miniredis.replication.node_log import NodeLog, Write
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.raft_log import ORIGIN, Entry
from miniredis.storage import Store
from miniredis.txn.ops import encode_ops


class Leader:
    def __init__(self, ledger: WriteLedger | None = None) -> None:
        self.store = Store()
        self.progress = ReplicationProgress("n")
        self.log = NodeLog(self.store, self.progress, ledger, "n")
        self.calls: list[tuple[int, int]] = []

    def setter(self, key: bytes, value: bytes):
        def apply(entry: Entry) -> bytes:
            self.calls.append(entry.position)
            self.store.set(key, value)
            return b"+OK"

        return apply

    def start_term(self, term: int) -> None:
        entry, _, _ = self.log.append(term, Write(NOOP), lambda e: None)
        self.log.advance_commit(entry.position)


async def test_an_async_leader_applies_at_append_and_skips_the_entry_at_commit() -> None:
    leader = Leader()
    leader.start_term(1)
    entry, _, future = leader.log.append(1, Write("SET", b"k", b"v"), leader.setter(b"k", b"v"), True)
    assert future.done() and future.result() == b"+OK", "applied (and answered) at append"
    assert leader.store.get(b"k") == b"v" and leader.log.commit == (1, 1) and leader.log.ahead == (1, 2)
    leader.log.advance_commit(entry.position)
    assert leader.calls == [(1, 2)], "not applied a second time when it commits"
    assert leader.log.applied == (1, 2) and leader.progress.snapshot().last_applied_sequence == 2


async def test_apply_at_append_waits_while_an_earlier_entry_is_unapplied() -> None:
    leader = Leader()
    noop, _, _ = leader.log.append(1, Write(NOOP), lambda e: None)  # not committed yet
    entry, _, future = leader.log.append(1, Write("SET", b"k", b"v"), leader.setter(b"k", b"v"), True)
    assert not future.done() and leader.store.get(b"k") is None and leader.log.ahead == ORIGIN
    leader.log.advance_commit(entry.position)
    assert future.result() == b"+OK" and leader.calls == [(1, 2)]


async def test_a_deposed_async_leader_resyncs_when_its_applied_entries_are_truncated() -> None:
    leader = Leader()
    leader.start_term(1)
    leader.log.append(1, Write("SET", b"k", b"lost"), leader.setter(b"k", b"lost"), True)
    assert leader.store.get(b"k") == b"lost"
    # A new leader (term 2) never had (1, 2): it continues from (1, 1).
    result, _ = leader.log.accept((1, 1), [Entry(2, 1, Write(NOOP))], (2, 1))
    assert result.success and result.truncated_to == (1, 1)
    assert leader.progress.snapshot().history_mismatch, "the store holds a write the log lost"
    assert leader.log.ahead == (1, 1)
    leader.log.apply_committed()
    assert leader.log.applied == (2, 1), "later entries are applied normally (not skipped)"


@dataclass
class Txn:
    applied: bool = False


@dataclass
class TxnTable:
    txns: dict[str, Txn] = field(default_factory=dict)
    applied: list[str] = field(default_factory=list)

    def get(self, txid: str) -> Txn | None:
        return self.txns.get(txid)

    def on_applied(self, txid: str, ops) -> None:
        self.txns.setdefault(txid, Txn()).applied = True
        self.applied.append(txid)


TRANSFER = encode_ops([("SET", b"acct:a", b"50")])


def _txn(term: int, seq: int) -> Entry:
    return Entry(term, seq, Write("TXN", b"1-1", TRANSFER))


async def test_a_re_proposed_transaction_is_applied_once(tmp_path: Path) -> None:
    """2PC recovery proposes a TXN again after an unknown outcome: both entries commit.
    The second must not overwrite a write made after the first (here acct:a = 70)."""
    ledger = WriteLedger(tmp_path)
    ledger.open()
    await ledger.start()
    follower = NodeLog(Store(), ReplicationProgress("f"), ledger, "f")
    follower.txn_manager = TxnTable()
    entries = [Entry(1, 1, Write(NOOP)), _txn(1, 2), Entry(1, 3, Write("SET", b"acct:a", b"70")), _txn(1, 4)]
    result, record = follower.accept(ORIGIN, entries, (1, 4))
    assert result.success
    follower.apply_committed()
    await ledger.wait_durable(record)
    assert follower.store.get(b"acct:a") == b"70"
    assert follower.txn_manager.applied == ["1-1"] and follower.applied == (1, 4)
    await ledger.close()

    replayed = Store()
    reopened = WriteLedger(tmp_path)
    try:
        position = replay_log(reopened.open(), replayed).position
    finally:
        await reopened.close()
    assert position == (1, 4) and replayed.get(b"acct:a") == b"70", "replay skips it too"
