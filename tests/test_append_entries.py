"""The follower side of Raft log replication (P5, append_service.py): a follower driven
with hand-built AppendEntries requests. The consistency check and its hint, log repair
persisted as truncate records, commit and apply, the term rule, durability before the
acknowledgement, and a restart that keeps the uncommitted tail out of the store."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from miniredis.ledger import LedgerWriteError, WriteLedger, verify_file
from miniredis.ledger_log import NOOP
from miniredis.ledger_replay import replay_log
from miniredis.replication.append_service import entry_from_proto, entry_to_proto
from miniredis.replication.node_log import NodeLog, Write
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2
from miniredis.replication.raft_log import Entry
from miniredis.replication.replica_servicer import ReplicaServicer
from miniredis.storage import Store


class Follower:
    def __init__(self, ledger: WriteLedger, term: int = 1, role: str = "replica") -> None:
        self.store = Store()
        self.progress = ReplicationProgress("f")
        self.ledger = ledger
        self.term = term
        self.role = role
        self.newer: list[int] = []
        self.log = NodeLog(self.store, self.progress, ledger, "f")
        self.servicer = ReplicaServicer(
            self.store,
            node_id="f",
            progress=self.progress,
            ledger=ledger,
            term_provider=lambda: self.term,
            role_provider=lambda: self.role,
            on_newer_epoch=self.newer.append,
        )
        self.servicer.attach_node_log(self.log)

    async def append(
        self,
        term: int,
        prev: tuple[int, int],
        entries: list[Entry] = (),  # type: ignore[assignment]
        commit: tuple[int, int] = (0, 0),
    ) -> replication_pb2.AppendEntriesReply:
        request = replication_pb2.AppendEntriesRequest(
            term=term,
            leader_id="L",
            prev_term=prev[0],
            prev_seq=prev[1],
            entries=[entry_to_proto(e) for e in entries],
            commit_term=commit[0],
            commit_seq=commit[1],
            sender_id="L",
        )
        return await self.servicer.AppendEntries(request, None)  # type: ignore[arg-type]


def _set(term: int, seq: int, key: bytes, value: bytes) -> Entry:
    return Entry(term, seq, Write("SET", key, value))


def _noop(term: int, seq: int = 1) -> Entry:
    return Entry(term, seq, Write(NOOP))


async def _ledger(path: Path) -> WriteLedger:
    ledger = WriteLedger(path)
    ledger.open()
    await ledger.start()
    return ledger


def _kinds(path: Path) -> list[tuple[str, object]]:
    lines = [json.loads(line) for line in (path / "ledger.jsonl").read_bytes().split(b"\n")[:-1]]
    return [(r.get("kind", "op"), r["seq"]) for r in lines]


@pytest.fixture
async def follower(tmp_path: Path):
    ledger = await _ledger(tmp_path)
    yield Follower(ledger)
    await ledger.close()


def test_log_entries_round_trip_through_protobuf() -> None:
    entry = Entry(3, 7, Write("SET", b"\x00k", b"v\xff", 5, 1234, "tok"))
    assert entry_from_proto(entry_to_proto(entry)) == entry


async def test_entries_are_acknowledged_then_applied_once_committed(follower: Follower) -> None:
    reply = await follower.append(1, (0, 0), [_noop(1), _set(1, 2, b"a", b"1"), _set(1, 3, b"b", b"2")])
    assert reply.success and (reply.match_term, reply.match_seq) == (1, 3) and reply.term == 1
    assert follower.store.get(b"a") is None, "nothing is applied before the leader commits it"
    assert follower.log.last() == (1, 3) and follower.ledger.committed == (0, 0)

    reply = await follower.append(1, (1, 3), commit=(1, 2))  # an empty request: a commit advance
    assert reply.success and (reply.match_term, reply.match_seq) == (1, 3)
    assert follower.store.get(b"a") == b"1" and follower.store.get(b"b") is None
    assert follower.log.applied == (1, 2) and follower.progress.log_position() == (1, 2)
    assert follower.ledger.committed == (1, 2), "applying writes a commit record"


async def test_a_commit_past_the_entries_matched_is_capped(follower: Follower) -> None:
    await follower.append(1, (0, 0), [_noop(1), _set(1, 2, b"a", b"1")])
    # The leader's commit is (1, 3), but this request only proves the log up to (1, 1).
    reply = await follower.append(1, (0, 0), [_noop(1)], commit=(1, 3))
    assert reply.success and (reply.match_term, reply.match_seq) == (1, 1)
    assert follower.log.commit == (1, 1) and follower.store.get(b"a") is None


async def test_a_missing_previous_entry_is_refused_with_the_commit_as_hint(follower: Follower) -> None:
    await follower.append(1, (0, 0), [_noop(1), _set(1, 2, b"a", b"1")], commit=(1, 1))
    reply = await follower.append(1, (1, 5), [_set(1, 6, b"z", b"9")])
    assert not reply.success and (reply.hint_term, reply.hint_seq) == (1, 1)
    assert follower.log.last() == (1, 2) and follower.store.get(b"z") is None


async def test_a_conflicting_suffix_is_truncated_in_memory_and_in_the_ledger(tmp_path: Path) -> None:
    ledger = await _ledger(tmp_path)
    f = Follower(ledger)
    await f.append(1, (0, 0), [_noop(1), _set(1, 2, b"a", b"old"), _set(1, 3, b"b", b"old")], commit=(1, 1))
    f.term = 2
    reply = await f.append(2, (1, 1), [_noop(2), _set(2, 2, b"a", b"new")])
    assert reply.success and (reply.match_term, reply.match_seq) == (2, 2)
    assert [e.position for e in f.log.log.after((0, 0), limit=10)] == [(1, 1), (2, 1), (2, 2)]
    await ledger.close()
    assert ("truncate", 1) in _kinds(tmp_path), "the repair is a truncate record back to (1, 1)"
    assert verify_file(tmp_path / "ledger.jsonl").ok

    store, progress = Store(), ReplicationProgress("f")
    reopened = WriteLedger(tmp_path)
    result = replay_log(reopened.open(), store, progress)
    assert result.position == (1, 1)
    assert [(r.epoch, r.seq) for r in result.uncommitted] == [(2, 1), (2, 2)]
    assert store.get(b"a") is None
    await reopened.close()


async def test_a_restart_keeps_the_uncommitted_tail_out_of_the_store_until_committed(tmp_path: Path) -> None:
    ledger = await _ledger(tmp_path)
    f = Follower(ledger)
    await f.append(1, (0, 0), [_noop(1), _set(1, 2, b"a", b"1"), _set(1, 3, b"b", b"2")], commit=(1, 2))
    await ledger.close()

    ledger = WriteLedger(tmp_path)
    store, progress = Store(), ReplicationProgress("f")
    result = replay_log(ledger.open(), store, progress)
    await ledger.start()
    g = Follower(ledger)
    g.store, g.progress = store, progress
    g.log = NodeLog(store, progress, ledger, "f")
    g.servicer = ReplicaServicer(
        store, node_id="f", progress=progress, ledger=ledger, term_provider=lambda: 1
    )
    g.servicer.attach_node_log(g.log)
    g.log.load(result.position, result.uncommitted)
    assert g.log.applied == (1, 2) and g.log.last() == (1, 3)
    assert store.get(b"a") == b"1" and store.get(b"b") is None

    reply = await g.append(1, (1, 3), commit=(1, 3))
    assert reply.success and store.get(b"b") == b"2" and progress.log_position() == (1, 3)
    await ledger.close()


async def test_a_lower_term_is_refused_with_the_followers_term(follower: Follower) -> None:
    follower.term = 3
    reply = await follower.append(2, (0, 0), [_noop(2)])
    assert not reply.success and reply.term == 3 and follower.log.last() == (0, 0)


async def test_a_higher_term_is_adopted(follower: Follower) -> None:
    reply = await follower.append(4, (0, 0), [_noop(4)])
    assert follower.newer == [4]
    assert reply.success


async def test_a_primary_refuses_and_reports_the_senders_term(follower: Follower) -> None:
    follower.role = "primary"
    reply = await follower.append(2, (0, 0), [_noop(2)])
    assert not reply.success and follower.log.last() == (0, 0) and 2 in follower.newer


async def test_a_follower_that_needs_a_snapshot_refuses_entries_and_says_so(follower: Follower) -> None:
    assert (await follower.append(1, (0, 0), [_noop(1)])).success
    follower.log.needs_snapshot = True  # its store holds entries its log lost (P7)
    reply = await follower.append(1, (1, 1), [_set(1, 2, b"k", b"v")], commit=(1, 2))
    assert not reply.success and reply.needs_snapshot and (reply.hint_term, reply.hint_seq) == (0, 0)
    assert follower.log.last() == (1, 1) and follower.store.get(b"k") is None, "nothing accepted"


async def test_entries_wait_while_a_snapshot_is_installed(follower: Follower) -> None:
    follower.log.installing = True
    reply = await follower.append(1, (0, 0), [_noop(1)])
    assert not reply.success and not reply.needs_snapshot and follower.log.last() == (0, 0)


async def test_the_acknowledgement_waits_for_durability(follower: Follower, monkeypatch) -> None:
    async def not_durable(record) -> None:
        raise LedgerWriteError("fsync failed")

    monkeypatch.setattr(follower.ledger, "wait_durable", not_durable)
    reply = await follower.append(1, (0, 0), [_noop(1)])
    assert not reply.success


async def test_entries_are_applied_generically(follower: Follower) -> None:
    entries = [
        _noop(1),
        _set(1, 2, b"a", b"1"),
        _set(1, 3, b"b", b"2"),
        Entry(1, 4, Write("DEL", b"a")),
        Entry(1, 5, Write("EXPIRE", b"b", ttl_seconds=100)),
    ]
    reply = await follower.append(1, (0, 0), entries, commit=(1, 5))
    assert reply.success
    assert follower.store.get(b"a") is None and follower.store.get(b"b") == b"2"
    assert dict((k, exp) for k, _, exp in follower.store.snapshot_items())[b"b"] is not None
    assert follower.progress.log_position() == (1, 5)


async def test_without_a_node_log_the_rpc_refuses(tmp_path: Path) -> None:
    servicer = ReplicaServicer(Store(), node_id="f")
    request = replication_pb2.AppendEntriesRequest(term=1, leader_id="L")
    reply = await servicer.AppendEntries(request, None)  # type: ignore[arg-type]
    assert not reply.success
