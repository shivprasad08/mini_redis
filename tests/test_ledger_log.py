"""The ledger as a Raft log (P5, ledger_log.py): version 2 entries, commit and truncate
records, VERIFY across them, and replay that applies only committed entries."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from miniredis.ledger import (
    LedgerCorruptionError,
    LedgerWriteError,
    WriteLedger,
    canonical_json,
    record_hash,
    verify_file,
)
from miniredis.ledger_log import NOOP
from miniredis.ledger_replay import replay_log
from miniredis.replication.progress import ReplicationProgress
from miniredis.storage import Store


async def _open(path: Path) -> WriteLedger:
    ledger = WriteLedger(path)
    ledger.open()
    await ledger.start()
    return ledger


def _entry(
    ledger: WriteLedger, epoch: int, seq: int, key: bytes = b"k", value: bytes = b"v", op: str = "SET"
):
    return ledger.append_op(epoch=epoch, seq=seq, op=op, key=key, value=value, entry=True)


def _lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_bytes().split(b"\n")[:-1]]


def _write(path: Path, records: list[dict]) -> None:
    path.write_bytes(b"".join(canonical_json(r) + b"\n" for r in records))


async def test_entries_are_applied_only_up_to_the_last_commit_record(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _entry(ledger, 1, 1, op=NOOP, value=b"")
    _entry(ledger, 1, 2, b"a", b"1")
    _entry(ledger, 1, 3, b"b", b"2")
    assert ledger.append_commit((1, 2)) is not None
    assert ledger.append_commit((1, 2)) is None, "a repeated marker is not written"
    _entry(ledger, 1, 4, b"c", b"3")
    assert ledger.committed == (1, 2) and (ledger.last_epoch, ledger.last_sequence) == (1, 4)
    await ledger.settle()
    assert ledger.verify().ok
    await ledger.close()

    store, progress = Store(), ReplicationProgress("n")
    reopened = WriteLedger(tmp_path)
    result = replay_log(reopened.open(), store, progress)
    assert result.position == (1, 2)
    assert (store.get(b"a"), store.get(b"b"), store.get(b"c")) == (b"1", None, None)
    assert [(r.epoch, r.seq) for r in result.uncommitted] == [(1, 3), (1, 4)]
    assert [(r.epoch, r.seq) for r in result.committed] == [(1, 1), (1, 2)]
    assert progress.log_position() == (1, 2)
    assert reopened.committed == (1, 2)
    await reopened.close()


async def test_a_crash_with_an_uncommitted_tail_reads_nothing_past_the_commit_record(tmp_path: Path) -> None:
    """A node that stops (no clean close) after appending entries the leader never
    committed: after the restart nothing past the last commit record is readable;
    the entries stay in the log, uncommitted, until a leader commits or truncates them."""
    ledger = await _open(tmp_path)
    _entry(ledger, 2, 1, b"x", b"committed")
    ledger.append_commit((2, 1))
    _entry(ledger, 2, 2, b"x", b"uncommitted")
    _entry(ledger, 2, 3, b"y", b"uncommitted")
    await ledger.settle()  # the writer thread wrote every record (P9 b)
    # the crash: what is on disk while the process is still running (no clean close)
    crashed = tmp_path / "crashed"
    crashed.mkdir()
    (crashed / "ledger.jsonl").write_bytes((tmp_path / "ledger.jsonl").read_bytes())
    await ledger.close()

    store = Store()
    restarted = WriteLedger(crashed)
    result = replay_log(restarted.open(), store)
    assert (store.get(b"x"), store.get(b"y")) == (b"committed", None)
    assert [(r.epoch, r.seq) for r in result.uncommitted] == [(2, 2), (2, 3)]
    # later the leader commits the first and the second conflicts with its log
    restarted.append_truncate((2, 2))
    restarted.append_commit((2, 2))
    await restarted.settle()
    assert restarted.verify().ok
    await restarted.start()
    await restarted.close()
    store = Store()
    again = WriteLedger(crashed)
    result = replay_log(again.open(), store)
    assert (store.get(b"x"), store.get(b"y")) == (b"uncommitted", None) and not result.uncommitted
    await again.close()


async def test_truncate_drops_uncommitted_entries_and_the_chain_continues_from_the_kept_one(
    tmp_path: Path,
) -> None:
    follower = await _open(tmp_path / "follower")
    _entry(follower, 3, 1, b"a", b"1")
    follower.append_commit((3, 1))
    kept_head = follower.head_hash
    _entry(follower, 3, 2, b"a", b"stale")
    _entry(follower, 3, 3, b"b", b"stale")
    record = follower.append_truncate((3, 1))
    assert record is not None and record.payload["adopt"] == kept_head == follower.head_hash
    assert (follower.last_epoch, follower.last_sequence) == (3, 1)
    _entry(follower, 4, 1, b"a", b"new")
    follower.append_commit((4, 1))
    await follower.settle()
    assert follower.verify().ok

    leader = await _open(tmp_path / "leader")  # never had the dropped entries
    _entry(leader, 3, 1, b"a", b"1")
    _entry(leader, 4, 1, b"a", b"new")
    assert follower.head_hash == leader.head_hash, "the same entries give the same chain"
    await follower.close()
    await leader.close()

    store = Store()
    result = replay_log(WriteLedger(tmp_path / "follower").open(), store)
    assert store.get(b"a") == b"new" and store.get(b"b") is None and result.position == (4, 1)


async def test_nothing_committed_is_ever_truncated_or_committed_again(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _entry(ledger, 1, 1)
    _entry(ledger, 1, 2)
    ledger.append_commit((1, 2))
    _entry(ledger, 1, 3)
    with pytest.raises(LedgerWriteError, match="cannot truncate"):
        ledger.append_truncate((1, 1))
    with pytest.raises(LedgerWriteError, match="not the committed position"):
        ledger._append({"v": 2, "kind": "commit", "epoch": 1, "seq": 1, "prev": ledger.head_hash})
    with pytest.raises(LedgerWriteError, match="not the committed position"):
        ledger.append_commit((1, 9))
    with pytest.raises(LedgerWriteError, match="after uncommitted log entries"):
        ledger.append_op(epoch=1, seq=4, op="SET", key=b"k", value=b"v")  # a version 1 op
    assert ledger.append_truncate((1, 3)) is None, "nothing to drop"
    assert ledger.append_truncate((1, 2)) is not None, "down to the committed position"
    await ledger.settle()
    assert ledger.verify().ok
    await ledger.close()


async def test_verify_rejects_a_tampered_truncate_or_commit_record(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _entry(ledger, 1, 1, b"a", b"1")
    ledger.append_commit((1, 1))
    _entry(ledger, 1, 2, b"a", b"2")
    _entry(ledger, 1, 3, b"a", b"3")
    ledger.append_truncate((1, 2))
    _entry(ledger, 1, 3, b"a", b"other")
    await ledger.close()
    path = tmp_path / "ledger.jsonl"
    good = _lines(path)
    assert [r["kind"] for r in good] == ["op", "commit", "op", "op", "truncate", "op"]
    assert verify_file(path).ok

    def rehash(record: dict) -> dict:
        body = {k: v for k, v in record.items() if k != "hash"}
        return {**body, "hash": record_hash(body)}

    cases = {
        "removed truncate": (good[:4] + good[5:], "previous-hash link broken"),
        "truncate adopting another head": (
            good[:4] + [rehash({**good[4], "adopt": good[3]["hash"]})] + good[5:],
            "adopts a head other",
        ),
        "truncate below the commit": (
            good[:4] + [rehash({**good[4], "seq": 0, "epoch": 0})] + good[5:],
            "not the committed position",
        ),
        "commit to an entry not in the log": (
            good[:1] + [rehash({**good[1], "seq": 7})] + good[2:],
            "not the committed position",
        ),
        "modified commit": (good[:1] + [{**good[1], "seq": 2}] + good[2:], "hash does not match"),
        "version 2 checkpoint": ([rehash({**good[0], "v": 2, "kind": "checkpoint"})], "unsupported format"),
        "version 1 NOOP": ([rehash({**good[0], "v": 1, "op": NOOP})], "unknown operation"),
    }
    for name, (records, reason) in cases.items():
        _write(path, records)
        report = verify_file(path)
        assert not report.ok and reason in (report.error or ""), (name, report.error)
        with pytest.raises(LedgerCorruptionError):
            _reopen(path)


def _reopen(path: Path) -> None:
    ledger = WriteLedger(path.parent)
    try:
        ledger.open()
    finally:
        if ledger._lock is not None:
            ledger._lock.release()


async def test_version_1_ledgers_are_applied_as_before(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    ledger.append_op(epoch=1, seq=1, op="SET", key=b"a", value=b"1")
    ledger.append_op(epoch=1, seq=2, op="SET", key=b"b", value=b"2")
    assert ledger.committed == (1, 2), "a version 1 op is decided when written"
    _entry(ledger, 2, 1, b"c", b"3")  # the first Raft entry after an upgrade
    await ledger.close()
    store = Store()
    result = replay_log(WriteLedger(tmp_path).open(), store)
    assert (store.get(b"a"), store.get(b"b"), store.get(b"c")) == (b"1", b"2", None)
    assert result.position == (1, 2) and [(r.epoch, r.seq) for r in result.uncommitted] == [(2, 1)]
