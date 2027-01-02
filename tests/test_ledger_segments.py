"""P7: the ledger as segment files (``miniredis.ledger_segments``).

Rotation at a size, headers that let a segment be checked after older ones were
deleted, durability across a rotation, torn tails, compaction by whole segments and
the reset header a snapshot install starts with.
"""

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest

from miniredis import ledger_segments as segs
from miniredis.ledger import ChainState, LedgerCorruptionError, WriteLedger

SMALL = 600  # bytes: a few records per segment


def _write(ledger: WriteLedger, term: int, count: int, start: int = 1) -> None:
    for seq in range(start, start + count):
        ledger.append_op(epoch=term, seq=seq, op="SET", key=b"k%d" % seq, value=b"v" * 20, entry=True)
        ledger.append_commit((term, seq))


async def _open(tmp_path: Path, segment_bytes: int = SMALL) -> WriteLedger:
    ledger = WriteLedger(tmp_path, "always", segment_bytes=segment_bytes)
    ledger.open()
    await ledger.start()
    return ledger


async def test_the_ledger_rotates_and_a_restart_reads_every_segment(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _write(ledger, 1, 20)
    head, records = ledger.head_hash, ledger.record_count
    await ledger.close()

    names = [p.name for _, p in segs.list_segments(tmp_path)]
    assert names[0] == "ledger.jsonl" and len(names) > 3
    assert names[1] == "ledger-000001.jsonl"
    reopened = WriteLedger(tmp_path, "always", segment_bytes=SMALL)
    replayed = reopened.open()
    assert len(replayed) == records == 40 and reopened.head_hash == head
    await reopened.settle()
    report = reopened.verify()
    assert report.ok and report.segments == names
    await reopened.close()


async def test_headers_are_chain_neutral_so_segment_sizes_do_not_change_hashes(tmp_path: Path) -> None:
    small = await _open(tmp_path / "small")
    large = await _open(tmp_path / "large", segment_bytes=1 << 20)
    _write(small, 1, 15)
    _write(large, 1, 15)
    assert small.head_hash == large.head_hash
    assert len(small.segments) > 1 and len(large.segments) == 1
    await small.close()
    await large.close()


async def test_a_rotation_fsyncs_the_retired_segment_before_counting_it_durable(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    synced: list[int] = []
    gate = threading.Event()

    def fsync(fd: int) -> None:
        gate.wait(5)
        synced.append(fd)
        segs.os.fsync(fd)

    ledger._commit.fsync = fsync
    first_fd = ledger.group_commit.file.fileno()
    record = None
    while len(ledger.segments) == 1:
        record = ledger.append_op(
            epoch=1, seq=ledger.last_sequence + 1, op="SET", key=b"k", value=b"v" * 50, entry=True
        )
    assert record is not None
    gate.set()
    await ledger.wait_durable(record)  # the record is in the retired segment
    assert first_fd in synced, "the retired segment was fsynced"
    assert ledger.durable_offset >= record.end_offset
    await ledger.close()


async def test_only_the_newest_segment_may_have_a_torn_tail(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _write(ledger, 1, 10)
    await ledger.close()
    files = segs.list_segments(tmp_path)
    newest = files[-1][1]
    newest.write_bytes(newest.read_bytes() + b'{"v":2,"kind":"op"')
    reopened = WriteLedger(tmp_path, segment_bytes=SMALL)
    assert len(reopened.open()) == 20, "the torn record is discarded"
    assert list(tmp_path.glob(f"{newest.name}.torn-*"))
    await reopened.close()

    middle = files[1][1]
    middle.write_bytes(middle.read_bytes() + b'{"v":2')
    with pytest.raises(LedgerCorruptionError, match="incomplete record"):
        WriteLedger(tmp_path, segment_bytes=SMALL).open()


async def test_a_newest_segment_whose_header_was_torn_is_removed(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _write(ledger, 1, 10)
    await ledger.close()
    index = segs.list_segments(tmp_path)[-1][0] + 1
    (tmp_path / segs.segment_name(index)).write_bytes(b'{"v":3,"kind":"seg')
    reopened = WriteLedger(tmp_path, segment_bytes=SMALL)
    assert len(reopened.open()) == 20
    assert not (tmp_path / segs.segment_name(index)).exists()
    reopened.append_op(epoch=1, seq=11, op="SET", key=b"x", value=b"y", entry=True)
    await reopened.close()


async def test_a_modified_or_discontinuous_header_is_corruption(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _write(ledger, 1, 10)
    await ledger.close()
    path = segs.list_segments(tmp_path)[2][1]
    lines = path.read_bytes().split(b"\n")
    header = json.loads(lines[0])

    header["state"]["records"] += 1  # content changed, hash not
    path.write_bytes(b"\n".join([json.dumps(header).encode(), *lines[1:]]))
    with pytest.raises(LedgerCorruptionError, match="modified segment header"):
        WriteLedger(tmp_path).open()

    state = segs.state_from_json(header["state"])  # a valid header that does not continue
    path.write_bytes(b"\n".join([segs.header_line(header["index"], state).rstrip(b"\n"), *lines[1:]]))
    with pytest.raises(LedgerCorruptionError, match="does not continue"):
        WriteLedger(tmp_path).open()


async def test_compaction_deletes_whole_old_segments_and_the_rest_still_verifies(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _write(ledger, 1, 30)
    record = ledger.append_commit((1, 30)) or ledger.append_op(
        epoch=1, seq=31, op="NOOP", key=b"", entry=True
    )
    await ledger.wait_durable(record)  # the retired segments are closed after their last fsync
    position, head = segs.scan_segments(tmp_path, [60]).marks[60]  # after the commit of (1, 30)
    before = len(ledger.segments)
    keep_from = 31  # record numbers 1..30 are no longer needed
    deleted = ledger.compact(keep_from)
    assert deleted > 0 and len(ledger.segments) == before - deleted
    assert ledger.segments[0].first_record < keep_from <= ledger.segments[1].first_record or (
        len(ledger.segments) == 1
    )
    assert not (tmp_path / "ledger.jsonl").exists()
    await ledger.settle()
    assert "no snapshot anchors it" in (ledger.verify().error or ""), "a cut log needs its snapshot"
    ledger.anchor = lambda: ({"file": "s"}, 60, position, head)
    await ledger.settle()
    assert ledger.verify().ok
    ledger.anchor = lambda: ({"file": "s"}, 60, position, "0" * 64)
    await ledger.settle()
    assert "does not continue snapshot" in (ledger.verify().error or "")
    ledger.anchor = lambda: ({"file": "s"}, 58, position, head)
    await ledger.settle()
    assert not ledger.verify().ok
    head, records = ledger.head_hash, ledger.record_count
    await ledger.close()

    reopened = WriteLedger(tmp_path, segment_bytes=SMALL)
    replayed = reopened.open()
    assert reopened.head_hash == head and reopened.record_count == records
    assert len(replayed) == records - ledger.segments[0].first_record
    reopened.append_op(epoch=1, seq=32, op="SET", key=b"x", value=b"y", entry=True)
    await reopened.close()


async def test_compaction_never_deletes_the_segment_being_written(tmp_path: Path) -> None:
    ledger = await _open(tmp_path, segment_bytes=1 << 20)
    _write(ledger, 1, 5)
    assert ledger.compact(1_000) == 0 and (tmp_path / "ledger.jsonl").exists()
    await ledger.close()


async def test_compaction_skips_a_retired_segment_still_waiting_for_its_fsync(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    gate = threading.Event()
    ledger._commit.fsync = lambda fd: (gate.wait(5), segs.os.fsync(fd))[1]
    _write(ledger, 1, 30)
    assert ledger.compact(1_000) == 0, "the first retired segment is still open"
    gate.set()
    await ledger.close()


async def test_marks_report_the_committed_position_and_head_at_a_record_count(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _write(ledger, 1, 10)
    await ledger.close()
    scan = segs.scan_segments(tmp_path, marks=[8, 20])
    assert scan.marks[8][0] == (1, 4)  # record 8 is the commit of (1, 4)
    assert scan.marks[20][0] == (1, 10)


async def test_a_reset_header_supersedes_every_older_segment(tmp_path: Path) -> None:
    ledger = await _open(tmp_path)
    _write(ledger, 1, 10)
    snapshot_head = "ab" * 32
    reset = ChainState(snapshot_head, 3, 7, ledger.record_count, (3, 7), snapshot_head, [])
    anchor = ({"file": "s"}, ledger.record_count, (3, 7), snapshot_head)
    ledger.rotate(reset)  # an install: the log restarts at (3, 7)
    ledger.append_op(epoch=3, seq=8, op="SET", key=b"x", value=b"y", entry=True)
    await ledger.close()
    assert len(segs.list_segments(tmp_path)) > 2, "the older segments are still there (crash before cut)"

    reopened = WriteLedger(tmp_path, segment_bytes=SMALL)
    replayed = reopened.open()
    assert [r.payload["seq"] for r in replayed] == [8]
    assert reopened.committed == (3, 7) and reopened.last_sequence == 8
    reopened.anchor = lambda: anchor
    await reopened.settle()
    assert reopened.verify().ok
    await reopened.close()
