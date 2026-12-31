"""P7: the state machine snapshot (``state_snapshot``), its bytes and its files.

* the forgotten-state safety net: random entries (keys with TTLs, fencing, sessions
  with retries, transactions in every state) -> capture -> bytes -> restore into a
  fresh node: every replicated field is equal; and a structural check that fails when
  an attribute of a state-holding object is neither captured nor declared node-local;
* capture shares nothing mutable with live state, even while the worker thread is
  blocked in the middle of serializing it;
* capture refuses state that is not committed;
* files: confirmed only once durable and read back, two kept, pinned ones deleted
  only after their stream ends, crashes at each step leave the previous snapshots.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import threading
from pathlib import Path
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from miniredis import sessions
from miniredis.membership.config import ConfigMember, VoterConfig
from miniredis.replication.node_log import NodeLog, Write
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.raft_log import Entry
from miniredis.sessions import Request, Session, SessionTable
from miniredis.state_snapshot import NODE_LOCAL, REPLICATED, NotCommitted, StateMachine
from miniredis.state_snapshot_codec import SnapshotFormatError, content_bytes, decode, local_trailer, split
from miniredis.state_snapshot_files import SnapshotFiles
from miniredis.storage import Store
from miniredis.txn.ops import encode_ops
from miniredis.txn.participant import Participant
from miniredis.txn.types import ABORTED, COMMITTED, Txn

NOW = 1_700_000_000.0
KEYS = [b"a", b"b", b"\x00\xff", b"k\r\n"]


class TxnShim:
    """What NodeLog asks of the transaction manager."""

    def __init__(self, participant: Participant) -> None:
        self.participant = participant

    def get(self, txid: str) -> Txn | None:
        return self.participant.get(txid)

    def on_applied(self, txid: str, ops: Any) -> None:
        self.participant.on_applied(txid, ops)


class Node:
    """The replicated state of one node, driven through the follower's apply path."""

    def __init__(self) -> None:
        self.store = Store(clock=lambda: NOW)
        self.progress = ReplicationProgress("n")
        self.participant = Participant("n", None, lambda: 0)
        self.log = NodeLog(self.store, self.progress, None, "n")
        self.log.txn_manager = TxnShim(self.participant)
        self.config = VoterConfig(3, {"n": ConfigMember("n", "g:1", "t:1")}, term=2)
        self.adopted: list[dict[str, Any]] = []
        self.machine = StateMachine(
            self.store, self.progress, self.participant, lambda: self.config, self.adopted.append
        )
        self.seq = 0
        self.clients: list[str] = []

    def entry(self, write: Write) -> None:
        self.seq += 1
        prev = self.log.last()
        self.log.accept(prev, [Entry(1, self.seq, write)], (1, self.seq))
        self.log.apply_committed()

    def run(self, action: tuple[Any, ...]) -> None:
        kind = action[0]
        if kind == "SET":
            _, key, value, deadline, token = action
            self.entry(Write("SET", key, value, 0, deadline or 0, token or ""))
        elif kind == "DEL":
            self.entry(Write("DEL", action[1]))
        elif kind == "EXPIRE":
            self.entry(Write("EXPIRE", action[1], b"", 0, action[2]))
        elif kind == "SESSION":
            self.entry(Write(sessions.SESSION_OP, b"", sessions.session_value(action[1])))
            self.clients.append(sessions.client_id(self.log.last()))
        elif kind == "REQ" and self.clients:
            _, index, seq, ack, at_ms, key, value = action
            client = self.clients[index % len(self.clients)]
            value_json = sessions.req_value(Request(client, seq, ack), at_ms, "SET", key, value, 0, 0)
            self.entry(Write(sessions.REQ_OP, client.encode(), value_json))
        elif kind == "TXN":
            _, txid, ops = action
            self.entry(Write("TXN", txid.encode(), encode_ops(ops)))
        elif kind == "PREPARE":
            _, txid, ops = action
            self.participant._prepare_sync(txid, "c", 1, ops, ["n", "m"])
        elif kind == "DECIDE":
            _, txid, commit = action
            txn = self.participant.get(txid)
            if txn is not None and txn.state not in (COMMITTED, ABORTED):
                self.participant.finish(txn, COMMITTED if commit else ABORTED, "decided")

    def capture(self):
        position = self.log.applied
        return self.machine.capture(position, "head", self.log.applied, self.log.commit)


def dump(node: Node) -> dict[str, Any]:
    """Every attribute REPLICATED declares, read generically: a field captured but not
    restored (or restored differently) shows up here."""
    out: dict[str, Any] = {}
    objects = {
        "Store": node.store,
        "SessionTable": node.store.sessions,
        "Participant": node.participant,
        "ReplicationProgress": node.progress,
    }
    for name, obj in objects.items():
        for attr in sorted(REPLICATED[name]):
            value = getattr(obj, attr)
            if name == "Store" and attr == "_fencing_watermarks":
                value = {k: str(t) for k, t in value.items()}
            elif name == "Store" and attr == "sessions":
                continue  # dumped as SessionTable
            elif name == "SessionTable" and attr == "sessions":
                value = {c: dataclasses.asdict(s) for c, s in value.items()}
            elif name == "Participant" and attr == "txns":
                value = [dataclasses.asdict(t) for t in value.values()]
            out[f"{name}.{attr}"] = value
    return out


TXIDS = st.sampled_from(["t1", "t2", "t3", "t4"])
TXN_OPS = st.lists(
    st.tuples(st.sampled_from(["SET", "DEL"]), st.sampled_from(KEYS), st.binary(max_size=4)),
    min_size=1,
    max_size=3,
)
DEADLINE = st.none() | st.integers(-3_000, 3_000).map(lambda d: int(NOW * 1000) + d)
TOKEN = st.none() | st.builds(lambda e, c: f"{e}:0:{c}:n", st.integers(1, 3), st.integers(1, 3))
ACTIONS = st.one_of(
    st.tuples(st.just("SET"), st.sampled_from(KEYS), st.binary(max_size=6), DEADLINE, TOKEN),
    st.tuples(st.just("DEL"), st.sampled_from(KEYS)),
    st.tuples(st.just("EXPIRE"), st.sampled_from(KEYS), DEADLINE.filter(lambda d: d is not None)),
    st.tuples(st.just("SESSION"), st.integers(0, 10_000_000)),
    st.tuples(
        st.just("REQ"),
        st.integers(0, 5),
        st.integers(1, 80),
        st.integers(0, 70),
        st.integers(0, 10_000_000),
        st.sampled_from(KEYS),
        st.binary(max_size=4),
    ),
    st.tuples(st.just("TXN"), TXIDS, TXN_OPS),
    st.tuples(st.just("PREPARE"), TXIDS, TXN_OPS),
    st.tuples(st.just("DECIDE"), TXIDS, st.booleans()),
)


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(st.lists(ACTIONS, max_size=60))
def test_a_restored_snapshot_equals_the_whole_state_machine(actions: list[tuple[Any, ...]]) -> None:
    node = Node()
    for action in actions:
        node.run(action)
    snap = node.capture()
    content, _ = split(content_bytes(snap))
    fresh = Node()
    fresh.config = VoterConfig(0, {})
    fresh.machine.restore(decode(content))
    assert dump(fresh) == dump(node)
    assert fresh.adopted == [node.config.to_json()]
    # and the restored node goes on exactly as the original: one more entry each
    seq, applied = node.seq, node.log.applied
    for target in (node, fresh):
        target.seq = seq
        target.log.reset(applied)
        target.run(("SET", b"a", b"after", None, None))
    assert dump(fresh) == dump(node)


def _attrs(obj: Any) -> set[str]:
    if dataclasses.is_dataclass(obj):
        return {f.name for f in dataclasses.fields(obj)}
    return set(vars(obj))


def test_every_attribute_of_the_state_is_captured_or_declared_node_local() -> None:
    node = Node()
    node.run(("PREPARE", "t1", [("SET", b"a", b"1")]))
    objects = {
        "Store": node.store,
        "SessionTable": SessionTable(),
        "Session": Session(1),
        "Participant": node.participant,
        "Txn": node.participant.get("t1"),
        "ReplicationProgress": node.progress,
    }
    for name, obj in objects.items():
        declared = REPLICATED[name] | set(NODE_LOCAL[name])
        assert _attrs(obj) == declared, (
            f"{name}: add the new attribute to state_snapshot.REPLICATED (and capture/restore it) "
            f"or to NODE_LOCAL with the reason it is not replicated: {_attrs(obj) ^ declared}"
        )
        assert not REPLICATED[name] & set(NODE_LOCAL[name])


def test_capture_refuses_state_that_is_not_committed() -> None:
    node = Node()
    node.run(("SET", b"a", b"1", None, None))
    with pytest.raises(NotCommitted):
        node.machine.capture((1, 1), "h", applied=(1, 1), commit=(1, 0))
    with pytest.raises(NotCommitted):
        node.machine.capture((1, 2), "h", applied=(1, 1), commit=(1, 1))


def _sample_node() -> Node:
    node = Node()
    node.run(("SESSION", 1_000))
    for seq in range(1, 4):
        node.run(("REQ", 0, seq, 0, 2_000, b"a", b"v%d" % seq))
    node.run(("PREPARE", "t1", [("SET", b"b", b"x")]))
    node.run(("TXN", "t2", [("SET", b"c", b"y")]))
    for i in range(5_000):  # several pieces of the codec
        node.store.set(b"key-%d" % i, b"v" * 300)
    return node


async def test_serialization_blocked_mid_write_sees_only_the_captured_state(tmp_path: Path) -> None:
    """Correction 1: the worker thread serializes a snapshot while the loop changes
    sessions, transactions and keys; the file holds exactly the captured state."""
    node = _sample_node()
    expected = copy.deepcopy(dump(node))
    snap = node.capture()
    files = SnapshotFiles(tmp_path)
    entered, release = threading.Event(), threading.Event()
    pieces = 0

    def hook() -> None:
        nonlocal pieces
        pieces += 1
        if pieces == 2:  # inside the keys section, after the sessions and transactions
            entered.set()
            release.wait(10)

    files.piece_hook = hook
    writing = asyncio.create_task(files.write(snap, {"records": 0}))
    assert await asyncio.to_thread(entered.wait, 10)
    session = node.store.sessions.sessions[node.clients[0]]
    session.replies[99] = b"+changed"
    session.active_ms += 1
    node.store.sessions.clock_ms += 1
    txn = node.participant.get("t1")
    assert txn is not None
    txn.ops.append(("DEL", b"zz", b""))
    txn.participants.append("extra")
    txn.votes["n"] = "YES"
    node.participant.finish(txn, COMMITTED)
    node.participant.locks[b"new"] = "t9"
    node.store.set(b"key-1", b"changed")
    node.store.delete(b"key-2")
    release.set()
    info = await writing
    assert pieces > 2
    fresh = Node()
    content, _ = files.read(info.position)
    fresh.machine.restore(decode(content))
    assert dump(fresh) == expected
    await files.close()


async def test_files_are_confirmed_kept_two_deep_and_pins_defer_deletion(tmp_path: Path) -> None:
    node = Node()
    files = SnapshotFiles(tmp_path)
    positions = []
    for i in range(3):
        node.run(("SET", b"a", b"%d" % i, None, None))
        info = await files.write(node.capture(), {"records": i})
        positions.append(info.position)
        if i == 0:
            files.pin(info.position)  # being streamed
        files.prune()
    assert files.positions() == positions[::-1], "the oldest is pinned: still there"
    files.unpin(positions[0])
    assert files.positions() == positions[:0:-1], "deleted once its stream ended"
    content, local = files.read(positions[-1])
    assert local == {"records": 2} and decode(content).keys == {b"a": b"2"}
    await files.close()


async def test_a_stream_holds_no_file_open_between_its_chunks(tmp_path: Path) -> None:
    """A stream that broke may leave its chunk generator open until gRPC drops it; the
    file must still be deletable meanwhile (Windows refuses to delete an open file)."""
    node = Node()
    node.run(("SET", b"a", b"x" * 500, None, None))
    files = SnapshotFiles(tmp_path)
    info = await files.write(node.capture(), {"records": 1})
    stream = files.chunks(info, size=64)
    first = await stream.__anext__()
    assert first and info.content_bytes > 128, "suspended in the middle of the file"
    files.path(info.position).unlink()  # PermissionError here if a handle were held
    with pytest.raises(OSError):
        await stream.__anext__()  # the next piece: the file is gone
    await stream.aclose()
    await files.close()


async def test_a_refused_delete_is_retried_by_the_next_prune(tmp_path: Path, monkeypatch) -> None:
    node = Node()
    files = SnapshotFiles(tmp_path)
    positions = []
    for i in range(3):
        node.run(("SET", b"a", b"%d" % i, None, None))
        positions.append((await files.write(node.capture(), {"records": i})).position)
    oldest = files.path(positions[0])
    real_unlink = Path.unlink
    refused: list[Path] = []

    def unlink(self: Path, missing_ok: bool = False) -> None:
        if self == oldest and not refused:
            refused.append(self)
            raise PermissionError(13, "in use by another process")
        real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", unlink)
    assert files.prune() == [], "refused: kept, not raised"
    assert oldest.exists() and positions[0] in files._doomed
    assert files.prune() == [positions[0]] and not oldest.exists()
    assert positions[0] not in files._doomed
    await files.close()


@pytest.mark.parametrize("step", ["writing", "written", "renamed", "durable"])
async def test_a_crash_while_writing_leaves_the_previous_snapshot(tmp_path: Path, step: str) -> None:
    node = Node()
    files = SnapshotFiles(tmp_path)
    node.run(("SET", b"a", b"1", None, None))
    first = await files.write(node.capture(), {"records": 1})
    node.run(("SET", b"a", b"2", None, None))

    def crash(name: str) -> None:
        if name == step:
            raise OSError(f"crash at {name}")

    files.fault = crash
    with pytest.raises(OSError, match="crash"):
        await files.write(node.capture(), {"records": 2})
    restarted = SnapshotFiles(tmp_path)
    restarted.remove_temporary()
    assert first.position in restarted.positions()
    assert decode(restarted.read(first.position)[0]).keys == {b"a": b"1"}
    assert not list((tmp_path / "snapshots").glob(".*.tmp"))
    for position in restarted.positions():  # a renamed file is complete
        restarted.read(position)
    await files.close()


async def test_a_corrupt_snapshot_is_detected(tmp_path: Path) -> None:
    node = Node()
    node.run(("SET", b"a", b"1", None, None))
    files = SnapshotFiles(tmp_path)
    info = await files.write(node.capture(), {"records": 1})
    assert info.path is not None
    data = bytearray(info.path.read_bytes())
    data[len(data) // 3] ^= 0x01
    info.path.write_bytes(bytes(data))
    with pytest.raises(SnapshotFormatError):
        files.read(info.position)
    info.path.write_bytes(bytes(data[:40]))
    with pytest.raises(SnapshotFormatError):
        files.read(info.position)
    await files.close()


@pytest.mark.parametrize("damage", ["content", "checksum", "trailer", "truncated"])
async def test_the_read_back_rejects_a_file_damaged_after_writing(tmp_path: Path, damage: str) -> None:
    node = Node()
    for i in range(50):
        node.run(("SET", b"k%d" % i, b"v" * 40, None, None))
    files = SnapshotFiles(tmp_path)

    def corrupt(name: str) -> None:
        if name != "durable":
            return
        path = files.path(node.capture().position)
        data = bytearray(path.read_bytes())
        if damage == "truncated":
            del data[len(data) // 2 :]
        else:
            trailer = len(local_trailer(local))
            data[{"content": len(data) // 3, "checksum": -trailer - 5, "trailer": -trailer + 6}[damage]] ^= (
                0x01
            )
        path.write_bytes(bytes(data))

    local = {"records": 1, "keep_from": 1}
    files.fault = corrupt
    with pytest.raises(OSError, match="did not read back"):
        await files.write(node.capture(), local)
    await files.close()
