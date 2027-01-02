"""Exact reply bytes for every client command (P2 refactoring guard).

Each case builds a fresh Dispatcher with deterministic collaborators (fixed
clocks, small fakes, the real single-node TxnManager), runs a command
sequence and compares every reply byte for byte with tests/golden/replies.json.
Subscriber frames written by PUBLISH are recorded as well.

A reply that differs is a wire-protocol change. Regenerate the file only for
an intended, approved change:

    MINIREDIS_UPDATE_GOLDEN=1 python -m pytest tests/test_golden_replies.py
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from miniredis.cluster import WriteAdmissionGate
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.ledger import LedgerWriteError, VerifyReport
from miniredis.protocol import Command
from miniredis.pubsub import PubSub
from miniredis.replication.log_replicator import LogReplicator
from miniredis.replication.node_log import NodeLog
from miniredis.replication.progress import ReplicationProgress
from miniredis.storage import Store
from miniredis.txn.manager import TxnManager

# MINIREDIS_GOLDEN_REPLIES=<path>: record or compare elsewhere (a candidate to review first).
GOLDEN = Path(os.environ.get("MINIREDIS_GOLDEN_REPLIES") or Path(__file__).parent / "golden" / "replies.json")
UPDATE = os.environ.get("MINIREDIS_UPDATE_GOLDEN") == "1"
NOW = 1_000.0  # dispatcher and store clock (seconds)
WALL = 1_700_000_000.0  # time.time() while a case runs (txn timestamps)
TOKEN = "1:5:2:n1"  # a fencing token in FencingToken.to_str() form


# ── deterministic collaborators ─────────────────────────────────────────────


class FakeWriter:
    """Stands in for a client connection's StreamWriter."""

    def __init__(self, port: int = 50000) -> None:
        self.frames: list[bytes] = []
        self._peer = ("127.0.0.1", port)

    def write(self, data: bytes) -> None:
        self.frames.append(bytes(data))

    async def drain(self) -> None:
        return None

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        return self._peer if name == "peername" else default


class FakeReplicator:
    def __init__(self, quorum_ok: bool) -> None:
        self.quorum_ok = quorum_ok
        self.epoch = 3
        self._seq = 0

    def last_sequence(self) -> int:
        return self._seq

    async def propagate_write(self, *args: Any, **kwargs: Any) -> bool:
        if self.quorum_ok:
            self._seq += 1
        return self.quorum_ok

    async def propagate(self, *args: Any, **kwargs: Any) -> None:
        self._seq += 1

    def record_primary_applied(self, **kwargs: Any) -> None:
        return None


@dataclass
class FakeRecord:
    epoch: int
    seq: int


class FakeLedger:
    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.failed: str | None = None  # the write path refuses up front once a real ledger failed

    def next_local_sequence(self, epoch: int) -> int:
        return 1

    def append_op(self, **kwargs: Any) -> FakeRecord:
        if self.mode == "append_fails":
            raise LedgerWriteError("disk full")
        return FakeRecord(kwargs["epoch"], kwargs["seq"])

    async def wait_durable(self, record: Any) -> None:
        if self.mode == "durable_fails":
            raise LedgerWriteError("fsync failed")

    async def settle(self) -> None:  # VERIFY waits for the writer thread (P9 b)
        return None

    def verify(self) -> VerifyReport:
        if self.mode == "verify_bad":
            return VerifyReport(
                ok=False,
                records=4,
                last_epoch=1,
                last_sequence=3,
                head_hash="ab",
                first_invalid_line=4,
                error="hash chain broken",
                path="data/n1/ledger.jsonl",
            )
        return VerifyReport(
            ok=True, records=4, last_epoch=1, last_sequence=4, head_hash="cd", path="data/n1/ledger.jsonl"
        )


class FakeLocks:
    def __init__(self, fail: bool) -> None:
        self.fail = fail

    async def acquire(self, resource_id: str, client_id: str = "") -> str:
        if self.fail:
            raise TimeoutError(f"Timed out waiting for lock on {resource_id}")
        return TOKEN

    async def release(self, resource_id: str, token: str | None = None, client_id: str = "") -> None:
        if self.fail:
            raise ValueError(f"lock on {resource_id} is not held by {client_id}")


SNAP_ID = "snap-n1-0123456789ab"


class FakeSnapshots:
    def __init__(self, completes: bool) -> None:
        self.completes = completes

    async def initiate(self) -> dict[str, Any]:
        if self.completes:
            return {"snapshot_id": SNAP_ID, "status": "COMPLETED", "nodes": {"n1": {"keys": 1}}}
        return {"snapshot_id": SNAP_ID, "status": "FAILED", "reason": "node-b: INCOMPLETE"}

    def get_result(self, snapshot_id: str) -> dict[str, Any] | None:
        return {"snapshot_id": SNAP_ID, "status": "COMPLETED"} if snapshot_id == SNAP_ID else None


@dataclass
class Member:
    grpc_address: str = "127.0.0.1:1"


@dataclass
class Env:
    dispatcher: Dispatcher
    store: Store
    txn: TxnManager | None = None
    writers: dict[str, FakeWriter] = field(default_factory=dict)
    replicator: Any = None  # a LogReplicator to close


def never_sending_log(store: Store, progress: ReplicationProgress | None) -> LogReplicator:
    """P5: the Raft log's provable "never sent" case. Both peers refuse every send
    before transmitting, so a write that misses its deadline is dropped and answered
    "not applied" (the same bytes as P4's quorum failure)."""
    node_log = NodeLog(store, progress)
    node_log.leader_term = 3  # it leads term 3 (start() is not called: no NOOP in these cases)
    return LogReplicator(
        node_log,
        ["127.0.0.1:1", "127.0.0.1:2"],
        total_cluster_size=3,
        write_mode="quorum",
        write_timeout_seconds=0.05,
        epoch=3,
        node_id="n1",
        rpc_filter=lambda rpc, target: False,
    )


def unanswered_log(store: Store, progress: ReplicationProgress | None) -> LogReplicator:
    """P5: every AppendEntries is sent and never answered. The first write rides the first
    request (with the NOOP), so when it misses its deadline it may be on a follower: it
    stays in the log, outcome unknown. Each follower has one request in flight at a time,
    so later writes provably never leave the node: dropped, "not applied"."""
    log = never_sending_log(store, progress)
    log._call = lambda target, request: asyncio.get_running_loop().create_future()  # type: ignore[method-assign]
    log.start()  # its senders run; the term's NOOP goes out with the first write
    return log


def build(
    kind: str = "primary",
    replicator: str | None = None,
    ledger: str | None = None,
    txn: str | None = None,
    locks: str | None = None,
    snapshots: str | None = None,
    membership: str | None = None,
    repair: str | None = None,
    status: bool = False,
    debug: bool = False,
    progress: bool = True,
    lab: str | None = None,
) -> Env:
    store = Store(clock=lambda: NOW)
    gate = WriteAdmissionGate()
    if kind == "minority":
        gate.block_writes("cannot reach a majority of the cluster (1/3)")
    tracker = ReplicationProgress(node_id="n1", role="primary", epoch=1) if progress else None
    logs = {"no_quorum": never_sending_log, "outcome_unknown": unanswered_log}
    log = logs[replicator](store, tracker) if replicator in logs else None
    dispatcher = Dispatcher(
        store,
        PubSub(message_framer=pubsub_message_framer),
        replicator=log or (FakeReplicator(quorum_ok=True) if replicator else None),  # type: ignore[arg-type]
        writes_enabled=kind != "replica",
        write_gate=gate,
        clock=lambda: NOW,
        progress=tracker,
        lock_manager=FakeLocks(fail=locks == "fail") if locks else None,
    )
    if ledger:
        dispatcher.set_ledger(FakeLedger(ledger))
    if snapshots:
        dispatcher.set_snapshot_manager(FakeSnapshots(completes=snapshots == "ok"))
    if membership:

        async def leave(target: str | None) -> tuple[bool, str]:
            if membership == "refuse":
                return False, "the primary cannot leave; fail over first"
            return True, ""

        dispatcher.set_membership(lambda: {"members": [{"node_id": "n1", "status": "ALIVE"}]}, leave)
    if repair or debug:

        async def run_repair() -> tuple[bool, dict[str, Any]]:
            if repair == "refused":
                return False, {"error": "this node is the primary"}
            if repair == "failed":
                return False, {"reason": "primary unreachable"}
            return True, {"buckets_differing": 2, "keys_transferred": 5}

        dispatcher.set_repair(lambda: {"root": "ff00", "buckets": 256}, run_repair, debug_commands=debug)
    if lab:
        from miniredis.config import NodeConfig
        from miniredis.lab_mode import disabled_commands

        mutex_algo = "centralized" if lab == "off_centralized" else "ricart-agrawala"
        dispatcher.set_disabled_commands(disabled_commands(NodeConfig(lab_mode=False, mutex_algo=mutex_algo)))
    if status:
        dispatcher.set_status_provider(lambda: {"role": "primary", "epoch": 1, "node_id": "n1"})
    manager = None
    if txn:
        manager = TxnManager(
            node_id="n1",
            store=store,
            ledger=None,
            epoch_provider=lambda: 1,
            leader_epoch=lambda: 1,
            is_primary=lambda: kind == "primary",
            members=lambda: {"n1": Member()},
        )
        dispatcher.set_txn_manager(manager)
    return Env(dispatcher, store, manager, replicator=log)


async def lock_key_by_prepared_txn(env: Env) -> None:
    """A remote coordinator's PREPARE locks 'held' until its decision arrives."""
    assert env.txn is not None
    ok, reason = await env.txn.handle_prepare("1-99", "node-x", 1, [("SET", b"held", b"v")], ["node-x", "n1"])
    assert ok, reason


def seed(*pairs: tuple[bytes, bytes]) -> Callable[[Env], Awaitable[None]]:
    async def _seed(env: Env) -> None:
        for key, value in pairs:
            env.store.set(key, value)

    return _seed


async def fenced_watermark(env: Env) -> None:
    """'fk' already carries TOKEN as its fencing high-water mark."""
    from miniredis.mutex.protocol import FencingToken

    env.store.fenced_set(b"fk", b"old", FencingToken.from_str(TOKEN))


# ── cases ───────────────────────────────────────────────────────────────────

# Each step is a command (list of str) run on connection "a", or ("conn", name, [args])
# to use another connection.
Step = list[str] | tuple[str, str, list[str]]


@dataclass
class Case:
    env: dict[str, Any]
    steps: list[Step]
    setup: Callable[[Env], Awaitable[None]] | None = None


CASES: dict[str, Case] = {
    # unknown / PING
    "unknown_command": Case({}, [["FOO"], ["foo", "x"]]),
    "ping": Case({}, [["PING"], ["PING", "extra"]]),
    # GET / EXISTS
    "get": Case({}, [["GET"], ["GET", "a", "b"], ["GET", "missing"], ["SET", "k", "v"], ["GET", "k"]]),
    "exists": Case(
        {}, [["EXISTS"], ["EXISTS", "a", "b"], ["EXISTS", "k"], ["SET", "k", "v"], ["EXISTS", "k"]]
    ),
    # SET
    "set_arity_and_options": Case(
        {},
        [
            ["SET"],
            ["SET", "k"],
            ["SET", "k", "v", "EX"],
            ["SET", "k", "v", "EX", "1", "x"],
            ["SET", "k", "v", "PX", "10"],
            ["SET", "k", "v", "EX", "ten"],
            ["SET", "k", "v", "EX", "0"],
            ["SET", "k", "v", "EX", "-5"],
            ["SET", "k", "v"],
            ["SET", "k", "v2", "ex", "10"],
            ["GET", "k"],
        ],
    ),
    "set_on_replica": Case({"kind": "replica"}, [["SET", "k", "v"], ["DEL", "k"], ["EXPIRE", "k", "5"]]),
    "set_in_minority": Case({"kind": "minority"}, [["SET", "k", "v"], ["DEL", "k"], ["EXPIRE", "k", "5"]]),
    "set_with_replicator": Case({"replicator": "ok"}, [["SET", "k", "v"], ["DEL", "k"], ["DEL", "k"]]),
    "writes_without_quorum": Case(
        {"replicator": "no_quorum"},
        [["SET", "k", "v"], ["DEL", "k"], ["EXPIRE", "k", "5"], ["GET", "k"]],
        setup=seed((b"k", b"seeded")),
    ),
    "writes_outcome_unknown": Case(
        {"replicator": "outcome_unknown"},
        [["SET", "k", "v"], ["DEL", "k"], ["EXPIRE", "k", "5"], ["GET", "k"]],
        setup=seed((b"k", b"seeded")),
    ),
    "writes_ledger_append_fails": Case(
        {"ledger": "append_fails"},
        [["SET", "k", "v"], ["DEL", "k"], ["EXPIRE", "k", "5"], ["GET", "k"]],
        setup=seed((b"k", b"seeded")),
    ),
    "writes_ledger_not_durable": Case(
        {"ledger": "durable_fails"},
        [["SET", "k", "v"], ["EXPIRE", "k", "5"], ["DEL", "k"], ["GET", "k"]],
    ),
    "writes_ledger_ok": Case({"ledger": "ok"}, [["SET", "k", "v"], ["EXPIRE", "k", "5"], ["DEL", "k"]]),
    "writes_without_progress": Case({"progress": False}, [["SET", "k", "v"], ["DEL", "k"]]),
    # DEL / EXPIRE
    "del": Case(
        {}, [["DEL"], ["DEL", "a", "b"], ["DEL", "k"], ["SET", "k", "v"], ["DEL", "k"], ["DEL", "k"]]
    ),
    "expire": Case(
        {},
        [
            ["EXPIRE"],
            ["EXPIRE", "k"],
            ["EXPIRE", "k", "ten"],
            ["EXPIRE", "k", "0"],
            ["EXPIRE", "k", "-1"],
            ["EXPIRE", "missing", "5"],
            ["SET", "k", "v"],
            ["EXPIRE", "k", "5"],
        ],
    ),
    # pub/sub
    "pubsub": Case(
        {},
        [
            ["SUBSCRIBE"],
            ["SUBSCRIBE", "a", "b"],
            ["PUBLISH", "news"],
            ["PUBLISH", "news", "nobody"],
            ("conn", "sub", ["SUBSCRIBE", "news"]),
            ("conn", "sub", ["SUBSCRIBE", "other"]),
            ["PUBLISH", "news", "hello"],
            ["PUBLISH", "news", "bin\x00\r\nary"],
        ],
    ),
    # STALENESS
    "staleness": Case({}, [["STALENESS", "x"], ["STALENESS"]]),
    "staleness_on_replica": Case({"kind": "replica"}, [["STALENESS"]]),
    "staleness_without_progress": Case({"progress": False}, [["STALENESS"]]),
    # SNAPSHOT
    "snapshot_disabled": Case({}, [["SNAPSHOT"]]),
    "snapshot": Case(
        {"snapshots": "ok"},
        [
            ["SNAPSHOT"],
            ["SNAPSHOT", "GET", SNAP_ID],
            ["SNAPSHOT", "get", "snap-n1-ffffffffffff"],
            ["SNAPSHOT", "GET", "not-an-id"],
            ["SNAPSHOT", "GET"],
            ["SNAPSHOT", "LIST", "x"],
        ],
    ),
    "snapshot_failed": Case({"snapshots": "failed"}, [["SNAPSHOT"]]),
    # VERIFY
    "verify_disabled": Case({}, [["VERIFY", "x"], ["VERIFY"]]),
    "verify_ok": Case({"ledger": "verify_ok"}, [["VERIFY"]]),
    "verify_bad": Case({"ledger": "verify_bad"}, [["VERIFY"]]),
    # ROLE
    "role_default": Case({}, [["ROLE", "x"], ["ROLE"]]),
    "role_replica": Case({"kind": "replica"}, [["ROLE"]]),
    "role_minority": Case({"kind": "minority", "status": True}, [["ROLE"]]),
    "role_status": Case({"status": True}, [["ROLE"]]),
    # MEMBERS / LEAVE
    "membership_disabled": Case({}, [["MEMBERS"], ["LEAVE"]]),
    "membership": Case(
        {"membership": "ok"},
        [["MEMBERS", "x"], ["MEMBERS"], ["LEAVE", "a", "b"], ["LEAVE"], ["LEAVE", "node-d"]],
    ),
    "leave_refused": Case({"membership": "refuse"}, [["LEAVE"]]),
    # P6 client sessions need the Raft log (tests/test_golden_raft.py has them on a cluster)
    "sessions_without_raft_log": Case(
        {}, [["SESSION", "OPEN"], ["REQ", "1.1", "1", "0", "SET", "k", "v"], ["SESSION"], ["GET", "k"]]
    ),
    # LOCK / UNLOCK
    "locks_disabled": Case({}, [["LOCK", "r"], ["UNLOCK", "r"]]),
    "locks": Case(
        {"locks": "ok"},
        [
            ["LOCK"],
            ["LOCK", "a", "b"],
            ["LOCK", "r"],
            ["UNLOCK"],
            ["UNLOCK", "r", "t", "x"],
            ["UNLOCK", "r"],
            ["UNLOCK", "r", TOKEN],
        ],
    ),
    "locks_fail": Case({"locks": "fail"}, [["LOCK", "r"], ["UNLOCK", "r", TOKEN]]),
    # FENCED_SET
    "fenced_set": Case(
        {},
        [
            ["FENCED_SET", "fk", "v"],
            ["FENCED_SET", "fk", "v", TOKEN, "EX"],
            ["FENCED_SET", "fk", "v", TOKEN, "PX", "5"],
            ["FENCED_SET", "fk", "v", TOKEN, "EX", "ten"],
            ["FENCED_SET", "fk", "v", TOKEN, "EX", "0"],
            ["FENCED_SET", "fk", "v", "not:a:token:at:all"],
            ["FENCED_SET", "fk", "v", TOKEN],
            ["FENCED_SET", "fk", "v2", TOKEN],
            ["FENCED_SET", "fk", "v3", "1:6:3:n1", "EX", "10"],
            ["GET", "fk"],
        ],
    ),
    "fenced_set_minority": Case({"kind": "minority"}, [["FENCED_SET", "fk", "v", TOKEN]]),
    "fenced_set_on_replica": Case({"kind": "replica"}, [["FENCED_SET", "fk", "v", TOKEN]]),
    "fenced_set_without_quorum": Case({"replicator": "no_quorum"}, [["FENCED_SET", "fk", "v", TOKEN]]),
    "fenced_set_ledger_fails": Case({"ledger": "append_fails"}, [["FENCED_SET", "fk", "v", TOKEN]]),
    "fenced_set_not_durable": Case({"ledger": "durable_fails"}, [["FENCED_SET", "fk", "v", TOKEN]]),
    "fenced_set_stale_watermark": Case(
        {}, [["FENCED_SET", "fk", "v", "1:5:1:n1"], ["FENCED_SET", "fk", "v", TOKEN]], setup=fenced_watermark
    ),
    # --no-lab-mode: the teaching mechanisms answer a fixed error (miniredis.lab_mode)
    "no_lab_mode": Case(
        {"lab": "off", "locks": "ok", "snapshots": "ok"},
        [
            ["SNAPSHOT"],
            ["SNAPSHOT", "GET", "snap-n1-0123456789ab"],
            ["LOCK", "r"],
            ["LOCK"],
            ["UNLOCK", "r", "tok"],
            ["FENCED_SET", "fk", "v", TOKEN],
            ["SET", "k", "v"],
            ["GET", "k"],
            ["PING"],
        ],
    ),
    "no_lab_mode_centralized": Case(
        {"lab": "off_centralized", "locks": "ok"},
        [["SNAPSHOT"], ["LOCK", "r"], ["FENCED_SET", "fk", "v", TOKEN], ["GET", "fk"]],
    ),
    # MULTI / EXEC / DISCARD / WATCH / UNWATCH
    "multi_without_txn": Case({}, [["MULTI"], ["SET", "a", "1"], ["EXEC"]]),
    "multi_errors": Case(
        {"txn": "real"},
        [
            ["EXEC"],
            ["DISCARD"],
            ["MULTI", "x"],
            ["MULTI"],
            ["MULTI"],
            ["WATCH", "k"],
            ["SET", "a", "1"],
            ["DEL", "b"],
            ["SET", "a", "1", "EX", "5"],
            ["GET", "a"],
            ["PING"],
            ["EXEC"],
            ["EXEC"],
        ],
    ),
    "multi_discard": Case(
        {"txn": "real"}, [["MULTI"], ["SET", "a", "1"], ["DISCARD"], ["DISCARD"], ["GET", "a"]]
    ),
    "multi_empty_exec": Case({"txn": "real"}, [["MULTI"], ["EXEC"]]),
    "multi_commit": Case(
        {"txn": "real"},
        [
            ["SET", "b", "x"],
            ["MULTI"],
            ["SET", "a", "1"],
            ["DEL", "b"],
            ["DEL", "zz"],
            ["EXEC"],
            ["GET", "a"],
            ["GET", "b"],
            ["TXSTATUS"],
            ["TXSTATUS", "1-1"],
            ["TXSTATUS", "9-9"],
            ["TXSTATUS", "a", "b"],
        ],
    ),
    "watch": Case(
        {"txn": "real"},
        [
            ["WATCH"],
            ["UNWATCH"],
            ["WATCH", "w"],
            ("conn", "other", ["SET", "w", "changed"]),
            ["MULTI"],
            ["SET", "a", "1"],
            ["EXEC"],
            ["GET", "a"],
            ["WATCH", "w"],
            ["UNWATCH"],
            ("conn", "other", ["SET", "w", "again"]),
            ["MULTI"],
            ["SET", "a", "2"],
            ["EXEC"],
            ["TXSTATUS"],
        ],
    ),
    "exec_commit_not_persisted": Case(
        {"txn": "real", "ledger": "append_fails"}, [["MULTI"], ["SET", "a", "1"], ["EXEC"], ["GET", "a"]]
    ),
    "exec_commit_not_durable": Case(
        {"txn": "real", "ledger": "durable_fails"}, [["MULTI"], ["SET", "a", "1"], ["EXEC"], ["GET", "a"]]
    ),
    "exec_commit_with_replicator": Case(
        {"txn": "real", "replicator": "ok"},
        [["MULTI"], ["SET", "a", "1"], ["DEL", "a"], ["EXEC"], ["GET", "a"]],
    ),
    "multi_on_replica": Case({"kind": "replica", "txn": "real"}, [["MULTI"], ["SET", "a", "1"], ["EXEC"]]),
    "multi_in_minority": Case({"kind": "minority", "txn": "real"}, [["MULTI"], ["SET", "a", "1"], ["EXEC"]]),
    "txstatus_disabled": Case({}, [["TXSTATUS"]]),
    "keys_locked_by_prepared_txn": Case(
        {"txn": "real"},
        [
            ["GET", "held"],
            ["EXISTS", "held"],
            ["SET", "held", "x"],
            ["DEL", "held"],
            ["EXPIRE", "held", "5"],
            ["FENCED_SET", "held", "x", TOKEN],
            ["MULTI"],
            ["SET", "held", "y"],
            ["EXEC"],
            ["TXSTATUS"],
        ],
        setup=lock_key_by_prepared_txn,
    ),
    # MERKLE / REPAIR / DEBUG
    "merkle_disabled": Case({}, [["MERKLE"], ["REPAIR"], ["DEBUG", "DROP", "k"]]),
    "merkle": Case({"repair": "ok"}, [["MERKLE", "x"], ["MERKLE"], ["REPAIR", "x"], ["REPAIR"]]),
    "repair_refused": Case({"repair": "refused"}, [["REPAIR"]]),
    "repair_failed": Case({"repair": "failed"}, [["REPAIR"]]),
    "debug": Case(
        {"debug": True},
        [
            ["DEBUG"],
            ["DEBUG", "CORRUPT", "k"],
            ["DEBUG", "corrupt", "k", "bad"],
            ["GET", "k"],
            ["DEBUG", "DROP", "k"],
            ["DEBUG", "DROP", "k"],
            ["DEBUG", "FLUSH"],
        ],
    ),
}


# ── runner ──────────────────────────────────────────────────────────────────


def _text(data: bytes) -> str:
    return data.decode("latin-1")


async def run_case(case: Case) -> list[dict[str, Any]]:
    env = build(**case.env)
    transcript: list[dict[str, Any]] = []
    try:
        if case.setup is not None:
            await case.setup(env)
        for step in case.steps:
            conn, args = ("a", step) if isinstance(step, list) else (step[1], step[2])
            writer = env.writers.setdefault(conn, FakeWriter(50000 + len(env.writers)))
            command = Command(name=args[0].upper(), args=[a.encode("latin-1") for a in args[1:]])
            reply = await env.dispatcher.handle_command(command, writer)  # type: ignore[arg-type]
            entry: dict[str, Any] = {"conn": conn, "command": args, "reply": _text(reply)}
            transcript.append(entry)
    finally:
        if env.replicator is not None:
            await env.replicator.aclose()
    frames = {name: [_text(f) for f in w.frames] for name, w in env.writers.items() if w.frames}
    if frames:
        transcript.append({"subscriber_frames": frames})
    return transcript


def _load() -> dict[str, Any]:
    return json.loads(GOLDEN.read_text(encoding="utf-8")) if GOLDEN.exists() else {}


@pytest.fixture
def fixed_wall_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "time", lambda: WALL)


@pytest.mark.parametrize("name", sorted(CASES))
async def test_reply_bytes_match_golden(name: str, fixed_wall_clock: None) -> None:
    actual = await run_case(CASES[name])
    if UPDATE:
        golden = _load()
        golden[name] = actual
        GOLDEN.parent.mkdir(exist_ok=True)
        GOLDEN.write_text(json.dumps(dict(sorted(golden.items())), indent=1) + "\n", encoding="utf-8")
        return
    expected = _load().get(name)
    assert expected is not None, f"no golden replies for {name!r}; see the module docstring"
    for i, (want, got) in enumerate(zip(expected, actual, strict=True)):
        assert got == want, f"{name} step {i}: reply bytes changed"


def test_every_golden_case_still_exists() -> None:
    """A case removed from CASES must be removed from the golden file on purpose."""
    assert sorted(_load()) == sorted(CASES)
